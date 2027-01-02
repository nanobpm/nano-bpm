//! Segmented engine journal with periodic snapshots and compaction — the
//! bounded-disk durability format for the **single-partition** persistent path.
//!
//! # Why
//!
//! The legacy journal ([`crate::journal`]) is one append-only `journal.jsonl`
//! that is never truncated, and boot recovery replays it in full. That makes
//! on-disk size grow without bound on a long-running workload, and there is no
//! safe way to truncate the *prefix* of a file the writer thread is actively
//! appending to. This module solves both with the standard log-structured
//! approach (Zeebe / Raft / Kafka):
//!
//! - The log is a **directory of segments**. The active segment keeps the
//!   historical name `journal.jsonl` (so an existing single-file data dir is
//!   adopted as-is). When it grows past `NANOBPMN_JOURNAL_SEGMENT_BYTES` — or
//!   when a snapshot rotates it — it is *sealed*: renamed to
//!   `journal.seg.<startIndex>.jsonl`, where `startIndex` is the absolute index
//!   of its first event, and a fresh empty `journal.jsonl` is opened.
//! - Periodically the engine's compact [`EngineSnapshot`] is persisted to
//!   `snapshot.<coveredEvents>.bin` after rotating the active segment, so the
//!   snapshot covers exactly the events in the sealed segments.
//! - **Compaction** deletes any sealed segment whose events are *both* covered
//!   by the latest snapshot *and* already projected into the read model (the
//!   `exported_position` watermark — the Zeebe exporter bound). The active
//!   segment is never touched.
//! - Boot = load the latest snapshot, then replay only the events the snapshot
//!   did not cover (the surviving sealed tail + the active segment).
//!
//! Every segment's start index is encoded in its filename, so absolute event
//! positions survive a crash at any point without a separate index file (the
//! one optional `journal.head` file only records the active segment's start so
//! it is recoverable when *all* sealed segments have been compacted away).

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use nanobpmn_engine_core::{
    Engine, EngineSnapshot, Event, EventDecodeError,
    PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION, SNAPSHOT_FORMAT_VERSION, decode_record_json,
    may_be_loss_lifecycle_json, partition_of,
};

use crate::migration_progress::{MigrationProgress, SnapshotOutcome};

/// The active segment keeps the historical journal name so an existing
/// single-file data dir is adopted unchanged.
pub const ACTIVE_NAME: &str = "journal.jsonl";
pub(crate) const SEG_PREFIX: &str = "journal.seg.";
pub(crate) const SEG_SUFFIX: &str = ".jsonl";
pub(crate) const SNAP_PREFIX: &str = "snapshot.";
pub(crate) const SNAP_SUFFIX: &str = ".bin";
pub(crate) const HEAD_NAME: &str = "journal.head";
/// Combined per-partition snapshot for the multi-partition shared-WAL path.
pub(crate) const MULTI_SNAP_NAME: &str = "msnapshot.bin";
/// Per-partition head: the active segment's per-partition cumulative start counts
/// (recovers `per_partition_active_start` when every sealed segment is compacted).
pub(crate) const PPHEAD_NAME: &str = "journal.pphead";
/// Per-sealed-segment sidecar suffix carrying that segment's per-partition
/// cumulative START counts (its `end` counts are derived by demuxing on recovery).
pub(crate) const PP_META_SUFFIX: &str = ".ppmeta";

/// Default seal threshold for the active segment (128 MiB). Tunable via
/// `NANOBPMN_JOURNAL_SEGMENT_BYTES`; `0` disables size-based sealing (segments
/// then roll only when a snapshot rotates them).
const DEFAULT_SEGMENT_BYTES: u64 = 128 << 20;

/// Seal threshold from `NANOBPMN_JOURNAL_SEGMENT_BYTES` (bytes). `0` = no
/// size-based sealing. A finite value, clamped to a 1 MiB floor so a tiny value
/// can't seal every batch, otherwise the default.
pub fn segment_bytes_from_env() -> u64 {
    match std::env::var("NANOBPMN_JOURNAL_SEGMENT_BYTES") {
        Ok(v) => match v.trim().parse::<u64>() {
            Ok(0) => u64::MAX, // size-based sealing off
            Ok(n) => n.max(1 << 20),
            Err(_) => DEFAULT_SEGMENT_BYTES,
        },
        Err(_) => DEFAULT_SEGMENT_BYTES,
    }
}

/// Whether the segmented journal should frame-compress its durable writes.
/// Off by default; set `NANOBPMN_JOURNAL_COMPRESS=1` to enable. This is the
/// "value codec": the writer deflates each group-commit batch *before* it hits
/// the active segment, shrinking the physical write bandwidth that bounds
/// large-payload (50 KB-class) throughput — the 264 MB/s per-node disk-write
/// wall. Only the *segmented* path honours it; the legacy single-file journal
/// always writes plaintext.
pub fn journal_compress_from_env() -> bool {
    matches!(
        std::env::var("NANOBPMN_JOURNAL_COMPRESS").as_deref(),
        Ok("1") | Ok("true") | Ok("on") | Ok("yes")
    )
}

/// Frame magic: ASCII RS (record separator, `0x1E`). A plaintext journal record
/// always begins with a digit (`<partition>\t…`) or `{` (bare event JSON), never
/// `0x1E`, so a reader can tell a compressed frame from a legacy line by looking
/// at one byte — which lets a single segment freely interleave the two (the
/// compression flag can flip across a restart while the same active segment is
/// still open).
pub(crate) const FRAME_MAGIC: u8 = 0x1E;
/// Frame carries the batch verbatim (compression declined but framing kept).
const CODEC_RAW: u8 = 0;
/// Frame body is raw-deflate (mirrors the Raft wire codec in `raft_net.rs`).
const CODEC_DEFLATE: u8 = 1;
/// [`CODEC_RAW`] plus a CRC-32 of the plaintext (#1405). The only RAW codec
/// this build writes; plain [`CODEC_RAW`] is read for compatibility.
const CODEC_RAW_CRC: u8 = 2;
/// [`CODEC_DEFLATE`] plus a CRC-32 of the inflated plaintext (#1405). The only
/// deflate codec this build writes; plain [`CODEC_DEFLATE`] is read for
/// compatibility.
const CODEC_DEFLATE_CRC: u8 = 3;
/// Frame header: `magic(1) | codec(1) | raw_len(u32 LE) | comp_len(u32 LE)`,
/// followed — for the checksummed codecs only — by [`FRAME_CRC_LEN`] bytes of
/// CRC-32 (LE) over the frame's PLAINTEXT.
pub(crate) const FRAME_HEADER_LEN: usize = 10;
/// Length of the plaintext CRC-32 trailing a checksummed codec's header.
const FRAME_CRC_LEN: usize = 4;

/// Whether `codec` carries a plaintext CRC-32 after its header.
pub(crate) fn codec_has_crc(codec: u8) -> bool {
    matches!(codec, CODEC_RAW_CRC | CODEC_DEFLATE_CRC)
}

/// Builds a checksummed frame: header, CRC-32 of `plaintext`, then `body`.
fn checksummed_frame(codec: u8, plaintext: &[u8], raw_len: u32, body: &[u8]) -> Option<Vec<u8>> {
    let comp_len = u32::try_from(body.len()).ok()?;
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + FRAME_CRC_LEN + body.len());
    frame.push(FRAME_MAGIC);
    frame.push(codec);
    frame.extend_from_slice(&raw_len.to_le_bytes());
    frame.extend_from_slice(&comp_len.to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(plaintext).to_le_bytes());
    frame.extend_from_slice(body);
    Some(frame)
}
/// Don't frame batches below this — the header + deflate cost isn't worth it,
/// and (crucially) the negligible/high-rate regime commits small batches that
/// must stay verbatim so the single journal-writer thread is never taxed.
const MIN_FRAME_BYTES: usize = 16 * 1024;
/// Only compress when the batch's *mean* event is at least this big. This gates
/// compression to the big-payload regime and skips high-rate small-event
/// batches even when they aggregate past `MIN_FRAME_BYTES`.
const MIN_AVG_EVENT_BYTES: usize = 1024;

/// Frames a group-commit `buf` for durable append, deflating it when it is worth
/// it. Returns `None` when the batch should be written verbatim (too small, mean
/// event too small, deflate failed, or the result didn't actually shrink it) —
/// mixing framed and plaintext records in one segment is expected and the reader
/// tolerates it. Never errors: compression is best-effort, durability is not.
fn frame_compress(buf: &[u8], events: u64) -> Option<Vec<u8>> {
    if buf.len() < MIN_FRAME_BYTES {
        return None;
    }
    if buf.len() / (events.max(1) as usize) < MIN_AVG_EVENT_BYTES {
        return None;
    }
    use std::io::Write;

    use flate2::{Compression, write::DeflateEncoder};
    let mut enc = DeflateEncoder::new(Vec::with_capacity(buf.len() / 2), Compression::fast());
    if enc.write_all(buf).is_err() {
        return None;
    }
    let comp = enc.finish().ok()?;
    // Only worth a frame if it meaningfully shrinks the physical write.
    if comp.len().checked_add(FRAME_HEADER_LEN + FRAME_CRC_LEN)? >= buf.len() {
        return None;
    }
    let raw_len = u32::try_from(buf.len()).ok()?;
    checksummed_frame(CODEC_DEFLATE_CRC, buf, raw_len, &comp)
}

/// The largest payload one atomic frame can carry: the frame header stores the
/// payload lengths as `u32`. Derived from engine-core's single source of truth,
/// which also bounds a staged install unit's `Commit` frame (#2387).
pub(crate) const MAX_ATOMIC_FRAME_BYTES: usize =
    nanobpmn_engine_core::MAX_ATOMIC_FRAME_BYTES as usize;

/// Frames `buf` (newline-terminated records) as ONE all-or-nothing journal
/// record (#1405): the reader ([`decode_segment_bytes`]) drops a torn frame
/// WHOLE, so either every record in `buf` survives a crash or none does. The
/// Raft apply path uses it to make each committed entry's events plus its
/// applied-entry record atomic. Deflates when `compress` is set and it pays
/// (see [`frame_compress`]); otherwise emits a [`CODEC_RAW`] frame. Errors when
/// `buf` exceeds [`MAX_ATOMIC_FRAME_BYTES`] — the caller must fail closed
/// rather than split the entry across non-atomic writes.
pub(crate) fn frame_atomic(buf: &[u8], events: u64, compress: bool) -> io::Result<Vec<u8>> {
    #[cfg(test)]
    let cap = TEST_FRAME_CAP
        .with(|c| c.get())
        .unwrap_or(MAX_ATOMIC_FRAME_BYTES);
    #[cfg(not(test))]
    let cap = MAX_ATOMIC_FRAME_BYTES;
    frame_atomic_capped(buf, events, compress, cap)
}

#[cfg(test)]
thread_local! {
    /// Test-only override of [`frame_atomic`]'s cap on the current thread, so a
    /// caller's oversized-batch refusal path is testable without a 4 GiB buffer.
    pub(crate) static TEST_FRAME_CAP: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

/// [`frame_atomic`] with an explicit size cap (testable without a 4 GiB buffer).
fn frame_atomic_capped(buf: &[u8], events: u64, compress: bool, cap: usize) -> io::Result<Vec<u8>> {
    if buf.len() > cap {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "atomic journal frame of {} bytes exceeds the {cap}-byte frame cap",
                buf.len()
            ),
        ));
    }
    if compress && let Some(frame) = frame_compress(buf, events) {
        return Ok(frame);
    }
    let len =
        u32::try_from(buf.len()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    checksummed_frame(CODEC_RAW_CRC, buf, len, buf).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "atomic journal frame too large",
        )
    })
}

/// One physical journal record recovered from a segment file: either a single
/// legacy plaintext line or a whole frame (#1405). `bytes` is its logical
/// plaintext (newline-terminated records, inflated when compressed) and `end`
/// the file offset just past it. A frame is the reader's unit of atomicity: its
/// records are accepted or dropped TOGETHER, never flattened into a partial
/// entry.
struct SegRecord {
    bytes: Vec<u8>,
    end: usize,
    /// `false` when a checksummed frame's plaintext fails its CRC-32 (or will
    /// not inflate): a full-length frame whose bytes were not all durably
    /// written (#1405). The reader treats it like any other torn record —
    /// dropped WHOLE at the tail, fatal mid-file — so damage that still parses
    /// (e.g. the trailing applied-entry marker overwritten by same-length
    /// whitespace) can never expose a frame's events without its marker.
    intact: bool,
}

impl SegRecord {
    /// Whether the record counts as content. A damaged (non-intact) frame does
    /// even when its bytes are blank: it must be classified, never skipped
    /// past as padding.
    fn carries(&self) -> bool {
        !self.intact || has_content(&self.bytes)
    }
}

/// Walks `raw` record-by-record: a [`FRAME_MAGIC`] byte begins a frame,
/// anything else begins a legacy plaintext line, so a segment may freely
/// interleave the two. A torn trailing frame header/body or an unterminated
/// trailing line (a crash mid-append that was never fsynced, hence never acked)
/// ends the walk, matching the writer's ack-after-write-before-fsync durability
/// contract.
///
/// The returned flag is `true` when the walk stopped at such an INCOMPLETE
/// physical record (torn header/checksum/body or unterminated line). Callers
/// reading a SEALED segment ([`TailPolicy::Strict`]) must reject it: a sealed
/// segment was fsynced whole, so a truncated record there is lost durable
/// history, never a crash mid-append (#1405).
fn decode_segment_records(raw: &[u8]) -> io::Result<(Vec<SegRecord>, bool)> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < raw.len() {
        let Some(mut record) = decode_first_record(&raw[at..])? else {
            return Ok((out, true));
        };
        record.end += at;
        at = record.end;
        out.push(record);
    }
    Ok((out, false))
}

/// Decodes the physical record at the start of `raw` (its `end` is relative
/// to `raw`), or `None` when that record is incomplete.
fn decode_first_record(raw: &[u8]) -> io::Result<Option<SegRecord>> {
    #[cfg(test)]
    chunk_decode_count::bump_physical();
    if raw.first() != Some(&FRAME_MAGIC) {
        // Legacy plaintext record: through the next newline (inclusive). An
        // unterminated trailing line was never newline-terminated — hence
        // never fsynced/acked — so it is dropped; copying it through would
        // hand a truncated JSON record to the segment reader.
        return Ok(raw.iter().position(|&b| b == b'\n').map(|nl| SegRecord {
            bytes: raw[..=nl].to_vec(),
            end: nl + 1,
            intact: true,
        }));
    }
    let Some((header_len, comp_len)) = frame_lengths(raw) else {
        return Ok(None); // torn header tail — nothing durable past here
    };
    // Total: `frame_lengths` read the whole fixed header.
    let codec = raw[1];
    let raw_len = u32::from_le_bytes([raw[2], raw[3], raw[4], raw[5]]) as usize;
    let Some(payload) = header_len
        .checked_add(comp_len)
        .and_then(|end| raw.get(header_len..end))
    else {
        return Ok(None); // torn checksum or frame body
    };
    let crc = raw[FRAME_HEADER_LEN..header_len]
        .try_into()
        .ok()
        .map(u32::from_le_bytes);
    let bytes = match codec {
        CODEC_RAW | CODEC_RAW_CRC => {
            // A RAW frame's two lengths are written identically; any
            // disagreement is a damaged header that could shorten the
            // frame and split off its marker (#1405) — fail closed.
            if raw_len != comp_len {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "journal RAW frame header lengths disagree",
                ));
            }
            payload.to_vec()
        }
        CODEC_DEFLATE_CRC => {
            use std::io::Read;

            use flate2::read::DeflateDecoder;
            // A torn checksummed deflate body is a damaged record, not
            // an I/O failure: hand it to the reader as non-intact.
            let mut buf = Vec::with_capacity(raw_len);
            match DeflateDecoder::new(payload).read_to_end(&mut buf) {
                Ok(_) if buf.len() == raw_len => buf,
                _ => Vec::new(),
            }
        }
        CODEC_DEFLATE => {
            use std::io::Read;

            use flate2::read::DeflateDecoder;
            let mut buf = Vec::with_capacity(raw_len);
            DeflateDecoder::new(payload).read_to_end(&mut buf)?;
            if buf.len() != raw_len {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "journal frame inflated to unexpected length",
                ));
            }
            buf
        }
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown journal frame codec {other}"),
            ));
        }
    };
    let intact = crc.is_none_or(|c| bytes.len() == raw_len && crc32fast::hash(&bytes) == c);
    Ok(Some(SegRecord {
        bytes,
        end: header_len + comp_len,
        intact,
    }))
}

/// The header length (checksum included) and body length of the frame at the
/// start of `raw`, or `None` when `raw` is shorter than the fixed header.
fn frame_lengths(raw: &[u8]) -> Option<(usize, usize)> {
    let header = raw.get(..FRAME_HEADER_LEN)?;
    let header_len = if codec_has_crc(header[1]) {
        FRAME_HEADER_LEN + FRAME_CRC_LEN
    } else {
        FRAME_HEADER_LEN
    };
    let comp_len = u32::from_le_bytes([header[6], header[7], header[8], header[9]]) as usize;
    Some((header_len, comp_len))
}

/// What [`next_raw_record`] found.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RawRecord {
    /// A whole physical record.
    Whole,
    /// `src` ended inside a record.
    Incomplete,
    /// `src` ended at a record boundary.
    End,
}

/// Reads the next physical record of `src` (a frame or a plaintext line) into
/// `raw`, undecoded, and nothing past it: THE streaming counterpart of
/// [`decode_segment_records`]' walk.
fn next_raw_record(src: &mut impl io::BufRead, raw: &mut Vec<u8>) -> io::Result<RawRecord> {
    raw.clear();
    let Some(&first) = src.fill_buf()?.first() else {
        return Ok(RawRecord::End);
    };
    let whole = if first == FRAME_MAGIC {
        src.by_ref()
            .take(FRAME_HEADER_LEN as u64)
            .read_to_end(raw)?;
        match frame_lengths(raw) {
            Some((header_len, comp_len)) => {
                let rest = (header_len - FRAME_HEADER_LEN) as u64 + comp_len as u64;
                src.by_ref().take(rest).read_to_end(raw)? as u64 == rest
            }
            None => false,
        }
    } else {
        src.read_until(b'\n', raw)?;
        raw.last() == Some(&b'\n')
    };
    Ok(if whole {
        RawRecord::Whole
    } else {
        RawRecord::Incomplete
    })
}

/// Decodes a segment file into its logical plaintext bytes — the concatenated
/// newline-terminated records the writer appended — transparently inflating any
/// compressed frames (see [`decode_segment_records`]).
///
/// A checksum-failing frame is corruption: fatal, never silently flattened.
/// Under [`TailPolicy::Strict`] (sealed segments — the archive path) an
/// incomplete trailing physical record is fatal too; [`TailPolicy::DropTorn`]
/// drops it as a crash mid-append (#1405).
fn decode_segment_bytes(path: &Path, tail: TailPolicy) -> io::Result<Vec<u8>> {
    let (records, incomplete) = decode_segment_records(&fs::read(path)?)?;
    if incomplete && tail == TailPolicy::Strict {
        return Err(incomplete_sealed_record(path));
    }
    if records.iter().any(|r| !r.intact) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("journal frame checksum mismatch in {}", path.display()),
        ));
    }
    Ok(records.into_iter().flat_map(|r| r.bytes).collect())
}

/// Streams the first `want` events of a journal segment from `src` into
/// `dst` (#4329 base copy), one physical record at a time, so memory stays
/// bounded by one record whatever the segment size. A record that lies wholly
/// inside the prefix is copied verbatim (its frame and checksum included);
/// the record that straddles `want` is cut into its first lines, written as
/// plaintext journal lines (a format every reader accepts). Returns the events
/// copied, fewer than `want` only when `src` ends first. A damaged record
/// before the end of the prefix fails closed.
pub(crate) fn copy_segment_prefix(
    src: &mut impl io::BufRead,
    dst: &mut impl Write,
    want: u64,
) -> io::Result<u64> {
    let mut copied = 0u64;
    let mut raw = Vec::new();
    while copied < want {
        if next_raw_record(src, &mut raw)? != RawRecord::Whole {
            break;
        }
        let Some(record) = decode_first_record(&raw)?.filter(|r| r.intact) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "damaged journal record during the base copy",
            ));
        };
        if !has_content(&record.bytes) {
            dst.write_all(&raw)?;
            continue;
        }
        let text = std::str::from_utf8(&record.bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let lines: Vec<&str> = text.split('\n').filter(|l| !l.trim().is_empty()).collect();
        let left = want - copied;
        if lines.len() as u64 <= left {
            dst.write_all(&raw)?;
            copied += lines.len() as u64;
        } else {
            for line in lines
                .iter()
                .take(usize::try_from(left).unwrap_or(usize::MAX))
            {
                dst.write_all(line.as_bytes())?;
                dst.write_all(b"\n")?;
            }
            copied = want;
        }
    }
    Ok(copied)
}

/// The fail-closed error for an incomplete physical record in a SEALED
/// segment (#1405).
fn incomplete_sealed_record(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "incomplete journal record in sealed segment {}",
            path.display()
        ),
    )
}

/// Whether `bytes` carries any content (a non-whitespace, non-NUL byte).
fn has_content(bytes: &[u8]) -> bool {
    bytes.iter().any(|&b| b != 0 && !b.is_ascii_whitespace())
}

/// Parses every record of a segment file with `parse` (one call per non-blank
/// line), returning the parsed values and the byte length of the VALID prefix —
/// the offset just past the last accepted record.
///
/// Frame-atomic (#1405): a record's lines are accepted or rejected as a UNIT.
/// Only the LAST content-carrying record may be a torn tail — a crash mid-append
/// can leave an unterminated/garbled line, NUL padding, or a full-length frame
/// whose reused-block payload is garbled — so a non-UTF-8 or
/// [`EventDecodeError::Malformed`] line THERE drops that whole record (never
/// exposing a frame's events without its trailing applied-entry marker), while
/// the same failure mid-file is genuine corruption and fatal. An
/// [`EventDecodeError::UnknownVariant`] is a complete record this build cannot
/// replay — never a torn write — so it is fatal anywhere (#1065, #1071).
fn read_segment_with<T>(
    path: &Path,
    tail: TailPolicy,
    parse: impl FnMut(&str) -> Result<T, EventDecodeError>,
) -> io::Result<(Vec<T>, u64)> {
    read_segment_span(path, SegmentSpan::WHOLE, tail, parse).map(|(v, end)| (v, end.byte))
}

/// The part of a segment file a [`read_segment_span`] reads.
#[derive(Clone, Copy)]
struct SegmentSpan {
    /// The byte offset to start at: 0, or an end a previous read returned.
    from: u64,
    /// Read this many events, and no physical record past them.
    limit: u64,
    /// Whether the physical record that straddles `limit` is read (whole) or
    /// left out.
    straddling: bool,
}

/// The last record boundary of a [`SegmentSpan`] read at or before its limit,
/// from which a later read can go on: how many of the returned events precede
/// it, and its byte offset in the file. Only a straddling record lies past it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SpanEnd {
    events: u64,
    byte: u64,
}

impl SegmentSpan {
    const WHOLE: Self = Self {
        from: 0,
        limit: u64::MAX,
        straddling: false,
    };
}

/// [`read_segment_with`] over one `span` of the file, streaming: it reads no
/// physical record past the span (#4481), except to tell a torn tail from
/// mid-file corruption once a record fails.
fn read_segment_span<T>(
    path: &Path,
    span: SegmentSpan,
    tail: TailPolicy,
    mut parse: impl FnMut(&str) -> Result<T, EventDecodeError>,
) -> io::Result<(Vec<T>, SpanEnd)> {
    let mut out = Vec::new();
    let mut end = SpanEnd {
        events: 0,
        byte: span.from,
    };
    // One open, not a check and then an open: a seal may rename the active
    // file in between.
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((out, end)),
        Err(e) => return Err(e),
    };
    file.seek(io::SeekFrom::Start(span.from))?;
    let mut src = BufReader::new(file);
    let mut raw = Vec::new();
    let mut at = span.from;
    while (out.len() as u64) < span.limit {
        let Some(record) = next_record(&mut src, &mut raw, path, tail)? else {
            break;
        };
        at += record.end as u64;
        if !record.carries() {
            continue;
        }
        let mut parsed = Vec::new();
        let mut failure: Option<(bool, io::Error)> = if record.intact {
            None
        } else {
            Some((
                true,
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "journal frame checksum mismatch",
                ),
            ))
        };
        let lines: &[u8] = if record.intact { &record.bytes } else { &[] };
        for line in lines.split(|&b| b == b'\n') {
            let line = match std::str::from_utf8(line) {
                Ok(s) => s,
                Err(e) => {
                    failure = Some((true, io::Error::new(io::ErrorKind::InvalidData, e)));
                    break;
                }
            };
            if line.trim().is_empty() {
                continue;
            }
            match parse(line) {
                Ok(v) => parsed.push(v),
                Err(e) => {
                    let tolerable = matches!(e, EventDecodeError::Malformed { .. });
                    failure = Some((tolerable, io::Error::new(io::ErrorKind::InvalidData, e)));
                    break;
                }
            }
        }
        match failure {
            None => {
                let events = (out.len() + parsed.len()) as u64;
                let straddles = events > span.limit;
                if !straddles || span.straddling {
                    out.extend(parsed);
                }
                if straddles {
                    break;
                }
                end = SpanEnd { events, byte: at };
            }
            Some((true, e)) if tail == TailPolicy::DropTorn => {
                // Torn only when no content-carrying record follows.
                while let Some(later) = next_record(&mut src, &mut raw, path, tail)? {
                    if later.carries() {
                        return Err(e);
                    }
                }
                tracing::warn!(
                    "dropping torn journal tail record in {}: {e}",
                    path.display()
                );
                break;
            }
            Some((_, e)) => return Err(e),
        }
    }
    Ok((out, end))
}

/// Reads and decodes the next physical record of the segment `path`, open as
/// `src`; `None` at its end. An incomplete final record is that end under
/// [`TailPolicy::DropTorn`] and an error under [`TailPolicy::Strict`].
fn next_record(
    src: &mut impl io::BufRead,
    raw: &mut Vec<u8>,
    path: &Path,
    tail: TailPolicy,
) -> io::Result<Option<SegRecord>> {
    let record = match next_raw_record(src, raw)? {
        RawRecord::End => return Ok(None),
        RawRecord::Whole => decode_first_record(raw)?,
        RawRecord::Incomplete => None,
    };
    if record.is_none() && tail == TailPolicy::Strict {
        return Err(incomplete_sealed_record(path));
    }
    Ok(record)
}

/// How [`read_segment_with`] treats a damaged/incomplete FINAL record (#1405).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum TailPolicy {
    /// The ACTIVE segment: a torn final record is a crash mid-append and is
    /// dropped whole.
    DropTorn,
    /// A SEALED segment: every record was fsynced before the seal, so a damaged
    /// final record is lost durable history and fails closed.
    Strict,
}

/// The byte length of `path`'s valid record prefix (see
/// [`read_segment_with`]): everything past it is a torn tail that recovery
/// drops. [`ActiveSegment::open`] truncates the active segment to it before
/// appending, so a retried write can never splice into a torn record's
/// advertised length (#1405).
fn valid_segment_len(path: &Path) -> io::Result<u64> {
    read_segment_with(path, TailPolicy::DropTorn, |line| {
        let json = line.split_once('\t').map_or(line, |(_, rest)| rest);
        decode_journal_event(json).map(|_| ())
    })
    .map(|(_, end)| end)
}

/// Whether the segmented journal is enabled for the persistent single-partition
/// path. On by default; set `NANOBPMN_JOURNAL_SEGMENTED=0` to fall back to the
/// legacy single-file journal (no compaction).
pub fn segmented_enabled() -> bool {
    match std::env::var("NANOBPMN_JOURNAL_SEGMENTED") {
        Ok(v) => !matches!(v.trim(), "0" | "false" | "off" | "no"),
        Err(_) => true,
    }
}

/// Opt-in escape hatch for the unrecoverable read-model compaction gap (see
/// [`CatchUpPlan::CompactedGap`] and [`catch_up_shard`]). When set truthy via
/// `NANOBPMN_READ_MODEL_LOSSY_REBUILD`, a boot that finds the read model below
/// the journal's compaction floor rebuilds it from the surviving journal tail —
/// **permanently dropping** the compacted-away history — instead of aborting.
/// Default (`false`) fails fast so the data loss is never silent.
pub fn read_model_lossy_rebuild_enabled() -> bool {
    match std::env::var("NANOBPMN_READ_MODEL_LOSSY_REBUILD") {
        Ok(v) => matches!(v.trim(), "1" | "true" | "on" | "yes"),
        Err(_) => false,
    }
}

/// Snapshot + compaction cadence from `NANOBPMN_SNAPSHOT_INTERVAL_MS` (default
/// 60 s, floored at 1 s). `0` disables periodic snapshots/compaction entirely
/// (the journal then grows unbounded, as in the legacy path). Returns `None`
/// when disabled.
pub fn snapshot_interval_from_env() -> Option<std::time::Duration> {
    match std::env::var("NANOBPMN_SNAPSHOT_INTERVAL_MS") {
        Ok(v) => match v.trim().parse::<u64>() {
            Ok(0) => None,
            Ok(ms) => Some(std::time::Duration::from_millis(ms.max(1000))),
            Err(_) => Some(std::time::Duration::from_secs(60)),
        },
        Err(_) => Some(std::time::Duration::from_secs(60)),
    }
}

/// A sealed (immutable) segment: the absolute event-index range it covers and
/// the file backing it.
#[derive(Clone, Debug)]
pub struct SealedSeg {
    /// Absolute index of this segment's first event.
    pub start: u64,
    /// Absolute index one past this segment's last event (== next segment start).
    pub end: u64,
    pub path: PathBuf,
    /// Per-partition cumulative event count at this segment's END, indexed by
    /// global partition id. Empty for the single-partition (legacy) path. Used
    /// by multi-partition compaction: a segment is deletable only once every
    /// partition `p`'s snapshot covers `per_partition_end[p]`. Also empty for a
    /// segment below a hole in the journal, whose counts nobody can tell:
    /// recovery did not use it, so compaction archives and removes it at once.
    pub per_partition_end: Vec<u64>,
}

/// The boundary produced by sealing the active segment: the absolute event
/// count it now covers (`== next segment start`), plus (multi-partition only)
/// the per-partition cumulative counts at that boundary.
#[derive(Clone, Debug)]
pub struct SealInfo {
    pub end: u64,
    /// Per-partition cumulative event count at the seal boundary, indexed by
    /// global partition id. Empty for the single-partition (legacy) path. The
    /// snapshot maintenance tick reads this partition's entry as its snapshot's
    /// covered count.
    pub per_partition_end: Vec<u64>,
}

impl SealedSeg {
    /// Whether the file is still there: compaction deletes it before it drops
    /// the registry entry. A failed check counts as there, so the read
    /// reports the real error instead of a compacted segment.
    fn on_disk(&self) -> bool {
        self.path.try_exists().unwrap_or(true)
    }
}

/// State shared between the writer thread (which seals segments) and the
/// snapshot/compaction maintenance task (which reads boundaries and deletes
/// covered segments). Lives in an `Arc`.
pub struct SegShared {
    /// Directory holding the segments, snapshots and head file.
    pub dir: PathBuf,
    /// Absolute path of the active segment (`<dir>/journal.jsonl`).
    pub active_path: PathBuf,
    /// Cumulative count of events durably appended across all segments
    /// (sealed + active). Advanced by the writer after each batch.
    pub total_events: AtomicU64,
    /// Absolute index of the active segment's first event (advanced on each
    /// seal, under the [`sealed`](Self::sealed) lock).
    pub active_start: AtomicU64,
    /// Sealed segments, ascending by `start`. Mutated by the writer on seal and
    /// by compaction on delete. A seal registers its segment and advances the
    /// active starts under this one lock (#4489), so under it a position below
    /// the active start that no entry holds has been compacted away.
    pub sealed: Mutex<Vec<SealedSeg>>,
    /// Active-segment seal threshold in bytes (`u64::MAX` disables it).
    pub segment_bytes: u64,
    /// Per-partition cumulative event count across all segments (sealed +
    /// active), indexed by global partition id. Advanced by the writer per
    /// batch. Empty for the single-partition (legacy) path — its presence is
    /// what makes the writer track partitions and seal-time sidecars.
    pub per_partition_total: Vec<AtomicU64>,
    /// Per-partition cumulative count at the ACTIVE segment's first event
    /// (advanced on each seal), indexed by global partition id. Persisted to
    /// [`PPHEAD_NAME`] so `base_p` is recoverable when every sealed segment has
    /// been compacted away. Empty for the single-partition path.
    pub per_partition_active_start: Vec<AtomicU64>,
    /// Whether the writer frame-compresses group-commit batches before they hit
    /// the active segment (the value codec). Set from
    /// [`journal_compress_from_env`] on the segmented path; always `false` on the
    /// legacy single-file path.
    pub compress: bool,
    /// Serializes every checkpoint cycle (capture -> seal -> publish) over this
    /// journal directory (#1405). The periodic maintenance tick holds it from
    /// capture through publish, and adopting a Raft snapshot as the recovery
    /// base ([`Journal::checkpoint_base`](crate::journal::Journal::checkpoint_base))
    /// requires a [`CheckpointPermit`] from it — so an older periodic capture can
    /// never be published OVER a newer adopted base. Acquire it BEFORE entering
    /// the engine actor (never on it) so the two paths cannot deadlock.
    pub checkpoint_gate: Arc<tokio::sync::Mutex<()>>,
    /// Where the last single-partition chunk read stopped (#4481), so the
    /// next read of the same segment resumes at that byte offset instead of
    /// decoding the segment from its start: a standby tail poll then costs
    /// O(records returned), not O(segment).
    pub chunk_cursor: Mutex<Option<ChunkCursor>>,
    /// Lets a base copy pause the writer between two write cycles (#4343).
    pub write_gate: WriteGate,
}

/// Pauses the journal writer between two write cycles (#4343). A base copy of
/// a multi-partition journal uses it to bring every read-model shard to one
/// journal position. The writer holds the gate for a whole cycle (append,
/// count, forward to the exporters, seal), so while it is paused the counts,
/// the file and the exporter queues agree.
#[derive(Default)]
pub struct WriteGate {
    state: Mutex<GateState>,
    changed: std::sync::Condvar,
}

#[derive(Default)]
struct GateState {
    pauses: usize,
    writing: bool,
}

impl WriteGate {
    fn wait(&self, blocked: impl Fn(&GateState) -> bool) -> std::sync::MutexGuard<'_, GateState> {
        self.wait_from(self.lock(), blocked)
    }

    fn wait_from<'a>(
        &self,
        state: std::sync::MutexGuard<'a, GateState>,
        blocked: impl Fn(&GateState) -> bool,
    ) -> std::sync::MutexGuard<'a, GateState> {
        self.changed
            .wait_while(state, |s| blocked(s))
            .unwrap_or_else(|e| e.into_inner())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn update(&self, change: impl FnOnce(&mut GateState)) {
        change(&mut self.lock());
        self.changed.notify_all();
    }

    /// Starts one write cycle, once no pause is held. `before_wait` runs first
    /// when a pause is held: the async writer flushes its acknowledged tail
    /// there, so a pause does not widen its power-loss window.
    pub(crate) fn enter(&self, before_wait: impl FnOnce()) -> WriteCycle<'_> {
        // One guard from the check to `writing`: a pause arriving in between
        // would hold the cycle back without `before_wait`.
        let mut state = self.lock();
        if state.pauses > 0 {
            drop(state);
            before_wait();
            state = self.lock();
        }
        self.wait_from(state, |s| s.pauses > 0).writing = true;
        WriteCycle(self)
    }

    #[cfg(test)]
    pub(crate) fn is_paused(&self) -> bool {
        self.lock().pauses > 0
    }

    /// Stops new write cycles and waits for the running one to end. Writes
    /// queue behind the pause until the guard is dropped: hold it briefly.
    pub(crate) fn pause(&self) -> WritePause<'_> {
        self.update(|s| s.pauses += 1);
        let pause = WritePause(self);
        drop(self.wait(|s| s.writing));
        pause
    }
}

/// One running write cycle ([`WriteGate::enter`]).
pub(crate) struct WriteCycle<'a>(&'a WriteGate);

impl Drop for WriteCycle<'_> {
    fn drop(&mut self) {
        self.0.update(|s| s.writing = false);
    }
}

/// A held writer pause ([`WriteGate::pause`]).
pub(crate) struct WritePause<'a>(&'a WriteGate);

impl Drop for WritePause<'_> {
    fn drop(&mut self) {
        self.0.update(|s| s.pauses = s.pauses.saturating_sub(1));
    }
}

/// A resume point inside one segment file for [`read_chunk_with`] (#4481):
/// the byte offset just past a record boundary and the absolute position of
/// the first event at that offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkCursor {
    path: PathBuf,
    /// Absolute position of the segment's first event; tells a reopened
    /// active segment (after a seal) apart from the one the cursor was in.
    seg_start: u64,
    /// Absolute position of the first event at `byte`.
    position: u64,
    byte: u64,
}

/// Proof of holding a journal directory's
/// [`checkpoint_gate`](SegShared::checkpoint_gate) (#1405). Obtained only via
/// [`SegShared::checkpoint_permit`], so a checkpoint that must not interleave
/// with another cycle cannot be called without it.
pub struct CheckpointPermit {
    gate: Arc<tokio::sync::Mutex<()>>,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

impl CheckpointPermit {
    /// Whether this permit was issued by `shared`'s gate.
    pub fn is_for(&self, shared: &SegShared) -> bool {
        Arc::ptr_eq(&self.gate, &shared.checkpoint_gate)
    }
}

impl SegShared {
    /// Waits for this directory's checkpoint gate (see
    /// [`checkpoint_gate`](SegShared::checkpoint_gate)). Call off the engine
    /// actor, then hold the permit across the whole capture -> publish cycle.
    pub async fn checkpoint_permit(&self) -> CheckpointPermit {
        let gate = self.checkpoint_gate.clone();
        let guard = gate.clone().lock_owned().await;
        CheckpointPermit {
            gate,
            _guard: guard,
        }
    }

    /// Non-blocking [`checkpoint_permit`](SegShared::checkpoint_permit): `None`
    /// while another checkpoint cycle holds the gate.
    pub fn try_checkpoint_permit(&self) -> Option<CheckpointPermit> {
        let gate = self.checkpoint_gate.clone();
        let guard = gate.clone().try_lock_owned().ok()?;
        Some(CheckpointPermit {
            gate,
            _guard: guard,
        })
    }

    /// A non-segmenting shared state for the legacy single-file paths
    /// (`Journal::open_partition`, `SharedWriter`): an infinite seal threshold
    /// means the writer never rotates, so the file keeps its given path and
    /// behaves exactly as before. The active path is the caller's journal file.
    pub fn legacy(active_path: PathBuf) -> Arc<Self> {
        let dir = crate::snapstream::sync_dir_of(&active_path).to_path_buf();
        Arc::new(Self {
            dir,
            active_path,
            total_events: AtomicU64::new(0),
            active_start: AtomicU64::new(0),
            sealed: Mutex::new(Vec::new()),
            segment_bytes: u64::MAX,
            per_partition_total: Vec::new(),
            per_partition_active_start: Vec::new(),
            compress: false,
            checkpoint_gate: Arc::default(),
            chunk_cursor: Mutex::default(),
            write_gate: WriteGate::default(),
        })
    }

    fn sealed_name(&self, start: u64) -> PathBuf {
        self.dir
            .join(format!("{SEG_PREFIX}{start:020}{SEG_SUFFIX}"))
    }

    /// The bytes of the records after the last segment in `sealed`, which the
    /// caller holds locked. A seal renames the active segment well before it
    /// registers it, and that segment can be far past its size limit while a
    /// checkpoint defers seals: it counts as active until then (#5070).
    pub(crate) fn unregistered_bytes(&self, _sealed: &[SealedSeg]) -> u64 {
        let bytes = |path: &Path| fs::metadata(path).ok().map(|m| m.len());
        // At most one seal can be in progress: it cannot register its segment,
        // and so not end, while the lock is held.
        let sealing = self.sealed_name(self.active_start.load(Ordering::Acquire));
        let before = bytes(&sealing);
        let active = bytes(&self.active_path).unwrap_or(0);
        if let Some(b) = before {
            return b.saturating_add(active);
        }
        match bytes(&sealing) {
            // Renamed since the first look: read the new active segment.
            Some(b) => b.saturating_add(bytes(&self.active_path).unwrap_or(0)),
            None => active,
        }
    }

    fn head_path(&self) -> PathBuf {
        self.dir.join(HEAD_NAME)
    }

    /// The uncompacted journal footprint still on disk (#1385): `(segments,
    /// bytes)` over every sealed segment file plus the active one. Measured from
    /// the DIRECTORY, not the in-memory sealed registry: compaction drops a
    /// registry entry even when deleting its file fails, and such a retained file
    /// still occupies disk, so the registry would under-report and could clear
    /// the byte-budget alert incorrectly. Per-partition sidecars are excluded. A
    /// file that vanishes mid-scan (raced with compaction) counts as 0 bytes.
    /// This is what grows without bound when snapshots stop succeeding (#1383).
    ///
    /// Rotation race: if the writer seals between the active-file read and the
    /// directory scan, the just-sealed file is the SAME file (same inode) as
    /// the active one already counted. On Unix it is identified by `(dev,
    /// ino)` and counted once, so a seal never double-counts bytes.
    pub fn uncompacted_usage(&self) -> (u64, u64) {
        self.usage_with_active(fs::metadata(&self.active_path).ok())
    }

    /// [`uncompacted_usage`](Self::uncompacted_usage) with the active file's
    /// metadata already read — split out so the seal-between-reads
    /// interleaving is tested deterministically.
    fn usage_with_active(&self, active: Option<fs::Metadata>) -> (u64, u64) {
        let mut segments = 1u64;
        let mut bytes = active.as_ref().map_or(0, fs::Metadata::len);
        if let Ok(entries) = fs::read_dir(&self.dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.starts_with(SEG_PREFIX) && !name.ends_with(PP_META_SUFFIX) {
                    let Ok(meta) = entry.metadata() else { continue };
                    if let Some(a) = active.as_ref()
                        && same_file(a, &meta)
                    {
                        // Sealed after we read it as active: already counted
                        // (take the larger size in case of a final append).
                        bytes = bytes - a.len() + a.len().max(meta.len());
                        continue;
                    }
                    segments += 1;
                    bytes += meta.len();
                }
            }
        }
        (segments, bytes)
    }

    /// Number of partitions this log tracks (0 for the single-partition legacy
    /// path, which does no per-partition bookkeeping).
    pub fn partitions(&self) -> usize {
        self.per_partition_total.len()
    }

    /// Advances the per-partition cumulative counts by `deltas` (indexed by
    /// global partition id). A no-op for the legacy path (empty vectors).
    pub fn add_partition_events(&self, deltas: &[u64]) {
        for (slot, delta) in self.per_partition_total.iter().zip(deltas) {
            if *delta != 0 {
                slot.fetch_add(*delta, Ordering::Release);
            }
        }
    }

    /// Snapshot of the current per-partition cumulative totals.
    pub(crate) fn per_partition_totals(&self) -> Vec<u64> {
        self.per_partition_total
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .collect()
    }

    /// Snapshot of the per-partition active-segment start counts.
    pub(crate) fn per_partition_starts(&self) -> Vec<u64> {
        self.per_partition_active_start
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .collect()
    }

    fn pp_meta_path(&self, start: u64) -> PathBuf {
        self.dir.join(format!(
            "{SEG_PREFIX}{start:020}{SEG_SUFFIX}{PP_META_SUFFIX}"
        ))
    }

    fn pphead_path(&self) -> PathBuf {
        self.dir.join(PPHEAD_NAME)
    }
}

/// The active segment owned by the writer thread: the open append handle plus
/// the bookkeeping needed to seal it. Used by both writer loops (legacy and
/// segmented) so segmentation is transparent to the group-commit machinery; the
/// legacy path simply uses `segment_bytes == u64::MAX` and never rotates.
pub struct ActiveSegment {
    shared: Arc<SegShared>,
    file: File,
    bytes: u64,
    /// Whether the directory sync of an earlier seal failed. The next seal
    /// repeats it even when it has no records to seal (#4537).
    names_unsynced: bool,
    /// Syncs the journal directory; a test replaces it to make it fail or stall.
    pub(crate) sync_dir: fn(&Path) -> io::Result<()>,
    #[cfg(test)]
    pub(crate) fsyncs: Arc<AtomicU64>,
    /// Runs on the writer thread before each [`fsync`](Self::fsync): a test
    /// blocks in it to hold the writer between the write and its sync.
    #[cfg(test)]
    pub(crate) before_fsync: Option<Box<dyn Fn() + Send>>,
}

impl ActiveSegment {
    /// Opens (creating, positioned to append) the active segment for `shared`.
    pub fn open(shared: Arc<SegShared>) -> io::Result<Self> {
        // Truncate any torn tail first (#1405): recovery drops it, but its
        // bytes would otherwise stay in front of the next append — a retried
        // write could then fill a torn frame's advertised length with new
        // bytes, and a later recovery would parse a mixed record.
        if let Ok(meta) = fs::metadata(&shared.active_path) {
            let valid = valid_segment_len(&shared.active_path)?;
            if valid < meta.len() {
                tracing::warn!(
                    "truncating torn tail of {} from {} to {valid} bytes",
                    shared.active_path.display(),
                    meta.len()
                );
                let f = OpenOptions::new().write(true).open(&shared.active_path)?;
                f.set_len(valid)?;
                sync_file(&f)?;
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&shared.active_path)?;
        // Syncing the events never makes the file's NAME durable: a power loss
        // could drop the whole segment, acknowledged events included (#4563).
        // A file that already exists needs it too: the process that created it
        // may have died, or failed, before this sync.
        fsync_dir(&shared.dir)?;
        let bytes = file.metadata().map(|m| m.len()).unwrap_or(0);
        Ok(Self {
            shared,
            file,
            bytes,
            names_unsynced: false,
            sync_dir: fsync_dir,
            #[cfg(test)]
            fsyncs: Arc::default(),
            #[cfg(test)]
            before_fsync: None,
        })
    }

    /// Access to the shared seal/boundary state, for the writer loop to bump
    /// per-partition counters and consult segment boundaries.
    pub fn shared(&self) -> &Arc<SegShared> {
        &self.shared
    }

    /// Appends a group-committed batch of `events` (already serialized to
    /// newline-terminated `buf`) to the active segment. When the shared state
    /// has `compress` set, the batch is frame-compressed first (see
    /// [`frame_compress`]) so the *physical* write — the disk-bandwidth wall for
    /// large payloads — shrinks; `self.bytes` therefore tracks on-disk bytes, so
    /// size-based sealing rotates on physical size.
    pub fn write_all(&mut self, buf: &[u8], events: u64) -> io::Result<()> {
        // A batch that already contains an atomic frame (#1405) is written
        // verbatim: re-framing it would nest a frame inside a frame, which the
        // reader does not decode. Serialized JSON never contains a raw
        // `FRAME_MAGIC` byte (serde escapes control characters), so its
        // presence means a pre-framed record.
        let written = if self.shared.compress
            && !buf.contains(&FRAME_MAGIC)
            && let Some(frame) = frame_compress(buf, events)
        {
            self.file.write_all(&frame)?;
            frame.len() as u64
        } else {
            self.file.write_all(buf)?;
            buf.len() as u64
        };
        self.bytes += written;
        self.shared
            .total_events
            .fetch_add(events, Ordering::Release);
        Ok(())
    }

    /// Forces a durability barrier on the active segment.
    pub fn fsync(&mut self) -> io::Result<()> {
        #[cfg(test)]
        if let Some(hold) = &self.before_fsync {
            hold();
        }
        #[cfg(test)]
        self.fsyncs.fetch_add(1, Ordering::SeqCst);
        sync_file(&self.file)
    }

    /// Seals the active segment if it has grown past the size threshold,
    /// returning the boundary when a seal happened.
    ///
    /// Coordinated with the checkpoint gate (#1473): a size-based seal is
    /// DEFERRED (to the next write) while any checkpoint permit holder — a
    /// checkpoint cycle or an online durable recovery read — holds the gate, so
    /// a writer can never rename the active segment between a reader's
    /// sealed-file listing and its active-file read. `try_lock` keeps the
    /// writer thread non-blocking; the segment merely overshoots its threshold
    /// for the duration of the permit.
    pub fn maybe_seal(&mut self) -> io::Result<Option<SealInfo>> {
        if self.bytes >= self.shared.segment_bytes && self.bytes > 0 {
            let gate = Arc::clone(&self.shared.checkpoint_gate);
            let Ok(_gate) = gate.try_lock() else {
                return Ok(None);
            };
            Ok(Some(self.seal()?))
        } else {
            Ok(None)
        }
    }

    /// Seals the active segment: fsync, rename it to its sealed name (keyed by
    /// its start index), record the boundary, persist the new active start, and
    /// open a fresh empty active segment. Returns the sealed boundary, once
    /// the sealed names are durable. An error means they may not be; the next
    /// seal syncs them again.
    pub fn seal(&mut self) -> io::Result<SealInfo> {
        // Flush everything we are about to make immutable.
        sync_file(&self.file)?;

        let start = self.shared.active_start.load(Ordering::Acquire);
        let end = self.shared.total_events.load(Ordering::Acquire);
        // Per-partition boundary counts (empty on the single-partition path).
        let per_partition_end = self.shared.per_partition_totals();
        let per_partition_start = self.shared.per_partition_starts();

        // An empty active segment has nothing to seal; just report the boundary.
        if end == start {
            if self.names_unsynced {
                self.sync_names()?;
            }
            return Ok(SealInfo {
                end,
                per_partition_end,
            });
        }

        let sealed_path = self.shared.sealed_name(start);
        // Persist this segment's per-partition START counts (its END is derived
        // by demuxing on recovery) BEFORE the rename is made durable, so a
        // surviving segment always has its sidecar for `base_p` recovery.
        if !per_partition_start.is_empty() {
            warn_unsaved(write_pp_meta(
                &self.shared.pp_meta_path(start),
                &per_partition_start,
            ));
        }
        fs::rename(&self.shared.active_path, &sealed_path)?;

        self.names_unsynced = true;

        // Open a fresh active segment and make the rename durable.
        self.file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.shared.active_path)?;
        self.bytes = 0;
        let synced = self.sync_names();

        // Persist the new active start (per partition too, so `base_p` survives
        // even once every sealed segment is compacted) before the segment is
        // registered, and so before it can be compacted.
        warn_unsaved(write_head(&self.shared.head_path(), end));
        if !per_partition_end.is_empty() {
            warn_unsaved(write_pphead(&self.shared.pphead_path(), &per_partition_end));
        }

        // Publish the boundary and the segment as one step (#4489): a seal
        // stalled in the I/O above has published neither, so no reader takes
        // its events for compacted ones. Also when the sync failed: the state
        // must match the renamed file, or a later seal would seal the same
        // range again (#4537).
        let mut sealed = self.shared.sealed.lock().unwrap_or_else(|e| e.into_inner());
        self.shared.active_start.store(end, Ordering::Release);
        for (slot, v) in self
            .shared
            .per_partition_active_start
            .iter()
            .zip(&per_partition_end)
        {
            slot.store(*v, Ordering::Release);
        }
        sealed.push(SealedSeg {
            start,
            end,
            path: sealed_path,
            per_partition_end: per_partition_end.clone(),
        });
        drop(sealed);

        synced?;

        Ok(SealInfo {
            end,
            per_partition_end,
        })
    }

    /// Makes the names of the sealed segments durable.
    fn sync_names(&mut self) -> io::Result<()> {
        (self.sync_dir)(&self.shared.dir)?;
        self.names_unsynced = false;
        Ok(())
    }
}

/// The directory barrier of a rename, create or remove in the journal
/// directory. A failure is an error: the caller must not rely on a name that a
/// power loss may still drop.
pub(crate) use crate::durable_fs::sync_dir as fsync_dir;
pub(crate) use crate::durable_fs::sync_file;

/// Atomically replaces a boundary file, contents synced before the rename, so a
/// power loss leaves the old or the new contents, never an empty file. The new
/// NAME is durable only after the caller's [`fsync_dir`]. The staging name is
/// unique: a seal and a compaction may write the same file at once.
fn write_boundary(path: &Path, contents: &str) -> io::Result<()> {
    #[cfg(test)]
    boundary_stall::wait(path);
    let tmp = unique_tmp_path(path);
    let written = File::create(&tmp)
        .and_then(|mut f| {
            f.write_all(contents.as_bytes())?;
            sync_file(&f)
        })
        .and_then(|()| fs::rename(&tmp, path));
    if written.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    written
}

/// Test hook: stalls the next write of one boundary file, as a slow disk would.
#[cfg(test)]
pub(crate) mod boundary_stall {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use std::sync::mpsc::{Receiver, Sender, channel};

    static ARMED: Mutex<Vec<(PathBuf, Receiver<()>)>> = Mutex::new(Vec::new());

    /// Stalls the next write of `path` until the returned sender drops.
    pub(crate) fn arm(path: &Path) -> Sender<()> {
        let (release, released) = channel();
        ARMED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((path.to_path_buf(), released));
        release
    }

    pub(super) fn wait(path: &Path) {
        let mut armed = ARMED.lock().unwrap_or_else(|e| e.into_inner());
        let found = armed.iter().position(|(p, _)| p == path);
        let released = found.map(|at| armed.swap_remove(at).1);
        drop(armed);
        if let Some(released) = released {
            let _ = released.recv();
        }
    }
}

/// A seal's boundary files are best-effort: the segments still hold what they
/// say, and compaction saves them again before it removes one
/// ([`save_boundary_after`]).
fn warn_unsaved(written: io::Result<()>) {
    if let Err(e) = written {
        tracing::warn!("saving a journal segment boundary failed: {e}");
    }
}

/// Writes the active-segment start index to the head file
/// ([`write_boundary`]), so it is recoverable even when every sealed segment has
/// been compacted.
fn write_head(path: &Path, active_start: u64) -> io::Result<()> {
    write_boundary(path, &active_start.to_string())
}

fn read_head(path: &Path) -> io::Result<Option<u64>> {
    Ok(read_boundary(path)?.and_then(|s| s.trim().parse::<u64>().ok()))
}

/// Reads a [`write_boundary`] file: `None` when it is missing or not text. A
/// failed read is an error (#4610): taken as a missing file, it would make
/// recovery number the journal's events from the wrong one.
fn read_boundary(path: &Path) -> io::Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(s) => Ok(Some(s)),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::InvalidData
            ) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// Serializes a per-partition count vector as a compact comma-separated line.
pub(crate) fn encode_counts(counts: &[u64]) -> String {
    counts
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn decode_counts(s: &str) -> Option<Vec<u64>> {
    let s = s.trim();
    if s.is_empty() {
        return Some(Vec::new());
    }
    s.split(',').map(|p| p.trim().parse::<u64>().ok()).collect()
}

/// Writes a sealed segment's per-partition START counts sidecar
/// ([`write_boundary`]).
pub(crate) fn write_pp_meta(path: &Path, per_partition_start: &[u64]) -> io::Result<()> {
    write_boundary(path, &encode_counts(per_partition_start))
}

/// The name of the START counts sidecar of the sealed segment at `start`.
pub(crate) fn pp_meta_name(start: u64) -> String {
    format!("{SEG_PREFIX}{start:020}{SEG_SUFFIX}{PP_META_SUFFIX}")
}

pub(crate) fn read_pp_meta(path: &Path) -> io::Result<Option<Vec<u64>>> {
    Ok(read_boundary(path)?.and_then(|s| decode_counts(&s)))
}

/// Writes the active segment's per-partition start counts ([`write_boundary`]),
/// so `base_p` is recoverable when every sealed segment has been compacted.
pub(crate) fn write_pphead(path: &Path, per_partition_active_start: &[u64]) -> io::Result<()> {
    write_boundary(path, &encode_counts(per_partition_active_start))
}

pub(crate) fn read_pphead(path: &Path) -> io::Result<Option<Vec<u64>>> {
    Ok(read_boundary(path)?.and_then(|s| decode_counts(&s)))
}

/// A persisted snapshot: the engine's compact state plus the absolute event
/// count it covers (== the sealed-segment boundary at snapshot time).
///
/// **Legacy (v0/v1/v2) monolithic framing only.** At v3 the local snapshot is
/// the chunked sidecar stream (`snapstream`), not this struct; this type is
/// retained solely to decode pre-v3 `snapshot.*.bin` files on the
/// backward-compat read path.
#[derive(serde::Serialize, serde::Deserialize)]
struct PersistedSnapshot {
    covered_events: u64,
    engine: EngineSnapshot,
    /// The rebase-floor identity this snapshot was published under (#1405),
    /// stamped by [`write_snapshot`] when its `covered_events` equals the
    /// floor's boundary (see [`RebaseFloor`]). Additive: absent on every older
    /// snapshot (decodes as `None`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_id: Option<u64>,
}

/// The `format_version` at which the local snapshot payload is the chunked
/// sidecar stream (control frame + bounded instance-chunk frames + terminal end
/// frame) rather than a monolithic JSON value (#1463). At and above this version
/// the reader streams; below it the payload is a legacy monolith.
const STREAMING_SNAPSHOT_FORMAT_VERSION: u32 = 3;

// ----------------------------------------------------------------------------
// Versioned, self-describing snapshot envelope (L2 / #1068).
//
// Historically a `snapshot.*.bin` / `msnapshot.bin` was bare `serde_json` of the
// payload struct with no version marker: there was no way to tell which format a
// file was — or that this build cannot read it — without attempting a full
// deserialize (and a failed deserialize was silently swallowed via `.ok()?`,
// which could rewind durable state — the #1065 incident).
//
// The new layout prepends an ALWAYS-parseable, minimal, single-line JSON
// **header** terminated by `\n`, then the existing serialized payload:
//
//     {"format_version":1,"incarnation":<u64>,"engine_fingerprint":"<str>"}\n
//     <payload json bytes...>
//
// The header shape is FIXED FOR ALL TIME (never add/rename a header field) so
// any future build can read `format_version` without deserializing the payload
// body. Compact `serde_json` never emits a raw `0x0A`, so the first `\n` is an
// unambiguous header/payload delimiter and its ABSENCE marks a legacy headerless
// file (treated as `format_version = 0`).
// ----------------------------------------------------------------------------

/// Data-dir file holding this durable lifetime's incarnation id (see
/// [`SnapshotHeader::incarnation`]). Generated once per data dir and stamped
/// into every snapshot header.
pub(crate) const INCARNATION_NAME: &str = "journal.incarnation";

/// Infix marking a [`unique_tmp_path`] staging file, so recovery can sweep the
/// leftovers of a crash mid-write.
pub(crate) const UNIQUE_TMP_INFIX: &str = ".stage-";

/// A staging path for an atomic `tmp + rename` publish of `path` that is unique
/// per process AND per call (#1405): two concurrent publishers of the same file
/// (e.g. a periodic checkpoint and a Raft-snapshot adoption) must never share a
/// temp file, or one could rename the other's half-written bytes into place.
fn unique_tmp_path(path: &Path) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let mut name = path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(format!(
        "{UNIQUE_TMP_INFIX}{}-{seq}.tmp",
        std::process::id()
    ));
    path.with_file_name(name)
}

/// Removes staging files a crash left behind mid-publish (see
/// [`unique_tmp_path`]). Best-effort: a leftover is only wasted disk, never
/// read as state.
fn sweep_unique_tmp(dir: &Path) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    for entry in rd.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.contains(UNIQUE_TMP_INFIX) && name.ends_with(".tmp") {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// Filename of the durable REBASE FLOOR (#1405) for the single-partition layout,
/// or for partition `p` of the multi-partition layout. Present only once a Raft
/// snapshot was adopted as this journal's recovery base: the journal's own
/// history does NOT contain the adopted state, so recovery is valid only from a
/// snapshot covering at least the floor.
fn rebase_floor_path(dir: &Path, partition: Option<u64>) -> PathBuf {
    match partition {
        None => dir.join("journal.rebase-floor"),
        Some(p) => dir.join(format!("journal.rebase-floor.p{p}")),
    }
}

/// A durable rebase floor (#1405): the journal boundary an adopted Raft base
/// was checkpointed at, plus a unique IDENTITY for that adoption. Adopting a
/// snapshot appends no journal events, so an OLDER checkpoint can sit at the
/// very same boundary; the boundary alone cannot tell it from the adopted base.
/// The id can: the base snapshot is stamped with it (see [`floor_stamp`]), so
/// a same-boundary snapshot without it predates the adoption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RebaseFloor {
    covered: u64,
    /// `None` only for a legacy count-only floor file.
    id: Option<u64>,
}

impl RebaseFloor {
    /// Whether a snapshot covering `covered`, stamped `base_id`, holds the
    /// adopted base: strictly past the boundary (a later checkpoint, which
    /// captured the adopted state plus a suffix), or AT it and carrying this
    /// floor's identity.
    fn satisfied_by(&self, covered: u64, base_id: Option<u64>) -> bool {
        covered > self.covered
            || (covered == self.covered && (self.id.is_none() || base_id == self.id))
    }
}

/// A fresh identity for one adoption: unique per process lifetime (counter)
/// and across restarts (wall clock + pid).
fn fresh_rebase_id() -> u64 {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    nanos ^ (u64::from(std::process::id()) << 40) ^ SEQ.fetch_add(1, Ordering::Relaxed)
}

/// [`publish_rebase_floor`] under a fresh identity no staged base carries.
#[cfg(test)]
pub(crate) fn write_rebase_floor(
    dir: &Path,
    partition: Option<u64>,
    covered: u64,
) -> io::Result<()> {
    publish_rebase_floor(dir, partition, covered, fresh_rebase_id())
}

/// Durably records the rebase floor (see [`rebase_floor_path`]) BEFORE the
/// adopted base snapshot is published, so there is no crash window in which
/// the base is relied on but unprotected: a crash between the two leaves a
/// floor no snapshot satisfies — not even an older checkpoint at the same
/// boundary, which lacks this floor's fresh identity. Recovery then finishes
/// the base staged under `id` ([`resume_staged_base`]), or fails closed when
/// it cannot, and never replays a history that lacks the adopted state.
pub(crate) fn publish_rebase_floor(
    dir: &Path,
    partition: Option<u64>,
    covered: u64,
    id: u64,
) -> io::Result<()> {
    let path = rebase_floor_path(dir, partition);
    let tmp = unique_tmp_path(&path);
    {
        let mut f = File::create(&tmp)?;
        f.write_all(format!("{covered} {id}").as_bytes())?;
        sync_file(&f)?;
    }
    fs::rename(&tmp, &path)?;
    fsync_dir(dir)
}

/// The filename prefix of a staged base (see [`StagedBase`]).
pub(crate) const STAGED_BASE_PREFIX: &str = "journal.rebase-base";

/// The staged-base filename prefix of `partition` (`None`: single-partition
/// layout); the base's identity follows it.
fn staged_base_prefix(partition: Option<u64>) -> String {
    match partition {
        None => format!("{STAGED_BASE_PREFIX}."),
        Some(p) => format!("{STAGED_BASE_PREFIX}.p{p}."),
    }
}

/// An adopted recovery base, written whole and durably BEFORE the rebase floor
/// that names it (#4500): the redo record of the adoption. Once the floor is
/// down, nothing older may be recovered from, while the base itself still has
/// to reach the var store and the snapshot file. A member killed in between
/// could otherwise never boot again; with this file recovery finishes the job
/// ([`resume_staged_base`]).
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct StagedBase {
    /// The [`SNAPSHOT_FORMAT_VERSION`] `snapshot` was written at.
    format_version: u32,
    /// The identity the rebase floor will carry.
    id: u64,
    covered: u64,
    /// Whether `snapshot` is control-only, its variables being in the var
    /// store plus `upserts`/`forgets`.
    lean: bool,
    /// The adoption's read-model reconcile marker ([`mark_reseed_pending`]), a
    /// file name in the journal directory.
    marker: Option<String>,
    snapshot: EngineSnapshot,
    upserts: Vec<(
        nanobpmn_engine_core::Key,
        Arc<std::collections::BTreeMap<String, nanobpmn_engine_core::Value>>,
    )>,
    forgets: Vec<nanobpmn_engine_core::Key>,
    /// The backfill floor ([`raise_backfill_floor`]) of an adoption that
    /// replaced a diverged journal.
    backfill_floor: Option<u64>,
}

/// The part of a [`StagedBase`] still needed once its snapshot is published.
#[derive(serde::Deserialize)]
struct StagedConfirmation {
    id: u64,
    covered: u64,
    marker: Option<String>,
}

impl StagedBase {
    pub(crate) fn new(
        covered: u64,
        lean: bool,
        snapshot: EngineSnapshot,
        marker: Option<&Path>,
    ) -> Self {
        Self {
            format_version: SNAPSHOT_FORMAT_VERSION,
            id: fresh_rebase_id(),
            covered,
            lean,
            marker: marker
                .and_then(Path::file_name)
                .map(|name| name.to_string_lossy().into_owned()),
            snapshot,
            upserts: Vec::new(),
            forgets: Vec::new(),
            backfill_floor: None,
        }
    }

    /// Fences the history below `floor` out of every settlement backfill.
    pub(crate) fn with_backfill_floor(mut self, floor: Option<u64>) -> Self {
        self.backfill_floor = floor;
        self
    }

    /// Adds a lean checkpoint's variable delta.
    pub(crate) fn with_vars(
        mut self,
        upserts: Vec<(
            nanobpmn_engine_core::Key,
            Arc<std::collections::BTreeMap<String, nanobpmn_engine_core::Value>>,
        )>,
        forgets: Vec<nanobpmn_engine_core::Key>,
    ) -> Self {
        self.upserts = upserts;
        self.forgets = forgets;
        self
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }
}

/// Durably stages `base` (see [`StagedBase`]). Named by its identity, so a
/// later adoption never overwrites the one an earlier floor still needs.
pub(crate) fn stage_base(dir: &Path, partition: Option<u64>, base: &StagedBase) -> io::Result<()> {
    let path = dir.join(format!("{}{}", staged_base_prefix(partition), base.id));
    let tmp = unique_tmp_path(&path);
    let mut out = io::BufWriter::new(File::create(&tmp)?);
    serde_json::to_writer(&mut out, base).map_err(io::Error::other)?;
    sync_file(&out.into_inner().map_err(|e| e.into_error())?)?;
    fs::rename(&tmp, &path)?;
    fsync_dir(dir)
}

/// Publishes a staged base whose floor is already durable: the diverged history
/// it replaces is fenced, its variable delta goes to the var store, its snapshot
/// becomes the recovery base, its read-model reconcile marker is confirmed, and
/// only then is the staged file dropped. This is the ONE implementation of those
/// steps, for a live adoption and for [`resume_staged_base`] alike, so none can
/// be missing from recovery. Every step is idempotent, so a crash at any point
/// is finished by the next boot.
pub(crate) fn publish_base(
    dir: &Path,
    partition: Option<u64>,
    base: StagedBase,
    varstore: Option<&crate::varstore::VarStore>,
) -> io::Result<()> {
    use crate::journal::{BaseStep, injected_base_crash};
    if let Some(floor) = base.backfill_floor {
        raise_backfill_floor(dir, partition, floor)?;
    }
    if base.lean {
        let vs = varstore.ok_or_else(|| {
            io::Error::other("a control-only adopted base needs the var store it was staged for")
        })?;
        let upserts: Vec<_> = base.upserts.iter().map(|(k, v)| (*k, v.as_ref())).collect();
        // Synced, because the staged file is the only other durable copy of these
        // variables and goes at the end: a power loss must not roll them back
        // from under the published snapshot.
        vs.checkpoint(
            partition.unwrap_or(0),
            base.covered,
            &upserts,
            &base.forgets,
        )
        .map_err(io::Error::other)?;
    }
    injected_base_crash(dir, BaseStep::Varstore)?;
    match partition {
        None => write_snapshot(dir, base.snapshot, base.covered)?,
        Some(p) => upsert_multi_snapshot_entry(dir, p, base.covered, base.snapshot, base.lean)?,
    }
    injected_base_crash(dir, BaseStep::Snapshot)?;
    confirm_staged_marker(dir, partition, base.marker.as_deref())
}

/// The last step of an adoption, once its snapshot is the recovery base: only
/// now may boot reconcile the read model against the recovered engine state
/// (#2589 review). Until then that state predates the marker, and reconciling
/// it would terminate the adoption's still-active elements. The staged file
/// goes only after the confirmation is durable, so a crash in between is
/// finished by [`resume_staged_base`].
fn confirm_staged_marker(
    dir: &Path,
    partition: Option<u64>,
    marker: Option<&str>,
) -> io::Result<()> {
    if let Some(marker) = marker {
        confirm_reseed_based(&dir.join(marker))?;
    }
    sweep_staged_bases(dir, partition);
    Ok(())
}

/// Removes `partition`'s staged bases. Best-effort: only the one the floor
/// names is ever read, and finishing it again changes nothing.
fn sweep_staged_bases(dir: &Path, partition: Option<u64>) {
    let prefix = staged_base_prefix(partition);
    let Ok(rd) = fs::read_dir(dir) else { return };
    for entry in rd.flatten() {
        let name = entry.file_name();
        let id = name.to_string_lossy();
        if id
            .strip_prefix(&prefix)
            .is_some_and(|id| id.parse::<u64>().is_ok())
        {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// Recovery's first step for `partition`: finishes an adoption that crashed
/// after its rebase floor (#4500): it publishes the base, or only confirms the
/// reconcile marker when the snapshot already holds it.
/// `loaded` is the published snapshot's `(covered, base_id)`. Returns whether a
/// base was published, i.e. whether the snapshot must be loaded again.
///
/// Leaves the floor unsatisfied, so [`enforce_rebase_floor`] still fails
/// closed, when there is no staged base under the floor's identity. One that is
/// there but does not match the floor's identity and boundary is an error, raised
/// before any state is touched.
fn resume_staged_base(
    dir: &Path,
    partition: Option<u64>,
    loaded: Option<(u64, Option<u64>)>,
    varstore: Option<&crate::varstore::VarStore>,
) -> io::Result<bool> {
    let floor = read_rebase_floor(dir, partition)?;
    let Some(floor @ RebaseFloor { id: Some(id), .. }) = floor else {
        // A staged base here never got its floor: the adoption never happened.
        sweep_staged_bases(dir, partition);
        return Ok(false);
    };
    let published = loaded.is_some_and(|(covered, id)| floor.satisfied_by(covered, id));
    let path = dir.join(format!("{}{id}", staged_base_prefix(partition)));
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if published {
                // Any other staged base never got its floor.
                sweep_staged_bases(dir, partition);
            }
            return Ok(false);
        }
        Err(e) => return Err(e),
    };
    let unreadable = |what: String| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("staged Raft snapshot base {}: {what}", path.display()),
        )
    };
    let check_floor = |found_id: u64, covered: u64| {
        if (found_id, covered) == (id, floor.covered) {
            return Ok(());
        }
        Err(unreadable(format!(
            "it is base {found_id} at {covered}, but the rebase floor names base {id} at {}",
            floor.covered
        )))
    };
    let reader = io::BufReader::new(file);
    if published {
        // The snapshot may be a later checkpoint, so nothing the base carries
        // is applied again.
        let staged: StagedConfirmation =
            serde_json::from_reader(reader).map_err(|e| unreadable(e.to_string()))?;
        check_floor(staged.id, staged.covered)?;
        confirm_staged_marker(dir, partition, staged.marker.as_deref())?;
        return Ok(false);
    }
    let base: StagedBase =
        serde_json::from_reader(reader).map_err(|e| unreadable(e.to_string()))?;
    check_floor(base.id, base.covered)?;
    if base.format_version != SNAPSHOT_FORMAT_VERSION {
        return Err(unreadable(format!(
            "written at snapshot format {}, but this build reads {SNAPSHOT_FORMAT_VERSION}; boot \
             the version that wrote it once",
            base.format_version
        )));
    }
    tracing::warn!(
        partition = partition.unwrap_or(0),
        covered = base.covered,
        "finishing a Raft snapshot adoption that was interrupted before its base was published"
    );
    publish_base(dir, partition, base, varstore)?;
    Ok(true)
}

/// Filename of the durable BACKFILL FLOOR (#1608 review) for the
/// single-partition layout, or for partition `p` of the multi-partition
/// layout: the absolute (global) journal event index below which this
/// partition's retained history is KNOWN-DIVERGED and must never feed the
/// loss-episode settlement backfill. Raised when a recovery-only receiver
/// adopts the leader's authoritative snapshot over a diverged journal: the
/// diverged events stay in the sealed segments / cold archive (checkpointing
/// only rotates, compaction archives rather than deletes), so without this
/// fence a LATER ordinary adoption or a restart would fold them in again.
fn backfill_floor_path(dir: &Path, partition: Option<u64>) -> PathBuf {
    match partition {
        None => dir.join("journal.backfill-floor"),
        Some(p) => dir.join(format!("journal.backfill-floor.p{p}")),
    }
}

/// The backfill floor (see [`backfill_floor_path`]): `0` when absent (no
/// diverged history). Fails CLOSED: an unreadable or malformed floor yields
/// `u64::MAX`, so the best-effort backfill folds nothing rather than risk
/// importing diverged history.
pub(crate) fn read_backfill_floor(dir: &Path, partition: Option<u64>) -> u64 {
    match fs::read_to_string(backfill_floor_path(dir, partition)) {
        Ok(s) => s.trim().parse::<u64>().unwrap_or(u64::MAX),
        Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
        Err(_) => u64::MAX,
    }
}

/// Durably raises the backfill floor (see [`backfill_floor_path`]) to at least
/// `global` — it never lowers, so an earlier divergence fence is kept.
pub fn raise_backfill_floor(dir: &Path, partition: Option<u64>, global: u64) -> io::Result<()> {
    let floor = read_backfill_floor(dir, partition).max(global);
    let path = backfill_floor_path(dir, partition);
    let tmp = unique_tmp_path(&path);
    {
        let mut f = File::create(&tmp)?;
        f.write_all(floor.to_string().as_bytes())?;
        sync_file(&f)?;
    }
    fs::rename(&tmp, &path)?;
    fsync_dir(dir)
}

/// The floors of the single-partition layout, each with its place in the
/// multi-partition one, where partition 0 has the same event counts.
fn floors_to_carry(dir: &Path) -> [(PathBuf, PathBuf); 2] {
    [rebase_floor_path, backfill_floor_path].map(|path| (path(dir, None), path(dir, Some(0))))
}

/// Whether `dir` has a floor of the single-partition layout.
pub(crate) fn has_single_floors(dir: &Path) -> io::Result<bool> {
    for (single, _) in floors_to_carry(dir) {
        if single.try_exists()? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Durably gives partition 0 the floors of the single-partition layout, byte for
/// byte: the identity stays, and a malformed floor still fails closed.
pub(crate) fn carry_single_floors(dir: &Path) -> io::Result<()> {
    for (single, multi) in floors_to_carry(dir) {
        let floor = match fs::read(&single) {
            Ok(floor) => floor,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let tmp = unique_tmp_path(&multi);
        let mut f = File::create(&tmp)?;
        f.write_all(&floor)?;
        sync_file(&f)?;
        fs::rename(&tmp, &multi)?;
    }
    fsync_dir(dir)
}

/// Removes the floors that [`carry_single_floors`] copied.
pub(crate) fn remove_single_floors(dir: &Path) -> io::Result<()> {
    for (single, _) in floors_to_carry(dir) {
        remove_if_present(&single)?;
    }
    fsync_dir(dir)
}

/// Reads the rebase floor, if any. An unreadable or malformed floor is an error
/// (fail closed): it means a base was adopted and we cannot tell how far.
fn read_rebase_floor(dir: &Path, partition: Option<u64>) -> io::Result<Option<RebaseFloor>> {
    let malformed = |what: &str| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("malformed journal rebase floor: {what}"),
        )
    };
    let s = match fs::read_to_string(rebase_floor_path(dir, partition)) {
        Ok(s) => s,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut parts = s.split_whitespace();
    let covered = parts
        .next()
        .ok_or_else(|| malformed("empty"))?
        .parse::<u64>()
        .map_err(|e| malformed(&e.to_string()))?;
    let id = parts
        .next()
        .map(|t| t.parse::<u64>().map_err(|e| malformed(&e.to_string())))
        .transpose()?;
    if parts.next().is_some() {
        return Err(malformed("trailing data"));
    }
    Ok(Some(RebaseFloor { covered, id }))
}

/// The position at which the journal of `partition` last adopted another voter's
/// state, 0 if it never did. The floor is that of the partition, or of a log that
/// has only this one.
fn adopted_at(dir: &Path, partition: u64) -> io::Result<u64> {
    let mut adopted = 0;
    for layout in [None, Some(partition)] {
        if let Some(floor) = read_rebase_floor(dir, layout)? {
            adopted = adopted.max(floor.covered);
        }
    }
    Ok(adopted)
}

/// The base identity to stamp into a snapshot of `partition` covering
/// `covered`: the floor's id when the snapshot sits exactly at the floor's
/// boundary (the adopted base itself, or a later checkpoint of the same state,
/// both of which hold the adopted state — the checkpoint permit serializes
/// every capture -> publish cycle with the adoption, so no pre-adoption capture
/// can publish after the floor). The floor file is the single source of truth.
fn floor_stamp(dir: &Path, partition: Option<u64>, covered: u64) -> io::Result<Option<u64>> {
    Ok(read_rebase_floor(dir, partition)?
        .filter(|f| f.covered == covered)
        .and_then(|f| f.id))
}

/// Enforces the rebase floor (#1405): when a Raft snapshot was adopted as the
/// recovery base, the only valid recovery is from a READABLE snapshot that
/// holds it (see [`RebaseFloor::satisfied_by`]). A missing,
/// unreadable/incompatible (which would route to replay-migration), older, or
/// same-boundary-but-pre-adoption snapshot cannot reconstruct the adopted state
/// from the journal's own history — replaying it would silently rewind (the
/// #1065 class) — so recovery fails closed and the node must be re-seeded from
/// its Raft peers / snapshot. `loaded` is the snapshot's `(covered, base_id)`.
fn enforce_rebase_floor(
    dir: &Path,
    partition: Option<u64>,
    loaded: Option<(u64, Option<u64>)>,
) -> io::Result<()> {
    let Some(floor) = read_rebase_floor(dir, partition)? else {
        return Ok(());
    };
    match loaded {
        Some((covered, base_id)) if floor.satisfied_by(covered, base_id) => Ok(()),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "journal{} was rebased onto an adopted Raft snapshot at {} but no readable \
                 journal snapshot holds that base (found {loaded:?}); the journal's own \
                 history lacks the adopted state, so refusing to recover (would rewind, \
                 #1065/#1405). Re-seed this replica from its Raft peers.",
                partition
                    .map(|p| format!(" partition {p}"))
                    .unwrap_or_default(),
                floor.covered,
            ),
        )),
    }
}

/// The always-parseable envelope header prefixed to every persisted snapshot.
///
/// Its shape MUST never change — a reader of any future format version has to be
/// able to parse this to learn the `format_version` before it decides whether it
/// can read the payload at all.
#[derive(serde::Serialize, serde::Deserialize)]
struct SnapshotHeader {
    /// The [`SNAPSHOT_FORMAT_VERSION`] the payload was serialized at. `0` denotes
    /// a legacy headerless file (synthesised on read; never written).
    format_version: u32,
    /// Monotonic epoch id of this data directory's durable lifetime, persisted in
    /// [`INCARNATION_NAME`] and regenerated when the data dir is reset/restored.
    /// Consumed cross-repo by nano-workforce#622 to reconcile after reset/restore
    /// (blackboard contract `snapshot-envelope-header-v1`).
    incarnation: u64,
    /// Coarse engine build identity (engine-core crate version) — diagnostic
    /// only. The authoritative serialized-shape drift fingerprint is #1069's
    /// concern and is a separate mechanism.
    engine_fingerprint: String,
}

/// A typed, FATAL failure to load a present snapshot file. Distinct from
/// `Ok(None)`, which means ONLY "no snapshot file exists". A present snapshot is
/// never silently ignored: an incompatible or corrupt file aborts recovery
/// (fail-closed) rather than rewinding to an earlier state.
///
/// Delivered to callers wrapped in an [`io::Error`] of kind
/// [`io::ErrorKind::InvalidData`]; recover it with
/// [`io::Error::get_ref`]/[`downcast_ref`](std::error::Error) so #1071's
/// replay-migrator can branch on [`SnapshotLoadError::FormatMismatch`].
#[derive(Debug)]
pub enum SnapshotLoadError {
    /// The snapshot's declared `format_version` is newer than this build can
    /// read. #1071 branches on this to migration; fail-closed is the fallback.
    /// (This is the `SnapshotFormatMismatch { found, supported }` of the epic.)
    FormatMismatch {
        /// The `format_version` found in the on-disk header.
        found: u32,
        /// The highest `format_version` this build supports
        /// ([`SNAPSHOT_FORMAT_VERSION`]).
        supported: u32,
    },
    /// The snapshot file is present but its header or payload could not be
    /// parsed. Fatal — never a silent `None`, never a rewinding fallback.
    Corrupt {
        /// Human-readable reason (which stage failed and why).
        reason: String,
    },
    /// A snapshot (or replayed journal) that has recorded the
    /// `event-gateway-runtime-v1` latch (#2004) still holds in-flight LEGACY
    /// event-based gateway races (#1676 catches armed by a completed
    /// gateway). The engine latches only once no legacy race is left, so this
    /// state was not written by a well-formed log. FATAL and NOT migrated by
    /// replay. Never a silent drop or rewind (#1065 / #1066). Legacy races
    /// BEFORE the latch load and settle under the legacy runtime.
    LegacyEventGatewayRace {
        /// The process instances carrying an armed legacy race (ascending).
        instance_keys: Vec<u64>,
    },
    /// A snapshot written before format version 5 holds drained active
    /// instances (stranded-completion candidates, #2165) but predates the
    /// root-scope completion evidence the net needs to judge them. MIGRATABLE:
    /// recovery replays the journal (#1071), which rebuilds the evidence.
    MissingRootCompletionEvidence {
        /// The snapshot's on-disk `format_version` (below 5).
        found: u32,
        /// The drained instances lacking evidence (ascending).
        instance_keys: Vec<u64>,
    },
}

/// The first format version that records root-scope completion evidence.
const ROOT_COMPLETION_EVIDENCE_FORMAT_VERSION: u32 = 5;

/// Routes a pre-v5 snapshot holding stranded-completion candidates to the
/// replay migrator ([`SnapshotLoadError::MissingRootCompletionEvidence`],
/// #2165). A v5+ snapshot, or a pre-v5 one with no candidate, passes.
fn refuse_missing_root_completion_evidence<'a>(
    version: u32,
    snaps: impl IntoIterator<Item = &'a EngineSnapshot>,
) -> Result<(), SnapshotLoadError> {
    if version >= ROOT_COMPLETION_EVIDENCE_FORMAT_VERSION {
        return Ok(());
    }
    let mut instance_keys: Vec<u64> = snaps
        .into_iter()
        .flat_map(|s| s.state.drained_instances_lacking_root_completion())
        .collect();
    instance_keys.sort_unstable();
    instance_keys.dedup();
    if instance_keys.is_empty() {
        Ok(())
    } else {
        Err(SnapshotLoadError::MissingRootCompletionEvidence {
            found: version,
            instance_keys,
        })
    }
}

/// Refuses engine state that has recorded the `event-gateway-runtime-v1`
/// latch yet still carries an armed LEGACY event-gateway race
/// ([`SnapshotLoadError::LegacyEventGatewayRace`], #2004 —
/// `State::refused_legacy_event_gateway_race_instances`); every other state
/// passes, including legacy races before the latch, which the legacy runtime
/// still owns. Applied at EVERY snapshot format version. The ONE refusal
/// shared by the local snapshot loaders, the Raft snapshot reader
/// ([`crate::snapstream::read_streaming_engine_snapshot_from`]) and the
/// post-replay check ([`refuse_legacy_races_after_replay`]).
pub(crate) fn refuse_legacy_event_gateway_races<'a>(
    snaps: impl IntoIterator<Item = &'a EngineSnapshot>,
) -> Result<(), SnapshotLoadError> {
    legacy_race_refusal(
        snaps
            .into_iter()
            .flat_map(|s| s.state.refused_legacy_event_gateway_race_instances()),
    )
}

/// The post-replay half of the legacy-race refusal (#2004): a race armed by
/// journal TAIL events replayed atop a race-free snapshot — or by a
/// journal-only recovery — is refused exactly like one carried by a snapshot.
fn refuse_legacy_races_after_replay<'a>(
    engines: impl IntoIterator<Item = &'a Engine>,
) -> io::Result<()> {
    legacy_race_refusal(
        engines
            .into_iter()
            .flat_map(|e| e.state().refused_legacy_event_gateway_race_instances()),
    )
    .map_err(io::Error::other)
}

fn legacy_race_refusal(keys: impl Iterator<Item = u64>) -> Result<(), SnapshotLoadError> {
    let mut instance_keys: Vec<u64> = keys.collect();
    instance_keys.sort_unstable();
    instance_keys.dedup();
    if instance_keys.is_empty() {
        Ok(())
    } else {
        Err(SnapshotLoadError::LegacyEventGatewayRace { instance_keys })
    }
}

/// `true` when `e` is a typed snapshot error that must fail closed instead of
/// routing to the #1071 replay-migrator.
fn is_unmigratable_snapshot_error(e: &io::Error) -> bool {
    matches!(
        e.get_ref()
            .and_then(|r| r.downcast_ref::<SnapshotLoadError>()),
        Some(SnapshotLoadError::LegacyEventGatewayRace { .. })
    )
}

/// `true` when `e` is a typed snapshot error recovery may work around by a
/// fallback checkpoint or a full replay. Any other error is a real read failure.
fn is_migratable_snapshot_error(e: &io::Error) -> bool {
    !is_unmigratable_snapshot_error(e)
        && e.get_ref()
            .is_some_and(|r| r.downcast_ref::<SnapshotLoadError>().is_some())
}

/// Separates a snapshot that was read and found unusable (a typed
/// [`SnapshotLoadError`], left for the caller to work around) from a failed read
/// or directory sync, which it returns at once (#4610). Recovery must not go on
/// after the latter: finishing a staged base would replace a checkpoint nobody
/// could judge, and hide the failure.
fn surface_read_failure<T>(loaded: io::Result<T>) -> io::Result<io::Result<T>> {
    match loaded {
        Err(e) if !is_unmigratable_snapshot_error(&e) && !is_migratable_snapshot_error(&e) => {
            Err(e)
        }
        other => Ok(other),
    }
}

impl std::fmt::Display for SnapshotLoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SnapshotLoadError::FormatMismatch { found, supported } => write!(
                f,
                "snapshot format version {found} is newer than this build supports \
                 (max {supported}); refusing to load (fail-closed)"
            ),
            SnapshotLoadError::Corrupt { reason } => {
                write!(f, "snapshot present but unreadable: {reason}")
            }
            SnapshotLoadError::LegacyEventGatewayRace { instance_keys } => write!(
                f,
                "snapshot holds in-flight legacy event-based gateway races in process \
                 instances {instance_keys:?}, which this build (snapshot format v{}) cannot \
                 represent; let them settle (or cancel them) on the previous release before \
                 upgrading (fail-closed, no migration)",
                SNAPSHOT_FORMAT_VERSION
            ),
            SnapshotLoadError::MissingRootCompletionEvidence {
                found,
                instance_keys,
            } => write!(
                f,
                "snapshot format version {found} predates root-completion evidence (v{}) \
                 and holds drained process instances {instance_keys:?}; rebuilding by \
                 journal replay",
                ROOT_COMPLETION_EVIDENCE_FORMAT_VERSION
            ),
        }
    }
}

impl std::error::Error for SnapshotLoadError {}

impl From<SnapshotLoadError> for io::Error {
    fn from(e: SnapshotLoadError) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, e)
    }
}

/// The coarse engine build identity stamped into [`SnapshotHeader::engine_fingerprint`].
fn engine_fingerprint() -> String {
    format!("nanobpmn-engine-core@{}", nanobpmn_engine_core::VERSION)
}

/// Serializes the always-parseable snapshot envelope header for `dir` as a
/// single-line JSON string (no trailing newline). Used by the streaming/sidecar
/// snapshot writer (#1337), which frames the header on its own line before the
/// control + chunk frames; the shape is fixed for all time so any reader can
/// learn the `format_version` before attempting the body.
///
/// `format_version` is the format the snapshot's state requires
/// ([`nanobpmn_engine_core::State::snapshot_format_version`], #2404 / #2660):
/// for a multi-partition snapshot the MAXIMUM over its engines. It is the
/// current [`SNAPSHOT_FORMAT_VERSION`] once a fan-out continuation was ever
/// recorded (a pre-#2578 binary then refuses the snapshot instead of
/// dropping `pending_fanouts`), an older one before, so an old member of a
/// mixed-version cluster can still install it mid-roll.
pub fn snapshot_envelope_header_line(dir: &Path, format_version: u32) -> io::Result<String> {
    let header = SnapshotHeader {
        format_version,
        incarnation: read_or_init_incarnation(dir)?,
        engine_fingerprint: engine_fingerprint(),
    };
    serde_json::to_string(&header).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// The format a snapshot holding every one of `states` must be written at
/// (#2660): the newest any of them requires, so one latched partition fences
/// the whole combined snapshot. An empty snapshot takes the oldest format.
pub fn multi_snapshot_format_version<'a>(
    states: impl IntoIterator<Item = &'a nanobpmn_engine_core::State>,
) -> u32 {
    states
        .into_iter()
        .map(nanobpmn_engine_core::State::snapshot_format_version)
        .max()
        .unwrap_or(nanobpmn_engine_core::snapshot_format_version(
            false, false, false, false, false, false, false, false, false, false, false, false,
            false,
        ))
}

/// Reads (or, on first use, generates and durably persists) this data
/// directory's incarnation id. Stable for the lifetime of the data dir; a
/// reset/restore that removes [`INCARNATION_NAME`] yields a fresh id, which is
/// how nano-workforce#622 detects a reset/restore.
fn read_or_init_incarnation(dir: &Path) -> io::Result<u64> {
    let path = dir.join(INCARNATION_NAME);
    // Only a genuinely *missing* file seeds a fresh incarnation — that is the
    // reset/restore signal (nano-workforce#622). A transient read failure
    // (e.g. a permission error) or corrupt/zero contents must NOT be treated as
    // a reset: silently regenerating would spuriously change the incarnation and
    // contradict the stated "stable unless reset/restore" contract, surfacing a
    // false reset to the cross-repo consumer. Fail closed (#1066) in those cases.
    match fs::read_to_string(&path) {
        Ok(s) => {
            let v = s.trim().parse::<u64>().map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("incarnation file {path:?} has non-numeric contents: {e}"),
                )
            })?;
            if v == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("incarnation file {path:?} contains reserved value 0"),
                ));
            }
            return Ok(v);
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // Fall through to seed a fresh incarnation — the reset/restore case.
        }
        Err(e) => return Err(e),
    }
    // Seed from wall-clock nanoseconds (monotonic enough to distinguish
    // successive incarnations of the same dir); persisted so it is stable.
    // Clamp to a non-zero value: `0` is reserved for the synthetic legacy
    // headerless envelope (`incarnation: 0` in `parse_envelope`) and the
    // cross-repo contract (nano-workforce#622) requires a non-zero id, so a
    // clock before UNIX_EPOCH (or a stale on-disk `0`) must not surface as `0`.
    let incarnation = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
        .max(1);
    let tmp = dir.join(format!("{INCARNATION_NAME}.tmp"));
    {
        let mut f = File::create(&tmp)?;
        f.write_all(incarnation.to_string().as_bytes())?;
        sync_file(&f)?;
    }
    fs::rename(&tmp, &path)?;
    fsync_dir(dir)?;
    Ok(incarnation)
}

/// Splits raw snapshot bytes into `(header, payload)`. A missing header line
/// (no `\n`, i.e. legacy headerless compact JSON) yields the synthetic
/// `format_version = 0` header and the whole file as payload. A present-but-
/// unparseable header line is a fatal [`SnapshotLoadError::Corrupt`].
fn parse_envelope(bytes: &[u8]) -> Result<(SnapshotHeader, &[u8]), SnapshotLoadError> {
    match bytes.iter().position(|&b| b == b'\n') {
        Some(nl) => {
            let header: SnapshotHeader =
                serde_json::from_slice(&bytes[..nl]).map_err(|e| SnapshotLoadError::Corrupt {
                    reason: format!("unparseable envelope header: {e}"),
                })?;
            Ok((header, &bytes[nl + 1..]))
        }
        None => Ok((
            SnapshotHeader {
                format_version: 0,
                incarnation: 0,
                engine_fingerprint: String::new(),
            },
            bytes,
        )),
    }
}

/// Validates the header's `format_version` against what this build supports.
/// A version this build cannot read is a typed [`SnapshotLoadError::FormatMismatch`].
fn check_format_version(header: &SnapshotHeader) -> Result<(), SnapshotLoadError> {
    if header.format_version > SNAPSHOT_FORMAT_VERSION {
        return Err(SnapshotLoadError::FormatMismatch {
            found: header.format_version,
            supported: SNAPSHOT_FORMAT_VERSION,
        });
    }
    Ok(())
}

/// Reads ONLY the `format_version` from a snapshot file's envelope header,
/// without deserializing the (possibly corrupt or incompatible) payload body.
/// `Ok(None)` when the file does not exist. Used by #1071's migrator and by the
/// envelope tests to prove the version is legible even from an unreadable payload.
pub fn peek_snapshot_format_version(path: &Path) -> io::Result<Option<u32>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    // We only need the envelope header — the first line (`\n`-terminated) — not
    // the (possibly multi-GB) payload body, so read just that line instead of
    // slurping the whole snapshot into memory. The read is capped so a legacy
    // headerless snapshot (compact JSON, no `\n`) can't force an unbounded read
    // either: an enveloped header is tiny, so no newline within the cap means
    // this is a legacy file, which `parse_envelope` maps to `format_version 0`.
    const HEADER_SCAN_CAP: u64 = 64 * 1024;
    let mut reader = BufReader::new(file.take(HEADER_SCAN_CAP));
    let mut line = Vec::new();
    reader.read_until(b'\n', &mut line)?;
    let (header, _) = parse_envelope(&line)?;
    Ok(Some(header.format_version))
}

pub(crate) fn is_seg_file(name: &str) -> Option<u64> {
    let rest = name.strip_prefix(SEG_PREFIX)?.strip_suffix(SEG_SUFFIX)?;
    rest.parse::<u64>().ok()
}

/// Whether `name` is a part of the segmented journal that has events.
pub fn is_journal(name: &str) -> bool {
    name == ACTIVE_NAME || is_seg_file(name).is_some()
}

pub(crate) fn is_snap_file(name: &str) -> Option<u64> {
    let rest = name.strip_prefix(SNAP_PREFIX)?.strip_suffix(SNAP_SUFFIX)?;
    rest.parse::<u64>().ok()
}

/// Lists sealed segment files in `dir`, ascending by start index, pairing each
/// with the absolute event count it contains (by reading it). The active
/// segment is excluded.
pub(crate) fn list_sealed(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut segs: Vec<(u64, PathBuf)> = Vec::new();
    if dir.exists() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(start) = is_seg_file(&name) {
                segs.push((start, entry.path()));
            }
        }
    }
    segs.sort_by_key(|(start, _)| *start);
    Ok(segs)
}

#[cfg(test)]
thread_local! {
    /// Journal lines this thread fully decoded ([`decode_journal_event`]).
    pub(crate) static FULL_DECODES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// THE journal-line decoder every segment / cold-archive reader goes through
/// (#1556): a line is a [`Record`](nanobpmn_engine_core::Record) — the
/// `{"event":…,"operation_reference":N}` envelope or a legacy bare `Event` —
/// decoded via [`decode_record_json`], so an unknown variant is still the typed
/// `UnknownVariant` rejection. Replay needs only the event; the reference is
/// read-side metadata ([`read_segment_records`]).
fn decode_journal_event(json: &str) -> Result<Event, EventDecodeError> {
    #[cfg(test)]
    FULL_DECODES.with(|n| n.set(n.get() + 1));
    decode_record_json(json).map(|record| record.event)
}

/// [`decode_journal_event`] for a reader that wants only the loss-lifecycle
/// events (the #1608 backfill): an empty slot for any other record, whose
/// payload is not parsed (#4569).
fn decode_loss_lifecycle(json: &str) -> Result<LossSlot, EventDecodeError> {
    if !may_be_loss_lifecycle_json(json) {
        return Ok(LossSlot(None));
    }
    decode_journal_event(json).map(LossSlot::from)
}

/// One journal position read for the backfill: its event if that is a
/// loss-lifecycle one. Boxed, so the positions of a segment's other records
/// cost a pointer each while it is read.
struct LossSlot(Option<Box<Event>>);

impl From<Event> for LossSlot {
    fn from(event: Event) -> Self {
        Self(event.is_loss_lifecycle().then(|| Box::new(event)))
    }
}

/// Reads every journal record (event + `operationReference`, #1556) from a
/// single segment/log file — the bare `<json>` or the shared writer's
/// `<partition>\t<json>` line form. Torn-tail contract: [`read_segment_with`].
pub fn read_segment_records(path: &Path) -> io::Result<Vec<nanobpmn_engine_core::Record>> {
    read_segment_with(path, TailPolicy::DropTorn, |line| {
        decode_record_json(line.split_once('\t').map_or(line, |(_, rest)| rest))
    })
    .map(|(records, _)| records)
}

/// Reads and deserializes every event from a single segment/log file (empty if
/// absent). Torn-tail and frame-atomicity contract: [`read_segment_with`].
pub fn read_segment_events(path: &Path) -> io::Result<Vec<Event>> {
    read_segment_with(path, TailPolicy::DropTorn, decode_journal_event).map(|(events, _)| events)
}

/// [`read_segment_events`] for a SEALED segment: no torn-tail tolerance — a
/// damaged final record fails closed ([`TailPolicy::Strict`]).
fn read_sealed_segment_events(path: &Path) -> io::Result<Vec<Event>> {
    read_segment_with(path, TailPolicy::Strict, decode_journal_event).map(|(events, _)| events)
}

/// The fewest partitions that can have written what is in `dir`: by the saved
/// per-partition counts (which name all of them), and by the partitions of the
/// events (one without events is not seen). 0 where there is nothing.
pub(crate) fn fewest_partitions(dir: &Path) -> io::Result<(usize, u64)> {
    let sealed = list_sealed(dir)?;
    let mut counts = read_pphead(&dir.join(PPHEAD_NAME))?.map_or(0, |c| c.len());
    let mut segments = vec![(dir.join(ACTIVE_NAME), TailPolicy::DropTorn)];
    for (start, path) in sealed {
        let saved = read_pp_meta(&dir.join(pp_meta_name(start)))?;
        counts = counts.max(saved.map_or(0, |c| c.len()));
        segments.push((path, TailPolicy::Strict));
    }
    let mut events = 0;
    for (path, tail) in segments {
        let (partitions, _) = read_segment_with(&path, tail, |line| {
            let tag = line.split_once('\t').and_then(|(tag, _)| tag.parse().ok());
            match tag {
                Some(tag) => Ok(tag),
                None => decode_journal_event(line).map(|e| e.owning_partition()),
            }
        })?;
        let highest = partitions.into_iter().max();
        events = events.max(highest.map_or(0, |p: u64| p.saturating_add(1)));
    }
    Ok((counts, events))
}

/// Reads a segment/log file written by the shared multi-partition writer, where
/// each line is `<partition>\t<event-json>` — the GLOBAL partition that produced
/// the write (see [`crate::journal::Journal::persist`]). Returns each event with
/// its write-partition tag.
///
/// Tolerates a bare `<event-json>` line (no tab): it falls back to the event's
/// key partition, so a directory written by the pre-tag multi-partition format
/// still recovers with the same demux behaviour it had then.
fn read_segment_events_tagged(path: &Path, num_partitions: usize) -> io::Result<Vec<(u64, Event)>> {
    read_segment_events_tagged_with(path, num_partitions, TailPolicy::DropTorn)
}

/// [`read_segment_events_tagged`] under an explicit [`TailPolicy`].
fn read_segment_events_tagged_with(
    path: &Path,
    num_partitions: usize,
    tail: TailPolicy,
) -> io::Result<Vec<(u64, Event)>> {
    read_segment_tagged_by(
        path,
        SegmentSpan::WHOLE,
        num_partitions,
        tail,
        decode_journal_event,
    )
    .map(|(events, _)| events)
}

/// THE tagged segment reader: `decode` turns the event JSON of a TAGGED line
/// into the caller's value. An untagged line is always decoded in full, since
/// its partition and the attribution check come from the event itself.
fn read_segment_tagged_by<T: From<Event>>(
    path: &Path,
    span: SegmentSpan,
    num_partitions: usize,
    tail: TailPolicy,
    decode: impl Fn(&str) -> Result<T, EventDecodeError>,
) -> io::Result<(Vec<(u64, T)>, SpanEnd)> {
    // The attribution check runs after the read so a fail-closed rejection is
    // never mistaken for (and dropped as) a torn tail by `read_segment_with`.
    let mut unattributed: Option<io::Error> = None;
    let read = read_segment_span(path, span, tail, |line| {
        let (tag, json) = match line.split_once('\t') {
            Some((t, rest)) => (t.parse::<u64>().ok(), rest),
            None => (None, line),
        };
        if let Some(tag) = tag {
            return Ok((tag, decode(json)?));
        }
        let event = decode_journal_event(json)?;
        if unattributed.is_none()
            && let Err(e) = check_cluster_variable_attribution(&event, false, num_partitions)
        {
            unattributed = Some(e);
        }
        let tag = (event.owning_partition() as usize).min(num_partitions.saturating_sub(1)) as u64;
        Ok((tag, event.into()))
    })?;
    match unattributed {
        Some(e) => Err(e),
        None => Ok(read),
    }
}

/// An UNTAGGED (legacy, `NANOBPMN_JOURNAL_SEGMENTED=0`) cluster-variable
/// lifecycle record found in a journal shared by more than one partition
/// (#1657, ADR 0066). The legacy format records no producing partition, and a
/// cluster variable is replicated per partition by a fan-out that may have
/// been interrupted — so neither routing is faithful: broadcasting installs a
/// value into partitions whose own copy never committed, and the key fallback
/// loses it everywhere but partition 0. Recovery therefore fails closed (the
/// #1473 / #1066 rule) instead of guessing. The server refuses cluster-variable
/// writes in that mode, so such a record only exists if written by a build
/// without that guard. Downcastable from the returned `io::Error`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnattributedClusterVariableError {
    /// Partitions sharing the journal (always `> 1`).
    pub num_partitions: usize,
}

impl std::fmt::Display for UnattributedClusterVariableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "refusing to recover: the journal holds an untagged (NANOBPMN_JOURNAL_SEGMENTED=0) \
             cluster-variable record shared by {} partitions; the legacy format records no \
             producing partition, so it cannot be replayed without guessing which partitions \
             committed it (#1657, ADR 0066 — fail closed per #1066/#1473). Operator action: \
             remove the record from the journal (or restore a backup) and re-create the \
             variable with segmented journals enabled, or run single-partition.",
            self.num_partitions
        )
    }
}

impl std::error::Error for UnattributedClusterVariableError {}

/// The single canonical cluster-variable attribution guard (#1657): `Err`
/// ([`UnattributedClusterVariableError`]) iff `event` is a cluster-variable
/// lifecycle record WITHOUT a producing-partition tag in a journal shared by
/// more than one partition. Single-partition journals are always attributable.
pub fn check_cluster_variable_attribution(
    event: &Event,
    tagged: bool,
    num_partitions: usize,
) -> io::Result<()> {
    if !tagged && num_partitions > 1 && event.is_cluster_variable_lifecycle() {
        return Err(io::Error::other(UnattributedClusterVariableError {
            num_partitions,
        }));
    }
    Ok(())
}

/// Loads the latest persisted snapshot in `dir`.
///
/// `Ok(None)` means ONLY "no snapshot file exists". A snapshot that is present
/// but at an incompatible format version, or present but corrupt/unreadable, is
/// a FATAL typed error ([`SnapshotLoadError`], surfaced as an [`io::Error`]) —
/// never a silent `None`, never a fallback that rewinds durable state.
///
/// The loaded value keeps `covered_events` as the SECOND tuple element to match
/// the callers in [`recover`].
#[cfg(test)]
fn load_latest_snapshot(dir: &Path) -> io::Result<Option<(EngineSnapshot, u64)>> {
    Ok(load_latest_snapshot_based(dir)?.map(|(snap, covered, _)| (snap, covered)))
}

/// [`load_latest_snapshot`] plus the snapshot's rebase-floor identity
/// ([`PersistedSnapshot::base_id`]).
fn load_latest_snapshot_based(
    dir: &Path,
) -> io::Result<Option<(EngineSnapshot, u64, Option<u64>)>> {
    let newest = list_checkpoints(dir)?
        .into_iter()
        .find(|c| !c.preserved)
        .map(|c| c.path);
    newest.map(|path| load_snapshot_file(&path)).transpose()
}

/// A single-partition checkpoint file.
pub(crate) struct CheckpointFile {
    covered: u64,
    /// Whether this is the copy of a replaced checkpoint
    /// ([`previous_checkpoint_path`](crate::snapstream::previous_checkpoint_path)).
    preserved: bool,
    pub(crate) path: PathBuf,
}

/// The single-partition checkpoint files in `dir`, newest first, each before
/// the copy of the one it replaced. A directory entry that cannot be read is an
/// error: skipping it could hide a checkpoint.
pub(crate) fn list_checkpoints(dir: &Path) -> io::Result<Vec<CheckpointFile>> {
    let rd = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut found = Vec::new();
    for entry in rd {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let current = crate::snapstream::strip_previous_suffix(&name);
        if let Some(covered) = is_snap_file(current.unwrap_or(&name)) {
            found.push(CheckpointFile {
                covered,
                preserved: current.is_some(),
                path: entry.path(),
            });
        }
    }
    found.sort_by_key(|c| (std::cmp::Reverse(c.covered), c.preserved));
    Ok(found)
}

/// Picks the checkpoint recovery starts from (#4610), out of `candidates`: the
/// current file first (it need not exist), then the fallbacks in order of
/// preference.
///
/// The directory is synced first: after a failed post-rename barrier the current
/// file's entry may not be durable, and recovery must not build on a file a
/// power loss can still take away.
///
/// A fallback is used only when the current file is missing or is a typed,
/// migratable [`SnapshotLoadError`], and only if `usable` accepts it: it must
/// hold the published rebase floor, and the journal must still have every event
/// after it. So the rebuilt state is complete, never a rewind (#1065). Any other
/// error on a fallback is returned, as it is for the current file. With no
/// usable fallback the current file's own result is returned, and the replay
/// migration or the fail-closed refusal decides as before.
///
/// A chosen fallback becomes the current file at once. Otherwise the next
/// promotion would preserve the damaged file over the only good one.
fn resolve_checkpoint<T>(
    dir: &Path,
    candidates: &[PathBuf],
    load: impl Fn(&Path) -> io::Result<Option<T>>,
    usable: impl Fn(&T) -> io::Result<bool>,
) -> io::Result<Option<T>> {
    let Some((current, fallbacks)) = candidates.split_first() else {
        return Ok(None);
    };
    if candidates.iter().any(|c| c.exists()) {
        crate::durable_fs::sync_dir(dir)?;
    }
    let outcome = load(current);
    let reason = match &outcome {
        Ok(Some(_)) => return outcome,
        Ok(None) => "it is missing".to_string(),
        Err(e) if is_migratable_snapshot_error(e) => e.to_string(),
        Err(_) => return outcome,
    };
    for (i, path) in fallbacks.iter().enumerate() {
        let loaded = match load(path) {
            Ok(Some(loaded)) => loaded,
            Ok(None) => continue,
            Err(e) if is_migratable_snapshot_error(&e) => {
                tracing::warn!("fallback checkpoint {} is unusable: {e}", path.display());
                continue;
            }
            // As for the current file: nobody could judge this one.
            Err(e) => return Err(e),
        };
        if !usable(&loaded)? {
            tracing::warn!(
                "fallback checkpoint {} does not hold the recovery floor, or the journal no \
                 longer has every event after it; not using it",
                path.display()
            );
            continue;
        }
        tracing::warn!(
            "checkpoint {} is unusable ({reason}); recovering from {} and the journal after it",
            current.display(),
            path.display()
        );
        let target = crate::snapstream::current_checkpoint_path(path);
        if target != *path {
            fs::rename(path, &target)?;
        }
        for newer in std::iter::once(current).chain(fallbacks.iter().take(i)) {
            if *newer != target {
                remove_if_present(newer)?;
            }
        }
        crate::durable_fs::sync_dir(dir)?;
        return Ok(Some(loaded));
    }
    outcome
}

/// [`load_latest_snapshot_based`] for recovery: falls back to a preserved or
/// older checkpoint ([`resolve_checkpoint`]) when the newest is unusable.
/// `retained` is the journal's surviving event range.
fn recover_latest_snapshot(
    dir: &Path,
    retained: std::ops::RangeInclusive<u64>,
) -> io::Result<Option<(EngineSnapshot, u64, Option<u64>)>> {
    let files = list_checkpoints(dir)?;
    let mut candidates: Vec<PathBuf> = files.iter().map(|c| c.path.clone()).collect();
    if let Some(newest) = files.first().filter(|c| c.preserved) {
        // Only the preserved copy is left: its current file is the missing one.
        candidates.insert(0, crate::snapstream::current_checkpoint_path(&newest.path));
    }
    resolve_checkpoint(
        dir,
        &candidates,
        |path| {
            if peek_snapshot_format_version(path)?.is_none() {
                return Ok(None);
            }
            load_snapshot_file(path).map(Some)
        },
        |(_, covered, base_id)| {
            Ok(retained.contains(covered)
                && read_rebase_floor(dir, None)?
                    .is_none_or(|floor| floor.satisfied_by(*covered, *base_id)))
        },
    )
}

/// Types the error of a snapshot stream that is present but did not decode:
/// `Corrupt`, unless it is typed already. A failed read stays what it is
/// (#4610): the file may be intact, so recovery must not replace it.
fn unreadable_stream(what: &str, e: io::Error) -> io::Error {
    let typed = e
        .get_ref()
        .is_some_and(|r| r.downcast_ref::<SnapshotLoadError>().is_some());
    // The decoders report every content error as `InvalidData`.
    if typed || e.raw_os_error().is_some() || e.kind() != io::ErrorKind::InvalidData {
        return e;
    }
    SnapshotLoadError::Corrupt {
        reason: format!("{what} read failed: {e}"),
    }
    .into()
}

/// Reads one single-partition snapshot file.
fn load_snapshot_file(path: &Path) -> io::Result<(EngineSnapshot, u64, Option<u64>)> {
    // A file we selected by name is PRESENT: from here on, every failure is fatal.
    //
    // Version dispatch (#1463): the envelope header's `format_version` selects
    // the payload framing. v3 is the chunked sidecar stream, read back
    // chunk-by-chunk (never slurping the whole serialized body into one buffer
    // or one in-memory value graph at the read layer). v0/v1/v2 are the
    // monolithic `PersistedSnapshot` JSON, decoded as before — their payload
    // shape is unchanged, so they still load under this build (no migration
    // needed); only a NEWER-than-supported version is a `FormatMismatch`.
    let version =
        peek_snapshot_format_version(path)?.ok_or_else(|| SnapshotLoadError::Corrupt {
            reason: "snapshot file vanished between listing and read".to_string(),
        })?;
    if version > SNAPSHOT_FORMAT_VERSION {
        return Err(SnapshotLoadError::FormatMismatch {
            found: version,
            supported: SNAPSHOT_FORMAT_VERSION,
        }
        .into());
    }
    if version >= STREAMING_SNAPSHOT_FORMAT_VERSION {
        // Read the v3 chunked stream back in ONE pass: the control frame hands
        // us the covered-event count and the control skeleton, then each
        // instance chunk is restored into it as it streams by — the whole
        // serialized body is never held as one buffer.
        let acc: std::cell::RefCell<Option<(EngineSnapshot, u64)>> = std::cell::RefCell::new(None);
        let base_id = crate::snapstream::read_streaming_snapshot_based(
            path,
            |control, covered| *acc.borrow_mut() = Some((control, covered)),
            |snap| {
                let mut guard = acc.borrow_mut();
                if let Some((acc, _)) = guard.as_mut() {
                    nanobpmn_engine_core::restore_instance_snapshot(&mut acc.state, snap);
                }
            },
        )
        .map_err(|e| unreadable_stream("streaming snapshot", e))?;
        let (engine, covered) = acc.into_inner().ok_or_else(|| SnapshotLoadError::Corrupt {
            reason: "streaming snapshot had no control frame".to_string(),
        })?;
        refuse_legacy_event_gateway_races([&engine])?;
        refuse_missing_root_completion_evidence(version, [&engine])?;
        return Ok((engine, covered, base_id));
    }
    // Legacy monolithic framing (v0 headerless, v1, v2).
    let bytes = fs::read(path)?;
    let (header, payload) = parse_envelope(&bytes)?;
    check_format_version(&header)?;
    let snap: PersistedSnapshot =
        serde_json::from_slice(payload).map_err(|e| SnapshotLoadError::Corrupt {
            reason: format!("snapshot payload deserialize failed: {e}"),
        })?;
    refuse_legacy_event_gateway_races([&snap.engine])?;
    refuse_missing_root_completion_evidence(header.format_version, [&snap.engine])?;
    Ok((snap.engine, snap.covered_events, snap.base_id))
}

/// Rewrites the `covered_events` in a v3 streaming single-partition snapshot's
/// control frame (line 2), preserving the envelope header and every chunk frame
/// byte-for-byte. Test-only helper for the stale-floor guards, which need a
/// loadable-but-stale snapshot (a covered count below the compaction floor)
/// rather than a decode failure.
#[cfg(test)]
fn rewrite_streaming_covered_events(path: &Path, new_covered: u64) {
    let text = fs::read_to_string(path).expect("read snapshot");
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    assert!(
        lines.len() >= 2,
        "a v3 snapshot has a header + control frame"
    );
    let mut control: serde_json::Value =
        serde_json::from_str(&lines[1]).expect("control frame parses");
    control["covered_events"] = serde_json::json!(new_covered);
    lines[1] = serde_json::to_string(&control).expect("re-serialize control frame");
    fs::write(path, lines.join("\n") + "\n").expect("rewrite snapshot");
}

/// Rewrites one partition's `covered_events` in a v3 streaming MULTI-partition
/// snapshot's control frame, preserving the envelope header and every other
/// frame byte-for-byte. Test-only helper for the per-partition stale-floor
/// guards (a loadable-but-stale entry, not a decode failure).
#[cfg(test)]
fn rewrite_multi_streaming_covered(path: &Path, partition: u64, new_covered: u64) {
    let text = fs::read_to_string(path).expect("read multi snapshot");
    let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
    let mut rewrote = false;
    for line in lines.iter_mut().skip(1) {
        let Ok(mut frame) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if frame.get("control").is_some()
            && frame.get("partition").and_then(|p| p.as_u64()) == Some(partition)
        {
            frame["covered_events"] = serde_json::json!(new_covered);
            *line = serde_json::to_string(&frame).expect("re-serialize control frame");
            rewrote = true;
        }
    }
    assert!(rewrote, "partition {partition} control frame present");
    fs::write(path, lines.join("\n") + "\n").expect("rewrite multi snapshot");
}

/// Reports a hole in the surviving journal (#4610): the events `[from, to)` are
/// in no hot segment, although older ones are. Compaction removes a contiguous
/// prefix, but a power loss can undo only some of its removals. Recovery
/// numbers events by position, so it reads on from `to` only: a checkpoint
/// below `to` is then refused, and only the cold archive can fill the hole.
fn warn_journal_gap(from: u64, to: u64) {
    tracing::warn!(
        "the journal has no segment for events [{from}, {to}); recovering from {to}, not from \
         the older segments"
    );
}

/// The per-partition event counts before global event `at`, from their `saved`
/// form (#4610). They are written separately from the segments and the head, so
/// they can be missing or stale. Every event belongs to one partition, so they
/// must add up to `at`; recovering from others would misplace, and skip, later
/// events. Before the first event they are zero and need not be saved.
fn partition_counts_at(
    saved: Option<Vec<u64>>,
    num_partitions: usize,
    at: u64,
) -> io::Result<Vec<u64>> {
    let sum = |v: &[u64]| v.iter().try_fold(0u64, |sum, n| sum.checked_add(*n));
    match saved {
        None if at == 0 => Ok(vec![0; num_partitions]),
        Some(v) if at == 0 && sum(&v) == Some(0) => Ok(vec![0; num_partitions]),
        Some(v) if v.len() == num_partitions && sum(&v) == Some(at) => Ok(v),
        saved => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "the shared journal continues at event {at}, but its saved per-partition \
                 counts there are missing or wrong ({saved:?} for {num_partitions} \
                 partitions); refusing to recover"
            ),
        )),
    }
}

/// The outcome of recovering a segmented journal directory.
pub struct SegRecovery {
    /// `false` when prior durable state was recovered.
    pub fresh: bool,
    /// The shared seal/boundary state to hand to the writer.
    pub shared: Arc<SegShared>,
    /// All surviving events, ascending, spanning `[first_index, total_events)`.
    pub events: Vec<Event>,
    /// Absolute index of the first surviving event (events compacted before this
    /// are only present in the snapshot / read model).
    pub first_index: u64,
    /// Absolute count of all events ever durably appended.
    pub total_events: u64,
}

/// Recovers (or initialises) the segmented journal in `dir`: loads the latest
/// snapshot, reads the surviving sealed tail + active segment, rebuilds the
/// engine (snapshot + tail, or full replay when there is no snapshot), and
/// returns the restored engine plus the shared state the writer continues from.
pub fn recover(dir: &Path) -> io::Result<(Engine, SegRecovery)> {
    let (engine, recovery) = recover_unchecked(dir)?;
    refuse_legacy_races_after_replay([&engine])?;
    Ok((engine, recovery))
}

/// Whether the build that wrote the snapshot at `covered` folded loss-episode
/// settlements (#1608), so the snapshot needs no backfill. Every such build
/// writes at least [`PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION`]. A
/// snapshot with a Raft position may hold an older peer's state under a newer
/// version, so it never counts.
fn snapshot_folds_settlements(dir: &Path, covered: u64, engine: &Engine) -> io::Result<bool> {
    let path = dir.join(format!("{SNAP_PREFIX}{covered:020}{SNAP_SUFFIX}"));
    Ok(engine.raft_applied().is_none()
        && peek_snapshot_format_version(&path)?
            .is_some_and(|v| v >= PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION))
}

/// [`recover`] without the post-replay legacy-race refusal.
fn recover_unchecked(dir: &Path) -> io::Result<(Engine, SegRecovery)> {
    fs::create_dir_all(dir)?;
    let active_path = dir.join(ACTIVE_NAME);

    let sealed_files = list_sealed(dir)?;

    // Read every surviving segment in order, tracking absolute indices from each
    // segment's start (encoded in its filename). Only the contiguous run up to
    // the active segment counts ([`warn_journal_gap`]); older segments stay
    // registered, so compaction removes them.
    let mut first_index = sealed_files.first().map(|(s, _)| *s);

    let mut sealed: Vec<SealedSeg> = Vec::with_capacity(sealed_files.len());
    let mut events: Vec<Event> = Vec::new();
    let mut cursor = first_index.unwrap_or(0);
    for (start, path) in &sealed_files {
        let seg_events = read_sealed_segment_events(path)?;
        let end = start + seg_events.len() as u64;
        if *start != cursor {
            warn_journal_gap(cursor, *start);
            events.clear();
            first_index = Some(*start);
        }
        sealed.push(SealedSeg {
            start: *start,
            end,
            path: path.clone(),
            per_partition_end: Vec::new(),
        });
        events.extend(seg_events);
        cursor = end;
    }

    // The active segment begins where the last sealed segment ended; if there
    // are no sealed segments, fall back to the persisted head (covers the case
    // where every sealed segment was compacted away), else 0.
    let head = read_head(&dir.join(HEAD_NAME))?.unwrap_or(0);
    let active_start = if sealed.is_empty() {
        head
    } else if head > cursor {
        // The segments just before the active one are gone.
        warn_journal_gap(cursor, head);
        events.clear();
        first_index = None;
        head
    } else {
        cursor
    };
    let active_events = read_segment_events(&active_path)?;
    let total_events = active_start + active_events.len() as u64;
    let first_index = first_index.unwrap_or(active_start);
    events.extend(active_events);

    // Load the snapshot ONCE, then rebuild the engine. A present snapshot that is
    // at an incompatible format version — or whose payload no longer deserializes
    // under this build — is a typed `SnapshotLoadError`. Rather than fail-closed
    // outright (or, far worse, silently rewind), attempt the #1071 replay-migrator:
    // rebuild from a from-scratch replay of the FULL history (cold archive +
    // surviving tail) and rewrite a fresh NEW-format snapshot. Fail-closed only
    // when the history cannot fully reconstruct the engine (a pruned gap, or an
    // unreadable event frame — both snapshot AND journal gone).
    sweep_unique_tmp(dir);
    let mut loaded =
        surface_read_failure(recover_latest_snapshot(dir, first_index..=total_events))?;
    let found = loaded
        .as_ref()
        .ok()
        .and_then(|o| o.as_ref().map(|(_, c, id)| (*c, *id)));
    if resume_staged_base(dir, None, found, None)? {
        loaded = surface_read_failure(load_latest_snapshot_based(dir))?;
    }
    // #2003, #4610: an unmigratable typed load error (a legacy event-gateway
    // race) carries operator guidance; surface it BEFORE the rebase floor, whose
    // generic "re-seed" error would otherwise mask it.
    let loaded = match loaded {
        Err(e) if !is_migratable_snapshot_error(&e) => return Err(e),
        other => other,
    };
    enforce_rebase_floor(
        dir,
        None,
        loaded
            .as_ref()
            .ok()
            .and_then(|o| o.as_ref().map(|(_, c, id)| (*c, *id))),
    )?;
    let loaded = loaded.map(|o| o.map(|(snap, covered, _)| (snap, covered)));
    let (engine, fresh) = match loaded {
        // A readable snapshot whose `covered` is BELOW the compaction floor is
        // stale (e.g. the newest snapshot was lost/removed post-compaction and an
        // older one resurfaced). Trusting it would `saturating_sub`-clamp `skip`
        // to 0 and replay only the surviving tail atop an incomplete base, silently
        // dropping the compacted `[covered, first_index)` window and rewinding the
        // key generator (#1065). This is a distinct signal from an unreadable /
        // incompatible snapshot (which migrates by replay): a stale-but-valid
        // snapshot means the durable set is inconsistent, so fail closed loud.
        Ok(Some((_snap, covered))) if first_index > 0 && covered < first_index => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "snapshot covers only up to {covered} but the journal is compacted (first \
                     surviving event index {first_index}); refusing to recover across the \
                     compacted gap [{covered}, {first_index}), which would rewind the engine key \
                     generator and drop compacted state. See issue #1065."
                ),
            ));
        }
        Ok(Some((snap, covered))) => {
            let mut engine = Engine::from_snapshot(snap);
            // Replay only events after the snapshot boundary.
            let skip = covered.saturating_sub(first_index) as usize;
            // #1608 review: backfill loss-episode settlement from the retained
            // history the snapshot covers (cold archive + hot prefix) BEFORE the
            // tail, so a pre-#1608 snapshot does not re-raise `VariablesLost`
            // for an episode resolved before the upgrade. Best-effort: a pruned
            // prefix leaves the documented one-extra-incident residual window.
            // Never fold history below the backfill floor: it is a diverged
            // journal's pre-recovery prefix the leader never committed.
            let floor = read_backfill_floor(dir, None);
            // The cold archive takes about 20 s per GB to decode, so skip it
            // when the snapshot's writer already folded settlements (#4537).
            let cold = if snapshot_folds_settlements(dir, covered, &engine)? {
                Vec::new()
            } else {
                read_cold_retained(dir, None, floor)
            };
            let hot = &events[..skip.min(events.len())];
            engine.backfill_settled_orphan_episodes(
                cold.iter()
                    .chain(hot.iter().skip(below(floor, first_index).min(hot.len()))),
            );
            if skip < events.len() {
                // ADR 0066 #1664: the replayed tail must re-derive the chain
                // digests it recorded, continuing from the snapshot base's.
                let seed = engine
                    .raft_applied()
                    .map(|(_, state)| crate::digest::try_chain_of_raft_state(state))
                    .transpose()
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
                    .flatten();
                verify_replayed_chain(seed, &events[skip..], crate::digest::Coverage::Window)?;
                engine.apply_replayed_events(events[skip..].iter().cloned());
            }
            (engine, false)
        }
        // No snapshot present. If the hot journal still starts at index 0 the
        // surviving events ARE the whole history — replay them cheaply. But if
        // compaction advanced `first_index` above 0, the tail alone is missing
        // `[0, first_index)`: replaying only it would silently rewind (#1065).
        // Route through the same cold-archive reconstruction / fail-closed gate
        // as an unreadable snapshot.
        Ok(None) if first_index == 0 => {
            let fresh = total_events == 0;
            // `first_index == 0`: the surviving events ARE the whole history.
            verify_replayed_chain(None, &events, crate::digest::Coverage::Complete)?;
            (Engine::replay_partition(0, events.iter().cloned()), fresh)
        }
        Ok(None) => {
            let mut progress = MigrationProgress::start(
                "cold-archive reconstruction",
                &format!(
                    "no snapshot but the journal starts at {first_index}; replaying the cold \
                     archive + surviving tail"
                ),
                None,
                total_events,
            );
            match migrate_by_replay(dir, 0, first_index, total_events, &events, &mut progress)? {
                Some(engine) => {
                    let outcome =
                        if let Err(we) = write_snapshot(dir, engine.snapshot(), total_events) {
                            tracing::warn!("post-reconstruction snapshot write failed: {we}");
                            SnapshotOutcome::WriteFailed
                        } else {
                            prune_cold_archive(dir, total_events);
                            SnapshotOutcome::Written
                        };
                    progress.finish(outcome);
                    (engine, false)
                }
                // The cold archive cannot rebuild `[0, first_index)`: fail closed
                // (#1066) rather than replaying only the tail and rewinding (#1065).
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "no snapshot and the cold archive cannot reconstruct \
                         [0, {first_index}); refusing to replay only the surviving tail \
                         (would rewind)"
                        ),
                    ));
                }
            }
        }
        Err(e) => {
            // A non-typed io error (a real read failure) just propagates, as
            // does an unmigratable typed one (#2003 legacy event-gateway race:
            // replay must not paper over it).
            if !is_migratable_snapshot_error(&e) {
                return Err(e);
            }
            let mut progress = MigrationProgress::start(
                "snapshot-format migration",
                &format!("snapshot unreadable ({e})"),
                None,
                total_events,
            );
            match migrate_by_replay(dir, 0, first_index, total_events, &events, &mut progress)? {
                Some(engine) => {
                    // Persist the migrated engine as a fresh new-format snapshot
                    // covering the whole replayed history (this also deletes the
                    // superseded incompatible snapshot), then prune the cold
                    // archive up to it. Best-effort: a write failure just means the
                    // next boot migrates again.
                    let outcome =
                        if let Err(we) = write_snapshot(dir, engine.snapshot(), total_events) {
                            tracing::warn!("post-migration snapshot write failed: {we}");
                            SnapshotOutcome::WriteFailed
                        } else {
                            prune_cold_archive(dir, total_events);
                            SnapshotOutcome::Written
                        };
                    progress.finish(outcome);
                    (engine, false)
                }
                // Replay cannot reconstruct without rewinding: fail-closed (#1066).
                None => return Err(e),
            }
        }
    };

    let shared = Arc::new(SegShared {
        dir: dir.to_path_buf(),
        active_path,
        total_events: AtomicU64::new(total_events),
        active_start: AtomicU64::new(active_start),
        sealed: Mutex::new(sealed),
        segment_bytes: segment_bytes_from_env(),
        per_partition_total: Vec::new(),
        per_partition_active_start: Vec::new(),
        compress: journal_compress_from_env(),
        checkpoint_gate: Arc::default(),
        chunk_cursor: Mutex::default(),
        write_gate: WriteGate::default(),
    });

    Ok((
        engine,
        SegRecovery {
            fresh,
            shared,
            events,
            first_index,
            total_events,
        },
    ))
}

/// Persists `snap` (covering `covered_events`) atomically to `dir`, then removes
/// any older snapshot files. Called by the maintenance task after rotating.
///
/// **Format (#1463):** writes the v3 chunked sidecar framing (envelope header +
/// control frame + bounded instance-chunk frames + terminal end frame), never
/// the monolithic v2 `PersistedSnapshot` — so even this value-taking
/// convenience path (used by tests and the replay-migrator, whose engine is
/// already fully resident) seals a snapshot the *reader* can stream back
/// chunk-by-chunk. The production maintenance loop uses
/// [`write_snapshot_streaming`], which additionally never materializes the
/// whole cold set in the first place.
pub fn write_snapshot(dir: &Path, snap: EngineSnapshot, covered_events: u64) -> io::Result<()> {
    write_snapshot_admitted(dir, snap, covered_events, &mut || Ok(()))
}

/// [`write_snapshot`], published only if `admit`
/// ([`Admit`](crate::snapstream::Admit)) agrees.
pub fn write_snapshot_admitted(
    dir: &Path,
    snap: EngineSnapshot,
    covered_events: u64,
    admit: crate::snapstream::Admit<'_>,
) -> io::Result<()> {
    let capture = crate::snapstream::StreamingCapture::deferred(snap);
    write_snapshot_parts(
        dir,
        capture,
        &[],
        crate::snapstream::SpillStores::default(),
        covered_events,
        admit,
    )
}

/// The production local-path snapshot write (#1463): streams `capture` (the
/// control skeleton + resident payloads captured on the engine thread by
/// [`Journal::streaming_snapshot_and_rotate`](crate::journal::Journal::streaming_snapshot_and_rotate))
/// plus the cold set to `dir`'s `snapshot.<covered>.bin`, reading each cold row
/// lazily from `stores` so the whole cold/spilled set is never held in RAM.
/// Atomically promoted (tmp + fsync + rename) and fail-closed — an unreadable
/// cold/spilled row aborts the write and removes the partial file, exactly like
/// the folding capture returning `None`. So does `admit`
/// ([`Admit`](crate::snapstream::Admit)). Then removes any older snapshot files.
pub fn write_snapshot_streaming(
    dir: &Path,
    capture: crate::snapstream::StreamingCapture,
    cold_keys: &[nanobpmn_engine_core::Key],
    stores: crate::snapstream::SpillStores,
    covered_events: u64,
    admit: crate::snapstream::Admit<'_>,
) -> io::Result<()> {
    write_snapshot_parts(dir, capture, cold_keys, stores, covered_events, admit)
}

/// Shared streaming write + supersede for [`write_snapshot`] and
/// [`write_snapshot_streaming`].
fn write_snapshot_parts(
    dir: &Path,
    capture: crate::snapstream::StreamingCapture,
    cold_keys: &[nanobpmn_engine_core::Key],
    stores: crate::snapstream::SpillStores,
    covered_events: u64,
    admit: crate::snapstream::Admit<'_>,
) -> io::Result<()> {
    confirm_pending_checkpoint(dir)?;
    let final_path = dir.join(format!("{SNAP_PREFIX}{covered_events:020}{SNAP_SUFFIX}"));
    let header_line =
        snapshot_envelope_header_line(dir, capture.state().snapshot_format_version())?;
    let base_id = floor_stamp(dir, None, covered_events)?;
    crate::snapstream::write_streaming_snapshot_from_stores(
        &final_path,
        &header_line,
        covered_events,
        base_id,
        capture,
        cold_keys,
        stores,
        false,
        admit,
    )?;

    // The new checkpoint is durable. What stays behind must go before the next
    // one is written ([`confirm_pending_checkpoint`]).
    if let Err(e) = drop_superseded_checkpoints(dir, covered_events) {
        tracing::warn!("removing superseded checkpoints failed: {e}");
    }
    Ok(())
}

/// Bounds the checkpoints a failing directory sync can leave behind (#4610).
/// Each checkpoint has its own name, and one whose post-rename barrier failed
/// stays beside the last durable one: an older file, or the preserved copy of
/// the one it replaced. More than one file therefore means the newest is
/// unconfirmed: its entry must become durable, which makes the others obsolete,
/// before another full snapshot is written. While the barrier or a removal keeps
/// failing this refuses, so at most two checkpoints ever exist.
fn confirm_pending_checkpoint(dir: &Path) -> io::Result<()> {
    let files = list_checkpoints(dir)?;
    if files.len() > 1
        && let Some(newest) = files.iter().find(|c| !c.preserved)
    {
        crate::durable_fs::sync_dir(dir)?;
        drop_superseded_checkpoints(dir, newest.covered)?;
    }
    Ok(())
}

/// Removes every checkpoint older than the durable one at `covered`, and every
/// preserved copy up to it.
fn drop_superseded_checkpoints(dir: &Path, covered: u64) -> io::Result<()> {
    for file in list_checkpoints(dir)?
        .iter()
        .filter(|f| f.covered < covered || (f.preserved && f.covered == covered))
    {
        remove_if_present(&file.path)?;
    }
    Ok(())
}

/// Deletes every sealed segment fully covered by `watermark` — the lesser of the
/// latest snapshot's covered count and the read model's exported position — so a
/// segment is removed only once *both* the engine snapshot and the read model no
/// longer need it. The active segment is never touched. Returns the number of
/// segments removed.
pub fn compact(shared: &SegShared, watermark: u64) -> usize {
    compact_prefix_with(
        shared,
        |seg| seg.end <= watermark,
        |seg| archive_cold_segment(&shared.dir, &seg.path, seg.start, seg.end),
    )
}

/// Makes the event counts at the end of `seg` durable where recovery looks for
/// them once `seg` is gone (#4610): with the next sealed segment, or in the head
/// files when the active segment comes next. A seal writes them best-effort and
/// in several steps, so a crash or a failed write can leave them stale. That is
/// harmless only while `seg` is there to count from, so on an error the caller
/// keeps it.
///
/// They are written again even when they read back right: whoever wrote them may
/// not have synced them. The directory sync also makes the removals so far
/// durable, so a power loss brings back only the last segment removed.
fn save_boundary_after(shared: &SegShared, seg: &SealedSeg) -> io::Result<()> {
    let counts = &seg.per_partition_end;
    let successor_sealed = || shared.sealed_name(seg.end).try_exists();
    // Otherwise a hole follows, and recovery took the counts after it from the
    // saved ones already.
    if !successor_sealed()? && shared.active_start.load(Ordering::Acquire) == seg.end {
        write_head(&shared.head_path(), seg.end)?;
        if !counts.is_empty() {
            write_pphead(&shared.pphead_path(), counts)?;
        }
    }
    // Asked again: the writer may have sealed the active segment meanwhile.
    if !counts.is_empty() && successor_sealed()? {
        write_pp_meta(&shared.pp_meta_path(seg.end), counts)?;
    }
    fsync_dir(&shared.dir)
}

/// The one compaction loop behind [`compact`] and [`compact_multi`] (#3270).
///
/// Removes the longest ascending prefix of sealed segments for which `covered`
/// holds, archiving each one with `archive` BEFORE deleting it (if archiving
/// fails the segment and everything after it are kept). The per-partition
/// sidecars go last, once the removals are durable: a segment that a power loss
/// brings back must still have its own.
///
/// The [`SegShared::sealed`] registry lock is held only to READ the candidate
/// prefix and to DROP the removed entries — never across the archive, which
/// decodes and deflates whole multi-GB segments and can take minutes under a
/// large backlog. Holding it there stalled every other registry user (the
/// writer's seal, durable history reads) for the whole archive. This is safe
/// without the lock because compaction is the only remover (it runs under the
/// checkpoint gate, one cycle at a time) and the writer only APPENDS newer
/// segments to the tail, so the snapshotted prefix is still the registry's
/// prefix when the lock is re-taken.
fn compact_prefix_with(
    shared: &SegShared,
    covered: impl Fn(&SealedSeg) -> bool,
    archive: impl Fn(&SealedSeg) -> io::Result<()>,
) -> usize {
    let started = std::time::Instant::now();
    let candidates: Vec<SealedSeg> = {
        let sealed = shared.sealed.lock().unwrap_or_else(|e| e.into_inner());
        sealed
            .iter()
            .take_while(|seg| covered(seg))
            .cloned()
            .collect()
    };
    if candidates.is_empty() {
        return 0;
    }
    tracing::debug!(
        candidates = candidates.len(),
        "journal compaction: archiving covered sealed segments"
    );
    let mut done: Vec<u64> = Vec::with_capacity(candidates.len());
    for seg in &candidates {
        let seg_started = std::time::Instant::now();
        if let Err(e) = archive(seg) {
            tracing::warn!(
                "cold-archiving sealed segment {} failed: {e}; keeping it (not deleting)",
                seg.path.display()
            );
            break;
        }
        if let Err(e) = save_boundary_after(shared, seg) {
            tracing::warn!(
                "saving the event counts after sealed segment {} failed: {e}; keeping it",
                seg.path.display()
            );
            break;
        }
        let _ = fs::remove_file(&seg.path);
        tracing::trace!(
            start = seg.start,
            end = seg.end,
            elapsed_ms = seg_started.elapsed().as_millis() as u64,
            "journal compaction: archived and removed sealed segment"
        );
        done.push(seg.start);
    }
    let removed = done.len();
    if removed > 0 {
        let mut sealed = shared.sealed.lock().unwrap_or_else(|e| e.into_inner());
        sealed.retain(|seg| !done.contains(&seg.start));
        drop(sealed);
        match fsync_dir(&shared.dir) {
            Ok(()) => {
                for seg in candidates.iter().take(removed) {
                    if !seg.path.exists() {
                        let _ = fs::remove_file(shared.pp_meta_path(seg.start));
                    }
                }
            }
            // An undone removal only brings back a segment the next compaction
            // removes again.
            Err(e) => tracing::warn!("journal compaction: directory sync failed: {e}"),
        }
    }
    tracing::debug!(
        removed,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "journal compaction finished"
    );
    removed
}

// ----------------------------------------------------------------------------
// Rolling cold journal archive (bounded) — L5 / #1071.
//
// The journal analog of the read-model's durable `terminal-archive.sqlite`
// (#831). Before L5, `compact`/`compact_multi` HARD-DELETED a sealed segment once
// it was covered by both the snapshot watermark and the read-model exported
// position — so once compacted there was nothing left to replay from. If the
// engine snapshot then turned out to be at an unreadable format version, boot had
// only the surviving (post-compaction) tail to replay, silently REWINDING every
// instance whose creation had been compacted away (incident #1065, "instance 41").
//
// The fix: at compaction, instead of deleting the covered prefix, ARCHIVE it —
// compressed — into a cold store (`journal.cold.<start>.<end>.jsonl.z`), so the
// full event history back to the archive floor is still replayable. The store is
// kept BOUNDED by pruning it one snapshot generation back after a fresh
// SAME-format snapshot is durably written ([`prune_cold_archive`]): the newest
// generation is retained as the migration fallback, older generations are already
// folded into the current (readable) snapshot and are dropped. Net cold-archive
// size ~= one snapshot generation of events — the same disk profile as before.
//
// A cold file stores the segment's DECODED plaintext records (inner journal
// frames already inflated by [`decode_segment_bytes`]), then deflated as a whole
// — so the single-partition (`<json>`) and multi-partition (`<partition>\t<json>`)
// line formats are preserved verbatim and re-read by the same decoders. Sealed
// segments are fsynced-before-rename, so a cold file is never torn: any decode
// failure on read is FATAL (routed to fail-closed), never tolerated as a tail.
// ----------------------------------------------------------------------------

/// Cold-archive filename prefix: `journal.cold.<start>.<end>.jsonl.z`.
const COLD_PREFIX: &str = "journal.cold.";
/// Cold-archive filename suffix (deflated plaintext records).
const COLD_SUFFIX: &str = ".jsonl.z";

/// The cold-archive path for the segment covering `[start, end)`.
fn cold_name(dir: &Path, start: u64, end: u64) -> PathBuf {
    dir.join(format!("{COLD_PREFIX}{start:020}.{end:020}{COLD_SUFFIX}"))
}

/// Parses a cold-archive filename into its `(start, end)` global event range.
pub(crate) fn is_cold_file(name: &str) -> Option<(u64, u64)> {
    let rest = name.strip_prefix(COLD_PREFIX)?.strip_suffix(COLD_SUFFIX)?;
    let (start, end) = rest.split_once('.')?;
    Some((start.parse::<u64>().ok()?, end.parse::<u64>().ok()?))
}

/// Deflates `bytes` (best-effort ratio; whole-buffer, not framed).
fn deflate_all(bytes: &[u8]) -> io::Result<Vec<u8>> {
    use flate2::{Compression, write::DeflateEncoder};
    let mut enc = DeflateEncoder::new(Vec::with_capacity(bytes.len() / 2), Compression::fast());
    enc.write_all(bytes)?;
    enc.finish()
}

/// Inflates a whole-buffer deflate stream written by [`deflate_all`].
fn inflate_all(bytes: &[u8]) -> io::Result<Vec<u8>> {
    use std::io::Read;

    use flate2::read::DeflateDecoder;
    let mut out = Vec::with_capacity(bytes.len().saturating_mul(2));
    DeflateDecoder::new(bytes).read_to_end(&mut out)?;
    Ok(out)
}

/// Archives the sealed segment at `seg_path` (covering `[start, end)`) into the
/// cold store: reads its DECODED plaintext records (inflating any inner frames),
/// deflates the whole thing, and writes it atomically (tmp + rename + fsync). The
/// caller deletes the hot segment only after this returns `Ok` — so the covered
/// prefix is never lost. Idempotent: an already-present cold file for the same
/// range is left as-is (a re-run of compaction over a kept segment).
fn archive_cold_segment(dir: &Path, seg_path: &Path, start: u64, end: u64) -> io::Result<()> {
    let final_path = cold_name(dir, start, end);
    if final_path.exists() {
        // The run that renamed it may have stopped before its directory sync.
        return fsync_dir(dir);
    }
    let plaintext = decode_segment_bytes(seg_path, TailPolicy::Strict)?;
    let compressed = deflate_all(&plaintext)?;
    let tmp = final_path.with_extension("z.tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(&compressed)?;
        sync_file(&f)?;
    }
    fs::rename(&tmp, &final_path)?;
    fsync_dir(dir)
}

/// Lists cold-archive files in `dir`, ascending by start index, as
/// `(start, end, path)`. Empty when there is no cold store.
fn list_cold(dir: &Path) -> io::Result<Vec<(u64, u64, PathBuf)>> {
    let mut cold: Vec<(u64, u64, PathBuf)> = Vec::new();
    let rd = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(cold),
        Err(e) => return Err(e),
    };
    for entry in rd {
        let entry = entry?;
        let name = entry.file_name();
        if let Some((start, end)) = is_cold_file(&name.to_string_lossy()) {
            cold.push((start, end, entry.path()));
        }
    }
    cold.sort_by_key(|(start, _, _)| *start);
    Ok(cold)
}

/// The global event bounds `[min_start, max_end)` the cold archive currently
/// spans, or `None` when it is empty. This is ONLY a bounds calculation over the
/// cold files' start/end indices — it does **not** assert the archive is a
/// gap-free contiguous prefix (an internal gap, overlap, or mis-sized file is not
/// detected here). The migrator uses it (together with the hot journal's
/// `first_index`) for a cheap coverage estimate, but the actual soundness gate is
/// [`read_cold_prefix`]'s validated `[0, cold_end)` walk.
pub fn cold_archive_span(dir: &Path) -> io::Result<Option<(u64, u64)>> {
    let cold = list_cold(dir)?;
    let Some((first_start, _, _)) = cold.first() else {
        return Ok(None);
    };
    let first_start = *first_start;
    let last_end = cold
        .iter()
        .map(|(_, end, _)| *end)
        .max()
        .unwrap_or(first_start);
    Ok(Some((first_start, last_end)))
}

/// Decodes ONE cold-archive file into its events (single-partition). A decode
/// failure is FATAL (the cold store is fully durable, never torn): an
/// [`EventDecodeError::UnknownVariant`] surfaces as a downcastable [`io::Error`]
/// so the migrator routes it to fail-closed (#1066) rather than reconstructing
/// from a partial history.
fn parse_cold_file(path: &Path) -> io::Result<Vec<Event>> {
    parse_cold_file_by(path, decode_journal_event)
}

/// [`parse_cold_file`], each record decoded by `decode`.
fn parse_cold_file_by<T>(
    path: &Path,
    decode: impl Fn(&str) -> Result<T, EventDecodeError>,
) -> io::Result<Vec<T>> {
    let plaintext = inflate_all(&fs::read(path)?)?;
    let mut events = Vec::new();
    for line in plaintext.split(|&b| b == b'\n') {
        let line =
            std::str::from_utf8(line).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if line.trim().is_empty() {
            continue;
        }
        let event = decode(line).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        events.push(event);
    }
    Ok(events)
}

/// Decodes ONE cold-archive file into `(write-tag, event)` pairs (multi-partition
/// — the cold analog of [`read_segment_events_tagged`]). A bare (untagged) line
/// falls back to the event's key partition, exactly as the hot tagged reader.
/// Decode failures are FATAL (never a torn tail).
fn parse_cold_file_tagged(path: &Path, num_partitions: usize) -> io::Result<Vec<(u64, Event)>> {
    parse_cold_file_tagged_by(path, num_partitions, decode_journal_event)
}

/// [`parse_cold_file_tagged`], each TAGGED record decoded by `decode` (an
/// untagged one is always decoded in full, as in [`read_segment_tagged_by`]).
fn parse_cold_file_tagged_by<T: From<Event>>(
    path: &Path,
    num_partitions: usize,
    decode: impl Fn(&str) -> Result<T, EventDecodeError>,
) -> io::Result<Vec<(u64, T)>> {
    let plaintext = inflate_all(&fs::read(path)?)?;
    let mut events = Vec::new();
    for line in plaintext.split(|&b| b == b'\n') {
        let line =
            std::str::from_utf8(line).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if line.trim().is_empty() {
            continue;
        }
        let (tag, json) = match line.split_once('\t') {
            // A tab delimits the write-partition tag. Cold files are authoritative
            // and never torn (decode failures are FATAL here), and event JSON
            // never contains a literal tab (serde escapes it as `\t`), so a tab
            // present with a NON-numeric tag is corruption — fail closed rather
            // than silently treating it as untagged and misrouting to the key
            // partition. A line with no tab at all is a legitimately untagged
            // (pre-tag format) record and still falls back below.
            Some((t, rest)) => {
                let tag = t.parse::<u64>().map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "cold archive file {} has a non-numeric write tag {t:?}: {e}",
                            path.display()
                        ),
                    )
                })?;
                (Some(tag), rest)
            }
            None => (None, line),
        };
        let invalid = |e| io::Error::new(io::ErrorKind::InvalidData, e);
        if let Some(tag) = tag {
            events.push((tag, decode(json).map_err(invalid)?));
            continue;
        }
        let event = decode_journal_event(json).map_err(invalid)?;
        check_cluster_variable_attribution(&event, false, num_partitions)?;
        let tag = (event.owning_partition() as usize).min(num_partitions.saturating_sub(1)) as u64;
        events.push((tag, event.into()));
    }
    Ok(events)
}

/// Reads the cold archive as a VALIDATED contiguous prefix starting at global
/// index 0, returning `(events, cold_end)` — the events of `[0, cold_end)`.
///
/// This is the migrator's safety gate: `cold_archive_span` alone only reports the
/// min-start / max-end and so cannot distinguish a genuine `[0, N)` prefix from a
/// set with an internal gap, an overlap, or a mis-sized file. Here we walk the
/// files in ascending order and accumulate ONLY while each abuts the previous
/// (`start == expected`) and holds EXACTLY `end - start` decoded records, so a
/// gap/overlap simply truncates `cold_end` (the caller then sees `cold_end !=
/// first_index` and fails closed rather than replaying a hole). A per-file
/// record-count mismatch — or an undecodable frame — is a hard `Err`
/// (fail-closed): the journal is not trustworthy. An empty (or non-zero-starting)
/// archive yields `(vec![], 0)`.
pub fn read_cold_prefix(dir: &Path) -> io::Result<(Vec<Event>, u64)> {
    let mut events = Vec::new();
    let mut expected = 0u64;
    for (start, end, path) in list_cold(dir)? {
        if start != expected {
            break; // gap or overlap: the contiguous prefix ends here
        }
        let decoded = parse_cold_file(&path)?;
        if decoded.len() as u64 != end.saturating_sub(start) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "cold archive file {} holds {} records but its range [{start}, {end}) \
                     expects {}",
                    path.display(),
                    decoded.len(),
                    end.saturating_sub(start)
                ),
            ));
        }
        events.extend(decoded);
        expected = end;
    }
    Ok((events, expected))
}

/// Reads the RETAINED cold archive for the best-effort #1608 loss-settlement
/// backfill: the contiguous run of cold files starting at the OLDEST retained
/// one, whatever its start (rolling pruning removes the oldest generation, so
/// the run need not begin at 0). `tag` selects the shared multi-partition
/// format (`Some((partition, num_partitions))` keeps only that write
/// partition's events); `None` reads the untagged single-partition format.
///
/// Deliberately NOT the migrator's [`read_cold_prefix`]: that gate requires a
/// zero-based, complete prefix and must stay strict. Here a gap or an
/// unreadable file merely ends the run — the backfill is best-effort and the
/// snapshot stays authoritative over whatever history it receives.
///
/// Events at a global index below `floor` (the [backfill
/// floor](read_backfill_floor)) are excluded.
pub(crate) fn read_cold_retained(dir: &Path, tag: Option<(u64, usize)>, floor: u64) -> Vec<Event> {
    match tag {
        None => at_or_above(
            cold_retained_run(
                dir,
                |path| parse_cold_file_by(path, decode_loss_lifecycle),
                |slot| slot.0.is_some(),
            ),
            floor,
        )
        .into_iter()
        .filter_map(|slot| slot.0.map(|e| *e))
        .collect(),
        Some((partition, num_partitions)) => only_partition(
            read_cold_retained_tagged(dir, num_partitions, floor),
            partition,
        ),
    }
}

/// [`read_cold_retained`] with write-partition tags (multi-partition recovery
/// demuxes them per partition itself).
fn read_cold_retained_tagged(dir: &Path, num_partitions: usize, floor: u64) -> Vec<(u64, Event)> {
    at_or_above(
        cold_retained_run(
            dir,
            |path| parse_cold_file_tagged_by(path, num_partitions, decode_loss_lifecycle),
            |(_, slot)| slot.0.is_some(),
        ),
        floor,
    )
    .into_iter()
    .filter_map(|(tag, slot)| Some((tag, *slot.0?)))
    .collect()
}

/// Drops every indexed event below the backfill `floor`, keeping the events.
fn at_or_above<T>(indexed: Vec<(u64, T)>, floor: u64) -> Vec<T> {
    indexed
        .into_iter()
        .filter(|(i, _)| *i >= floor)
        .map(|(_, e)| e)
        .collect()
}

/// The contiguous retained cold run (see [`read_cold_retained`]), decoded by
/// `parse`.
/// `parse`, each event paired with its absolute (global) journal index.
fn cold_retained_run<T>(
    dir: &Path,
    parse: impl Fn(&Path) -> io::Result<Vec<T>>,
    keep: impl Fn(&T) -> bool,
) -> Vec<(u64, T)> {
    let Ok(files) = list_cold(dir) else {
        return Vec::new();
    };
    let mut events = Vec::new();
    let mut expected: Option<u64> = None;
    for (start, end, path) in files {
        if expected.is_some_and(|e| e != start) {
            break;
        }
        match parse(&path) {
            // Keep only the loss-lifecycle variants the backfill folds
            // (#1608 review): retaining every archived payload would grow peak
            // recovery memory with the whole cold archive. Global indices are
            // assigned BEFORE filtering so the floor fence stays exact.
            Ok(decoded) => events.extend((start..).zip(decoded).filter(|(_, e)| keep(e))),
            Err(_) => break,
        }
        expected = Some(end);
    }
    events
}

/// How many leading events of a file starting at global index `start` lie
/// below the backfill `floor`.
fn below(floor: u64, start: u64) -> usize {
    usize::try_from(floor.saturating_sub(start)).unwrap_or(usize::MAX)
}

/// Reads the next chunk of `partition`'s events at positions `[from, to)` of
/// the live shared multi-partition log (#3624): the events of the first
/// segment that holds position `from`, starting exactly at `from` and capped
/// at `to`. A hard-paused exporter re-reads its held suffix this way on resume
/// instead of keeping it in memory, one segment at a time, so a resume never
/// needs more memory than one segment's events.
///
/// Positions are the partition's cumulative event counts, the same unit as
/// [`crate::journal::ExportBatch::position`] and the shard's exported
/// position. Never returns an empty chunk for a non-empty range: an `Err`
/// means the range is not readable right now (`Interrupted`: a seal raced the
/// read, the writer has not appended it yet) or no longer exists (`NotFound`:
/// compacted away, for good).
pub fn read_partition_chunk(
    shared: &SegShared,
    partition: u64,
    from: u64,
    to: u64,
) -> io::Result<Vec<Event>> {
    let tagged = shared.partitions();
    read_chunk_with(shared, partition, from, to, |path, span, tail| {
        if tagged == 0 {
            read_segment_span(path, span, tail, decode_journal_event)
        } else {
            read_segment_tagged_by(path, span, tagged, tail, decode_journal_event)
                .map(|(t, end)| (only_partition(t, partition), end))
        }
    })
}

/// [`read_partition_chunk`] of the single-partition log, as whole journal
/// records (event plus `operationReference`), for the standby tail (ADR 0074
/// section 3, #4331): the standby journals what the source journaled.
pub fn read_records_chunk(
    shared: &SegShared,
    from: u64,
    to: u64,
) -> io::Result<Vec<nanobpmn_engine_core::Record>> {
    if shared.partitions() != 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "the record tail reads the single-partition log only",
        ));
    }
    read_chunk_with(shared, 0, from, to, |path, span, tail| {
        read_segment_span(path, span, tail, |line| {
            #[cfg(test)]
            chunk_decode_count::bump();
            decode_record_json(line)
        })
    })
}

/// Counts the lines the record chunk reader parses, and the physical records
/// any segment reader decodes (and inflates), on this thread, so a test can
/// bound the read work of a chunk (#4481).
#[cfg(test)]
pub(crate) mod chunk_decode_count {
    use std::cell::Cell;

    thread_local! {
        static DECODED: Cell<u64> = const { Cell::new(0) };
        static PHYSICAL: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn bump_physical() {
        PHYSICAL.with(|c| c.set(c.get() + 1));
    }

    pub(crate) fn bump() {
        DECODED.with(|c| c.set(c.get() + 1));
    }

    /// Returns the (lines, physical records) counted since the last call and
    /// resets both.
    pub(crate) fn take() -> (u64, u64) {
        (
            DECODED.with(|c| c.replace(0)),
            PHYSICAL.with(|c| c.replace(0)),
        )
    }
}

/// The one chunk reader behind [`read_partition_chunk`] and
/// [`read_records_chunk`]: `read` decodes one span of a segment file and
/// returns the values and the boundary a later read can resume from.
///
/// On the single-partition log, positions are line indices, so the read
/// resumes from [`SegShared::chunk_cursor`] when it points into the same
/// segment at or before `from`, and stops with the physical record that holds
/// `to - 1` (#4481): a tail read of a few records reads and decodes a few
/// records, not the whole active segment. When that record is a frame that
/// goes on past `to`, the cursor stays in front of it, so the next read
/// decodes that one frame again. The tagged multi-partition log counts per
/// partition, so it reads whole segments.
fn read_chunk_with<T>(
    shared: &SegShared,
    partition: u64,
    from: u64,
    to: u64,
    read: impl Fn(&Path, SegmentSpan, TailPolicy) -> io::Result<(Vec<T>, SpanEnd)>,
) -> io::Result<Vec<T>> {
    if from >= to {
        return Ok(Vec::new());
    }
    let num_partitions = shared.partitions();
    // The single-partition log is untagged and indexed by absolute position.
    let single = num_partitions == 0;
    let Some(slot) = usize::try_from(partition)
        .ok()
        .filter(|p| if single { *p == 0 } else { *p < num_partitions })
    else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("partition {partition} is not tracked by this log"),
        ));
    };
    let active_start_now = || {
        if single {
            shared.active_start.load(Ordering::Acquire)
        } else {
            shared.per_partition_active_start[slot].load(Ordering::Acquire)
        }
    };
    // One consistent view of the log (#4489): see [`SegShared::sealed`].
    let (sealed, active_start) = {
        let sealed = shared.sealed.lock().unwrap_or_else(|e| e.into_inner());
        (sealed.clone(), active_start_now())
    };
    if !single {
        let (seg_start, events) = if from >= active_start {
            let (events, _) = read(
                &shared.active_path,
                SegmentSpan::WHOLE,
                TailPolicy::DropTorn,
            )?;
            if active_start_now() != active_start {
                return Err(sealed_during_read());
            }
            (active_start, events)
        } else {
            let Some((seg, end)) = sealed
                .iter()
                .filter_map(|s| s.per_partition_end.get(slot).map(|end| (s, *end)))
                .find(|(seg, end)| *end > from && seg.on_disk())
            else {
                return Err(compacted_away(from, partition));
            };
            let (events, _) = read(&seg.path, SegmentSpan::WHOLE, TailPolicy::Strict)?;
            (end.saturating_sub(events.len() as u64), events)
        };
        return slice_chunk(events, seg_start, from, to, partition);
    }
    let (path, seg_start, tail) = if from >= active_start {
        (&shared.active_path, active_start, TailPolicy::DropTorn)
    } else {
        let Some(seg) = sealed.iter().find(|s| s.end > from && s.on_disk()) else {
            return Err(compacted_away(from, partition));
        };
        (&seg.path, seg.start, TailPolicy::Strict)
    };
    if from < seg_start {
        return Err(below_retained(from, partition, seg_start));
    }
    let resume = shared
        .chunk_cursor
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .filter(|c| c.path == *path && c.seg_start == seg_start && c.position <= from)
        .map_or((seg_start, 0), |c| (c.position, c.byte));
    let (first, byte) = resume;
    let span = SegmentSpan {
        from: byte,
        limit: to - first,
        straddling: true,
    };
    let (events, end) = read(path, span, tail)?;
    if tail == TailPolicy::DropTorn && active_start_now() != active_start {
        return Err(sealed_during_read());
    }
    *shared
        .chunk_cursor
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(ChunkCursor {
        path: path.clone(),
        seg_start,
        position: first.saturating_add(end.events),
        byte: end.byte,
    });
    slice_chunk(events, first, from, to, partition)
}

/// `[from, to)` of `events`, whose first value sits at position `first`.
fn slice_chunk<T>(
    events: Vec<T>,
    first: u64,
    from: u64,
    to: u64,
    partition: u64,
) -> io::Result<Vec<T>> {
    if from < first {
        return Err(below_retained(from, partition, first));
    }
    let skip = usize::try_from(from - first).unwrap_or(usize::MAX);
    let take = usize::try_from(to - from).unwrap_or(usize::MAX);
    let chunk: Vec<T> = events.into_iter().skip(skip).take(take).collect();
    if chunk.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::Interrupted,
            format!("position {from} of partition {partition} is not in the log yet"),
        ));
    }
    Ok(chunk)
}

fn sealed_during_read() -> io::Error {
    io::Error::new(
        io::ErrorKind::Interrupted,
        "the active segment was sealed during the read",
    )
}

fn compacted_away(from: u64, partition: u64) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        format!("no segment holds position {from} of partition {partition} any more"),
    )
}

fn below_retained(from: u64, partition: u64, seg_start: u64) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        format!(
            "position {from} of partition {partition} is below the retained log \
             (segment starts at {seg_start})"
        ),
    )
}

/// Keeps only `partition`'s events of a tagged (shared-writer) read.
fn only_partition(tagged: Vec<(u64, Event)>, partition: u64) -> Vec<Event> {
    tagged
        .into_iter()
        .filter(|(t, _)| *t == partition)
        .map(|(_, e)| e)
        .collect()
}

/// Which retained history a partition's loss-settlement backfill (#1608)
/// folds, captured on the engine thread so it can be read off it.
#[derive(Clone)]
pub struct LossHistorySource {
    shared: Arc<SegShared>,
    /// As for [`read_cold_retained`].
    tag: Option<(u64, usize)>,
    /// The key of the [backfill floor](read_backfill_floor).
    floor_partition: Option<u64>,
}

impl LossHistorySource {
    pub(crate) fn new(
        shared: Arc<SegShared>,
        tag: Option<(u64, usize)>,
        floor_partition: Option<u64>,
    ) -> Self {
        Self {
            shared,
            tag,
            floor_partition,
        }
    }

    fn is_same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
            && self.tag == other.tag
            && self.floor_partition == other.floor_partition
    }
}

/// The loss-lifecycle events of a live segmented log's retained history, in
/// chronological order: the cold run, every still-sealed segment (oldest
/// first), then the active segment. Best-effort like [`read_cold_retained`]:
/// an unreadable segment ends the history there (a later segment after a hole
/// would fold out of order). Events below the backfill floor are excluded.
struct LossHistory {
    tag: Option<(u64, usize)>,
    floor: u64,
    events: Vec<Event>,
    /// How far the segment being read was read: its events and bytes.
    read: (u64, u64),
    /// An unreadable sealed segment ended the history.
    ended: bool,
}

impl LossHistory {
    fn new(tag: Option<(u64, usize)>, floor: u64, events: Vec<Event>) -> Self {
        Self {
            tag,
            floor,
            events,
            read: (0, 0),
            ended: false,
        }
    }

    /// Reads everything before the active segment of `source`.
    fn before_active(source: &LossHistorySource) -> Self {
        let shared = &source.shared;
        let floor = read_backfill_floor(&shared.dir, source.floor_partition);
        let cold = read_cold_retained(&shared.dir, source.tag, floor);
        let mut history = Self::new(source.tag, floor, cold);
        let sealed = shared
            .sealed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        for seg in &sealed {
            history.read_sealed(seg.start, &seg.path);
        }
        history
    }

    fn read_sealed(&mut self, start: u64, path: &Path) {
        self.ended = self.ended || self.read_on(start, path, u64::MAX).is_err();
        self.read = (0, 0);
    }

    /// Reads the active segment on from where the last call stopped, up to
    /// the absolute event index `end`. An error reads nothing.
    fn read_active(&mut self, shared: &SegShared, end: u64) {
        if self.ended {
            return;
        }
        let start = shared.active_start.load(Ordering::Acquire);
        if let Err(e) = self.read_on(start, &shared.active_path, end) {
            tracing::debug!("active segment not read for the settlement backfill: {e}");
        }
    }

    fn read_on(&mut self, start: u64, path: &Path, end: u64) -> io::Result<()> {
        let (records, bytes) = self.read;
        let first = start + records;
        let span = SegmentSpan {
            from: bytes,
            limit: end.saturating_sub(first),
            straddling: false,
        };
        let tail = TailPolicy::DropTorn;
        // Every record keeps its slot, so the floor counts records.
        let (slots, read_to): (Vec<LossSlot>, SpanEnd) = match self.tag {
            None => read_segment_span(path, span, tail, decode_loss_lifecycle)?,
            Some((partition, num_partitions)) => {
                let (tagged, read_to) = read_segment_tagged_by(
                    path,
                    span,
                    num_partitions,
                    tail,
                    decode_loss_lifecycle,
                )?;
                let own = |(tag, slot): (u64, LossSlot)| {
                    if tag == partition {
                        slot
                    } else {
                        LossSlot(None)
                    }
                };
                (tagged.into_iter().map(own).collect(), read_to)
            }
        };
        self.read = (records + read_to.events, read_to.byte);
        self.events.extend(
            slots
                .into_iter()
                .skip(below(self.floor, first))
                .filter_map(|slot| slot.0.map(|e| *e)),
        );
        Ok(())
    }
}

/// A partition's loss history read ahead of a snapshot adoption, off the
/// engine thread (#4569), so the adoption turn reads only what was appended
/// since.
///
/// It owns the checkpoint permit it was read under, because the permit is what
/// keeps the read position valid. While it is held nothing is archived, pruned
/// or sealed ([`ActiveSegment::maybe_seal`] defers, and every other seal and
/// compaction is part of a permit holder's cycle), so the only possible change
/// is an append to the same active file, past the recorded position.
pub struct AdoptionHistory {
    source: LossHistorySource,
    history: LossHistory,
    permit: CheckpointPermit,
}

impl AdoptionHistory {
    /// Reads the history appended so far. Blocking: call it off the engine
    /// thread and off the async runtime.
    pub fn read(source: LossHistorySource, permit: CheckpointPermit) -> io::Result<Self> {
        if !permit.is_for(&source.shared) {
            return Err(io::Error::other(
                "the adoption history must be read under its own directory's checkpoint permit",
            ));
        }
        let started = std::time::Instant::now();
        let mut history = LossHistory::before_active(&source);
        // Only counted events: the count follows the complete write, so a
        // batch still being written is left for the adoption turn.
        let written = source.shared.total_events.load(Ordering::Acquire);
        history.read_active(&source.shared, written);
        tracing::info!(
            partition = source.tag.map_or(0, |(partition, _)| partition),
            events = history.events.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "read the retained journal ahead of a snapshot adoption"
        );
        Ok(Self {
            source,
            history,
            permit,
        })
    }

    pub(crate) fn into_parts(self) -> (LossHistoryRead, CheckpointPermit) {
        (LossHistoryRead(self.source, self.history), self.permit)
    }
}

/// The read half of an [`AdoptionHistory`], whose permit its user still holds.
pub(crate) struct LossHistoryRead(LossHistorySource, LossHistory);

/// The whole loss history of `source` as of now, continuing from `ahead` when
/// that was read from the same source.
pub(crate) fn loss_history(
    source: &LossHistorySource,
    ahead: Option<LossHistoryRead>,
) -> Vec<Event> {
    let mut history = ahead
        .filter(|LossHistoryRead(read, _)| read.is_same(source))
        .map(|LossHistoryRead(_, history)| history)
        .unwrap_or_else(|| LossHistory::before_active(source));
    history.read_active(&source.shared, u64::MAX);
    history.events
}

/// [`read_cold_prefix`] with write-partition tags (multi-partition path).
fn read_cold_prefix_tagged(
    dir: &Path,
    num_partitions: usize,
) -> io::Result<(Vec<(u64, Event)>, u64)> {
    let mut events = Vec::new();
    let mut expected = 0u64;
    for (start, end, path) in list_cold(dir)? {
        if start != expected {
            break;
        }
        let decoded = parse_cold_file_tagged(&path, num_partitions)?;
        if decoded.len() as u64 != end.saturating_sub(start) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "cold archive file {} holds {} records but its range [{start}, {end}) \
                     expects {}",
                    path.display(),
                    decoded.len(),
                    end.saturating_sub(start)
                ),
            ));
        }
        events.extend(decoded);
        expected = end;
    }
    Ok((events, expected))
}

/// Prunes the rolling cold archive, removing every cold file fully below
/// `keep_from` (i.e. `end <= keep_from`) — the events a fresh SAME-format snapshot
/// at (or past) `keep_from` has made redundant for normal recovery. Callers pass
/// the PREVIOUS snapshot generation's boundary so the most-recent generation is
/// retained as the migration fallback (a rolling one-generation window). Returns
/// the number of cold files removed.
pub fn prune_cold_archive(dir: &Path, keep_from: u64) -> usize {
    let mut removed = 0usize;
    let cold = match list_cold(dir) {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(
                "prune_cold_archive: skipping prune, failed to list cold archive in {}: {e}",
                dir.display()
            );
            return 0;
        }
    };
    for (_, end, path) in cold {
        if end <= keep_from {
            if fs::remove_file(&path).is_ok() {
                removed += 1;
            }
        } else {
            // Ascending by start; once a file's end is past the floor, so are
            // all later ones (segments are contiguous and non-overlapping).
            break;
        }
    }
    // An undone removal only brings back a file the next prune removes again.
    if removed > 0
        && let Err(e) = fsync_dir(dir)
    {
        tracing::warn!("prune_cold_archive: directory sync failed: {e}");
    }
    removed
}

/// The cold-archive prune floor for one multi-partition maintenance tick: the
/// minimum covered watermark across the partitions THIS node actually snapshotted
/// (its OWNED partitions), i.e. the boundary every owned partition has folded into
/// the fresh combined snapshot.
///
/// `owned_covered` must carry exactly one entry per partition snapshotted this
/// tick — NOT a global-width vector padded with 0 for unowned partitions. A
/// clustered node owns only a subset of the cluster's partitions
/// (`partition_id % num_nodes == node_id`), so a global-width `covered` has
/// 0-holes for the partitions it does not own; taking the min across those holes
/// pins the floor at 0 forever, `prune_cold_archive` then never prunes, and the
/// shared cold archive grows without the intended one-generation bound (#1076).
/// Deriving the floor from the owned watermarks alone keeps the window bounded on
/// a clustered node while staying identical to the global min on a single node
/// that owns every partition.
pub fn cold_prune_floor(owned_covered: &[u64]) -> u64 {
    owned_covered.iter().copied().min().unwrap_or(0)
}

/// Rebuilds a single-partition engine from a from-scratch replay of the FULL
/// event history — the cold archive's covered prefix + the surviving hot tail —
/// when the on-disk snapshot cannot be loaded at its format version (the migrator
/// half of #1071). `hot_events` are the surviving events the caller already read,
/// covering `[first_index, total_events)`.
///
/// Returns `Ok(Some(engine))` when the full history `[0, total_events)` is
/// available and replays cleanly. Returns `Ok(None)` — deferring to the caller's
/// fail-closed path — when the history has a gap below the cold-archive floor
/// (the compacted prefix was already pruned and lives only in the unreadable
/// snapshot): reconstructing from there would REWIND, so we refuse. A replay that
/// hits an unreadable event frame (unknown variant) propagates as `Err`
/// (fail-closed): both the snapshot AND the journal are unreadable.
fn migrate_by_replay(
    dir: &Path,
    partition_id: u64,
    first_index: u64,
    total_events: u64,
    hot_events: &[Event],
    progress: &mut MigrationProgress,
) -> io::Result<Option<Engine>> {
    // Assemble the full history. The cold archive holds the compacted prefix as a
    // VALIDATED contiguous `[0, cold_end)` (gaps/overlaps/mis-sized files truncate
    // `cold_end`); the hot tail holds `[first_index, total_events)`. A from-scratch
    // replay is only SOUND when the two together cover `[0, total_events)` with no
    // gap: `cold_end == first_index` (cold meets the hot tail — with no cold that
    // requires `first_index == 0`) AND the hot tail spans exactly the rest.
    let (cold_events, cold_end) = read_cold_prefix(dir)?;
    let hot_covers_tail = hot_events.len() as u64 == total_events.saturating_sub(first_index);
    let full_from_zero = cold_end == first_index && hot_covers_tail;
    if !full_from_zero {
        tracing::error!(
            "snapshot-format migration cannot reconstruct partition {partition_id}: validated \
             cold prefix [0, {cold_end}) + hot tail [{first_index}, {total_events}) does not \
             contiguously cover [0, {total_events}); refusing to replay (would rewind) — failing \
             closed"
        );
        return Ok(None);
    }

    // Replay cold prefix then hot tail, in global order, from an empty engine.
    // The migration must re-derive every recorded chain digest (ADR 0066
    // #1664): a journal whose bytes no longer reproduce them fails closed.
    // Cold and hot are split at a segment seal, which is always a frame
    // boundary, so the hot window continues from the cold one's chain.
    // Validated contiguous `[0, total_events)`: a complete history.
    let cold_chain = verify_replayed_chain(None, &cold_events, crate::digest::Coverage::Complete)?;
    verify_replayed_chain(cold_chain, hot_events, crate::digest::Coverage::Complete)?;
    let engine = Engine::replay_partition(
        partition_id,
        cold_events
            .into_iter()
            .chain(hot_events.iter().cloned())
            .inspect(|_| progress.observe()),
    );
    Ok(Some(engine))
}

/// Re-derives the chain digests recorded in a replayed event window (ADR 0066
/// slice 5, #1664) and fails closed — a typed `InvalidData` carrying the
/// [`ChainVerifyError`](crate::digest::ChainVerifyError) — when the journal no
/// longer reproduces them (altered bytes, or a fold that changed).
pub(crate) fn verify_replayed_chain(
    seed: Option<crate::digest::ChainDigest>,
    events: &[Event],
    coverage: crate::digest::Coverage,
) -> io::Result<Option<crate::digest::ChainDigest>> {
    crate::digest::verify_journal_chain(seed, events, coverage)
        .map(|(_, last)| last)
        .map_err(|e| {
            tracing::error!(error = %e, "replay: journal chain digest verification failed");
            io::Error::new(io::ErrorKind::InvalidData, e)
        })
}

/// The multi-partition migrator's shared "can we soundly replay the FULL
/// history?" gate. A from-scratch replay is only SOUND when the VALIDATED
/// contiguous cold prefix `[0, cold_end)` + hot tail `[first_index,
/// total_events)` together cover `[0, total_events)` with no gap: `cold_end ==
/// first_index` (with no cold that requires `first_index == 0`) AND the hot tail
/// spans exactly the rest. Returns the cold prefix's tagged events when that
/// holds, or `Ok(None)` when it does not (a pruned gap) — which every caller
/// turns into a fail-closed boot rather than a rewind. A real read/decode error
/// while walking the cold archive propagates as `Err`.
fn full_cold_prefix_tagged(
    dir: &Path,
    num_partitions: usize,
    first_index: u64,
    total_events: u64,
    hot_len: usize,
) -> io::Result<Option<Vec<(u64, Event)>>> {
    let (cold, cold_end) = read_cold_prefix_tagged(dir, num_partitions)?;
    let hot_covers_tail = hot_len as u64 == total_events.saturating_sub(first_index);
    if cold_end != first_index || !hot_covers_tail {
        tracing::error!(
            "multi-partition history cannot reconstruct: validated cold prefix [0, {cold_end}) \
             + hot tail [{first_index}, {total_events}) does not contiguously cover \
             [0, {total_events}); refusing to replay (would rewind) — failing closed"
        );
        return Ok(None);
    }
    Ok(Some(cold))
}

// ----------------------------------------------------------------------------
// Multi-partition (shared-WAL) bounded-disk path.
//
// One shared log carries every partition's events, interleaved in commit order.
// Positions (segment start/end, first_index, total_events, exported_position)
// are GLOBAL event indices exactly as in the single-partition path, so the read
// model stays a single global prefix. Compaction adds a per-partition SNAPSHOT
// gate: a sealed segment is deletable only once every partition's snapshot
// covers its own events within that segment. Per-partition counts are keyed by
// GLOBAL partition id (a node owning a subset of partitions leaves the rest at
// zero), which unifies single-node multi-partition and clustered.
// ----------------------------------------------------------------------------

/// One partition's entry in the combined snapshot.
#[derive(serde::Serialize, serde::Deserialize)]
struct MultiSnapshotEntry {
    partition: u64,
    covered: u64,
    engine: EngineSnapshot,
    /// See [`PersistedSnapshot::base_id`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_id: Option<u64>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct MultiPersistedSnapshot {
    entries: Vec<MultiSnapshotEntry>,
}

/// Persists the combined per-partition snapshot atomically (tmp + rename +
/// fsync). `entries` is `(global_partition_id, covered_count, snapshot)` for
/// every owned partition. Overwrites the previous combined snapshot.
///
/// **Format (#1463):** writes the v3 chunked framing — one control frame per
/// partition plus shared bounded instance-chunk frames — never the monolithic
/// v2 `MultiPersistedSnapshot`. This value-taking path (tests + the
/// replay-migrator, whose engines are already fully resident) decomposes each
/// snapshot first; the production maintenance loop uses
/// [`write_multi_snapshot_streaming`], which never materializes any partition's
/// cold set.
pub fn write_multi_snapshot(
    dir: &Path,
    entries: Vec<(u64, u64, EngineSnapshot)>,
) -> io::Result<()> {
    write_multi_snapshot_with_mode(dir, entries, false, &mut || Ok(()))
}

/// The lean-checkpoint counterpart of [`write_multi_snapshot`] (#1463 review):
/// the snapshots are **control-only** (a variable-spilled instance retains its
/// empty placeholder + the spilled flag; the authoritative durable var store
/// holds the payload in lockstep). They are serialized as-is — never resolved
/// against a spill store — so a lean checkpoint with a spilled instance writes
/// successfully instead of failing closed on the placeholder.
///
/// Refuses to publish a snapshot past the position `varstore` has durably
/// committed for its partition ([`VarStore::checkpoint`]): a power loss could
/// then leave the snapshot without the variables it omits (#4561). Nor does it
/// publish one that `admit` ([`Admit`](crate::snapstream::Admit)) refuses.
///
/// [`VarStore::checkpoint`]: crate::varstore::VarStore::checkpoint
pub fn write_multi_snapshot_lean(
    dir: &Path,
    entries: Vec<(u64, u64, EngineSnapshot)>,
    varstore: &crate::varstore::VarStore,
    admit: crate::snapstream::Admit<'_>,
) -> io::Result<()> {
    for (partition, covered, _) in &entries {
        let position = varstore.position(*partition).map_err(io::Error::other)?;
        if position < *covered {
            return Err(io::Error::other(format!(
                "refusing to publish a control-only snapshot of partition {partition} at \
                 {covered}: the variable store is only at {position}"
            )));
        }
    }
    write_multi_snapshot_with_mode(dir, entries, true, admit)
}

/// Shared value-taking combined write behind [`write_multi_snapshot`] and
/// [`write_multi_snapshot_lean`].
fn write_multi_snapshot_with_mode(
    dir: &Path,
    entries: Vec<(u64, u64, EngineSnapshot)>,
    control_only: bool,
    admit: crate::snapstream::Admit<'_>,
) -> io::Result<()> {
    write_multi_snapshot_streaming(dir, decompose_multi_entries(entries, control_only), admit)
}

/// Decomposes value-taking `(partition, covered, snapshot)` entries into the
/// streaming writer's per-partition captures (no cold set, no stores).
#[allow(clippy::type_complexity)]
fn decompose_multi_entries(
    entries: Vec<(u64, u64, EngineSnapshot)>,
    control_only: bool,
) -> Vec<(
    u64,
    u64,
    crate::snapstream::StreamingCapture,
    Vec<nanobpmn_engine_core::Key>,
    crate::snapstream::SpillStores,
    bool,
)> {
    entries
        .into_iter()
        .map(|(partition, covered, snap)| {
            (
                partition,
                covered,
                crate::snapstream::StreamingCapture::deferred(snap),
                Vec::new(),
                crate::snapstream::SpillStores::default(),
                control_only,
            )
        })
        .collect()
}

/// The production multi-partition combined snapshot write (#1463): streams every
/// owned partition's capture (control skeleton + resident payloads) plus its
/// cold set to `dir`'s `msnapshot.bin`, reading each cold row lazily from that
/// partition's stores so no partition's whole cold/spilled set is ever held in
/// RAM. Atomically promoted and fail-closed — an unreadable cold/spilled row in
/// ANY partition aborts the write and removes the partial file, so a partial
/// combined snapshot is never sealed.
///
/// `entries` is `(global_partition_id, covered_count, capture, cold_keys,
/// stores, control_only)` per owned partition. `control_only` marks a lean
/// checkpoint (a variable-spilled placeholder is serialized as-is, never
/// resolved — the authoritative var store holds the payload). `admit`
/// ([`Admit`](crate::snapstream::Admit)) has the last word before publication.
///
/// **Failed post-rename directory sync (#4066).** If the directory fsync after
/// the `msnapshot.bin` rename fails, the new fsynced checkpoint stays in place
/// and the error is returned. A crash may then leave either the old or the new
/// checkpoint; both are whole. The caller MUST NOT run [`compact_multi`] (or
/// prune the cold archive) after an `Err`, so the journal prefix the new
/// checkpoint covers is retained and [`recover_multi`] rebuilds the full
/// history from either one. The maintenance tick honours this by skipping
/// compaction on any write error; see
/// `failed_multi_dir_sync_recovers_from_old_or_new_checkpoint`.
pub fn write_multi_snapshot_streaming(
    dir: &Path,
    entries: Vec<(
        u64,
        u64,
        crate::snapstream::StreamingCapture,
        Vec<nanobpmn_engine_core::Key>,
        crate::snapstream::SpillStores,
        bool,
    )>,
    admit: crate::snapstream::Admit<'_>,
) -> io::Result<()> {
    let marks = fresh_marks(dir, &entries)?;
    write_multi_snapshot_streaming_based(
        dir,
        entries,
        &marks,
        admit,
        crate::snapstream::sync_rename_dir,
    )
}

/// The marks of entries captured now: each is stamped from the current floor
/// (#1405) and with its own mode (#4561).
#[allow(clippy::type_complexity)]
fn fresh_marks(
    dir: &Path,
    entries: &[(
        u64,
        u64,
        crate::snapstream::StreamingCapture,
        Vec<nanobpmn_engine_core::Key>,
        crate::snapstream::SpillStores,
        bool,
    )],
) -> io::Result<crate::snapstream::MultiMarks> {
    let mut marks = crate::snapstream::MultiMarks::default();
    for (partition, covered, _, _, _, control_only) in entries {
        if let Some(id) = floor_stamp(dir, Some(*partition), *covered)? {
            marks.base_ids.insert(*partition, id);
        }
        marks.control_only.insert(*partition, *control_only);
    }
    Ok(marks)
}

/// [`write_multi_snapshot`] with an injected directory barrier, so tests can
/// fail the dir sync after the rename (#4066).
#[cfg(test)]
fn write_multi_snapshot_with_barrier(
    dir: &Path,
    entries: Vec<(u64, u64, EngineSnapshot)>,
    dir_barrier: impl FnMut(&Path) -> io::Result<()>,
) -> io::Result<()> {
    let entries = decompose_multi_entries(entries, false);
    let marks = fresh_marks(dir, &entries)?;
    write_multi_snapshot_streaming_based(dir, entries, &marks, &mut || Ok(()), dir_barrier)
}

/// [`write_multi_snapshot_streaming`] with explicit per-partition marks.
#[allow(clippy::type_complexity)]
fn write_multi_snapshot_streaming_based(
    dir: &Path,
    entries: Vec<(
        u64,
        u64,
        crate::snapstream::StreamingCapture,
        Vec<nanobpmn_engine_core::Key>,
        crate::snapstream::SpillStores,
        bool,
    )>,
    marks: &crate::snapstream::MultiMarks,
    admit: crate::snapstream::Admit<'_>,
    dir_barrier: impl FnMut(&Path) -> io::Result<()>,
) -> io::Result<()> {
    let final_path = dir.join(MULTI_SNAP_NAME);
    let format_version =
        multi_snapshot_format_version(entries.iter().map(|(_, _, capture, ..)| capture.state()));
    let header_line = snapshot_envelope_header_line(dir, format_version)?;
    crate::snapstream::write_multi_streaming_snapshot_with(
        &final_path,
        &header_line,
        entries,
        marks,
        admit,
        dir_barrier,
    )
}

/// Replaces (or adds) ONE partition's entry in the combined snapshot, keeping
/// every other partition's entry as it is (#1405). Used when a single partition
/// must make its current state its journal recovery base out of band of the
/// periodic all-partitions tick — e.g. right after adopting a newer Raft
/// snapshot that the journal does not hold. A present-but-unreadable combined
/// snapshot fails closed (never overwritten with a partial set). `lean` says
/// that `snap` is control-only, its variables already committed to the var store.
pub fn upsert_multi_snapshot_entry(
    dir: &Path,
    partition: u64,
    covered: u64,
    snap: EngineSnapshot,
    lean: bool,
) -> io::Result<()> {
    // Untouched partitions keep their STORED marks verbatim: only the
    // replaced entry is stamped from the current floor. Re-stamping every entry
    // would let a partition whose adoption published a new floor but failed to
    // write its base certify its unchanged, same-boundary snapshot as that base.
    let (engines, mut marks) = load_multi_snapshot_marked(dir)?.unwrap_or_default();
    let mut entries: Vec<(u64, u64, EngineSnapshot)> = engines
        .into_iter()
        .filter(|(p, _)| *p != partition)
        .map(|(p, (c, engine))| (p, c, engine))
        .collect();
    match floor_stamp(dir, Some(partition), covered)? {
        Some(id) => marks.base_ids.insert(partition, id),
        None => marks.base_ids.remove(&partition),
    };
    marks.control_only.insert(partition, lean);
    entries.push((partition, covered, snap));
    entries.sort_by_key(|e| e.0);
    // Serialized as-is (`control_only`): a stored lean entry keeps its spilled
    // placeholders verbatim (the var store holds the payload), and the adopted
    // snapshot is self-contained, so nothing needs resolving.
    write_multi_snapshot_streaming_based(
        dir,
        decompose_multi_entries(entries, true),
        &marks,
        &mut || Ok(()),
        crate::snapstream::sync_rename_dir,
    )
}

/// Whether recovery must install the var store's variables onto `partition`'s
/// snapshot at `covered` (#4561). `control_only` is what the snapshot records
/// about itself (`None`: written before that was recorded) and `position` how far
/// the var store is committed (`None`: lean snapshots are off).
///
/// Refuses a snapshot whose variables are missing: replay starts at `covered`,
/// so nothing would restore a change the store lost before it. A self-contained
/// snapshot never takes the store's variables, which may be older than its own.
fn snapshot_needs_stored_vars(
    partition: u64,
    covered: u64,
    snap: &EngineSnapshot,
    control_only: Option<bool>,
    position: Option<u64>,
) -> io::Result<bool> {
    let refuse = |what: String| {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "partition {partition}'s snapshot at {covered} omits its instances' variables, \
                 but {what}; refusing to start with missing or old variables (#4561). "
            ) + match position {
                None => "Start with NANOBPMN_LEAN_SNAPSHOT on and the variable store in place.",
                Some(_) => {
                    "Restore the variable store that belongs to this journal, or on a \
                     replicated deployment re-seed this replica from its Raft peers."
                }
            },
        ))
    };
    let mut instances = snap.state.instances.values();
    let control_only = match control_only {
        Some(known) => known,
        // Only a self-contained snapshot holds a variable.
        None => position.is_some() && instances.clone().all(|i| i.variables.is_empty()),
    };
    if !control_only {
        return Ok(false);
    }
    // With no instance in it, the snapshot omits nothing.
    if instances.next().is_none() {
        return Ok(position.is_some());
    }
    match position {
        Some(position) if position >= covered => Ok(true),
        Some(position) => refuse(format!("the variable store is only at {position}")),
        None => refuse("lean snapshots are off or the variable store did not open".into()),
    }
}

/// Loads the combined per-partition snapshot, as a map from global partition id
/// to `(covered_count, snapshot)`.
///
/// `Ok(None)` means ONLY "no combined snapshot file exists". A present-but-
/// incompatible or corrupt file is a FATAL typed error ([`SnapshotLoadError`],
/// surfaced as an [`io::Error`]) — never a silent `None`, never a rewind.
#[cfg(test)]
fn load_multi_snapshot(dir: &Path) -> io::Result<Option<MultiEngines>> {
    Ok(load_multi_snapshot_based(dir)?.map(|(m, _)| m))
}

/// Per-partition `(covered, base_id)` of a combined snapshot (see
/// [`PersistedSnapshot::base_id`]).
#[cfg(test)]
type MultiBases = std::collections::BTreeMap<u64, (u64, Option<u64>)>;

/// A decoded combined snapshot: global partition id -> `(covered, snapshot)`.
type MultiEngines = std::collections::BTreeMap<u64, (u64, EngineSnapshot)>;

/// [`load_multi_snapshot`] plus each entry's `(covered, base_id)`.
#[cfg(test)]
fn load_multi_snapshot_based(dir: &Path) -> io::Result<Option<(MultiEngines, MultiBases)>> {
    Ok(load_multi_snapshot_marked(dir)?.map(|(map, marks)| {
        let bases = map
            .iter()
            .map(|(p, (covered, _))| (*p, (*covered, marks.base_ids.get(p).copied())))
            .collect();
        (map, bases)
    }))
}

/// The events of each partition the combined snapshot in `dir` covers (empty
/// without one), read from its control frames only: a base copy asks while it
/// holds the checkpoint permit, and the instances can be large.
pub fn multi_snapshot_covered(dir: &Path) -> io::Result<std::collections::BTreeMap<u64, u64>> {
    /// A control frame; a chunk frame has no `covered_events`.
    #[derive(serde::Deserialize)]
    struct Frame {
        partition: u64,
        #[serde(default)]
        covered_events: Option<u64>,
    }
    let path = dir.join(MULTI_SNAP_NAME);
    let Some(version) = peek_snapshot_format_version(&path)? else {
        return Ok(Default::default());
    };
    if version < STREAMING_SNAPSHOT_FORMAT_VERSION {
        let loaded = load_multi_snapshot_marked(dir)?;
        return Ok(loaded
            .map(|(map, _)| map.into_iter().map(|(p, (c, _))| (p, c)).collect())
            .unwrap_or_default());
    }
    let mut covered = std::collections::BTreeMap::new();
    // The header line, then every control frame before the first chunk.
    for line in io::BufRead::lines(BufReader::new(File::open(&path)?)).skip(1) {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let frame: Frame = serde_json::from_str(&line)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let Some(c) = frame.covered_events else {
            break;
        };
        covered.insert(frame.partition, c);
    }
    Ok(covered)
}

/// [`load_multi_snapshot`] plus what each entry records about itself.
fn load_multi_snapshot_marked(
    dir: &Path,
) -> io::Result<Option<(MultiEngines, crate::snapstream::MultiMarks)>> {
    load_multi_snapshot_file(&dir.join(MULTI_SNAP_NAME))
}

/// [`load_multi_snapshot_marked`] for recovery: falls back to the preserved
/// copy ([`resolve_checkpoint`]) when `msnapshot.bin` is unusable.
fn recover_multi_snapshot(
    dir: &Path,
    usable: impl Fn(&(MultiEngines, crate::snapstream::MultiMarks)) -> io::Result<bool>,
) -> io::Result<Option<(MultiEngines, crate::snapstream::MultiMarks)>> {
    let current = dir.join(MULTI_SNAP_NAME);
    let previous = crate::snapstream::previous_checkpoint_path(&current);
    resolve_checkpoint(dir, &[current, previous], load_multi_snapshot_file, usable)
}

/// Whether the rebase floor of `partition` can still be met when recovery starts
/// from a snapshot at `loaded`: the snapshot holds it, or the staged base it
/// names is there for [`resume_staged_base`] to publish.
fn floor_reachable(
    dir: &Path,
    partition: u64,
    loaded: Option<(u64, Option<u64>)>,
) -> io::Result<bool> {
    let Some(floor) = read_rebase_floor(dir, Some(partition))? else {
        return Ok(true);
    };
    if loaded.is_some_and(|(covered, id)| floor.satisfied_by(covered, id)) {
        return Ok(true);
    }
    match floor.id {
        Some(id) => dir
            .join(format!("{}{id}", staged_base_prefix(Some(partition))))
            .try_exists(),
        None => Ok(false),
    }
}

/// Reads one combined snapshot file; `None` when it does not exist.
fn load_multi_snapshot_file(
    path: &Path,
) -> io::Result<Option<(MultiEngines, crate::snapstream::MultiMarks)>> {
    // Version dispatch (#1463), mirroring `load_latest_snapshot`: v3 is the
    // chunked per-partition stream; v0/v1/v2 are the monolithic
    // `MultiPersistedSnapshot` JSON (payload shape unchanged, still loads).
    // Only an explicit NotFound is "no snapshot"; any other metadata/open error
    // (EACCES, ELOOP, ...) propagates — never `Path::exists`, which would mask
    // it as absence and route recovery down the no-snapshot replay path.
    let Some(version) = peek_snapshot_format_version(path)? else {
        return Ok(None);
    };
    if version > SNAPSHOT_FORMAT_VERSION {
        return Err(SnapshotLoadError::FormatMismatch {
            found: version,
            supported: SNAPSHOT_FORMAT_VERSION,
        }
        .into());
    }
    if version >= STREAMING_SNAPSHOT_FORMAT_VERSION {
        let (map, marks) = crate::snapstream::read_multi_streaming_snapshot_based(path)
            .map_err(|e| unreadable_stream("streaming multi snapshot", e))?;
        refuse_legacy_event_gateway_races(map.values().map(|(_, s)| s))?;
        refuse_missing_root_completion_evidence(version, map.values().map(|(_, s)| s))?;
        return Ok(Some((map, marks)));
    }
    // Legacy monolithic framing (v0 headerless, v1, v2).
    let bytes = fs::read(path)?;
    let (header, payload) = parse_envelope(&bytes)?;
    check_format_version(&header)?;
    let snap: MultiPersistedSnapshot =
        serde_json::from_slice(payload).map_err(|e| SnapshotLoadError::Corrupt {
            reason: format!("multi-snapshot payload deserialize failed: {e}"),
        })?;
    refuse_legacy_event_gateway_races(snap.entries.iter().map(|e| &e.engine))?;
    refuse_missing_root_completion_evidence(
        header.format_version,
        snap.entries.iter().map(|e| &e.engine),
    )?;
    // This framing predates `control_only`, so it stays unknown.
    let marks = crate::snapstream::MultiMarks {
        base_ids: snap
            .entries
            .iter()
            .filter_map(|e| Some((e.partition, e.base_id?)))
            .collect(),
        ..Default::default()
    };
    Ok(Some((
        snap.entries
            .into_iter()
            .map(|e| (e.partition, (e.covered, e.engine)))
            .collect(),
        marks,
    )))
}

/// Message of the structured per-partition line [`recover_multi`] logs once it
/// has rebuilt an owned partition (#2058): fields `partition`, `snapshot_index`
/// (the combined-snapshot boundary the engine was restored from; `0` for a full
/// replay) and `replayed_entries` (journal tail events replayed on top). The
/// upgrade harness asserts on it to prove a restart went snapshot + journal.
pub const RECOVERED_PARTITION: &str = "journal partition recovered";

/// The outcome of recovering a multi-partition segmented journal directory.
pub struct MultiSegRecovery {
    /// `false` when prior durable state was recovered.
    pub fresh: bool,
    /// The shared seal/boundary state to hand to the shared writer.
    pub shared: Arc<SegShared>,
    /// All surviving events, ascending, spanning global `[first_index, total_events)`.
    pub events: Vec<Event>,
    /// Surviving events paired with the GLOBAL partition that produced each write
    /// (the write tag), in global log order. Drives the sharded read model's
    /// per-partition boot catch-up: shard `p` resumes from the events tagged `p`
    /// past its own persisted `exported_position` (see [`Self::pp_base`]).
    pub tagged: Vec<(u64, Event)>,
    /// Per-partition cumulative event counts BEFORE the first surviving event
    /// (i.e. the counts compacted away), indexed by global partition id. A shard's
    /// persisted `exported_position` minus `pp_base[p]` is how many surviving
    /// tagged events it has already projected.
    pub pp_base: Vec<u64>,
    /// Absolute (global) index of the first surviving event.
    pub first_index: u64,
    /// Absolute (global) count of all events ever durably appended.
    pub total_events: u64,
    /// Rebuilt engine per OWNED partition, keyed by global partition id.
    pub engines: Vec<(u64, Engine)>,
}

/// Recovers (or initialises) the multi-partition segmented journal in `dir` for
/// the partitions in `owned` (global ids). `num_partitions` is the global
/// partition count (sizes the per-partition vectors). Rebuilds each owned
/// partition's engine from the combined snapshot + its surviving tail (or a full
/// replay when there is no snapshot), and returns the shared state plus the
/// surviving events for the caller's global read-model catch-up.
///
/// This is the COLD-start form: every owned partition's engine is being
/// rebuilt, so every owned partition's not-yet-checkpointed spill rows are
/// discarded (see [`recover_multi_scoped`]). An online repair that rebuilds
/// only SOME partitions must call [`recover_multi_scoped`] with just those —
/// otherwise it deletes a healthy sibling's LIVE spilled payloads (#1575).
pub fn recover_multi(
    dir: &Path,
    owned: &[u64],
    num_partitions: usize,
    varstore: Option<&crate::varstore::VarStore>,
) -> io::Result<MultiSegRecovery> {
    recover_multi_scoped(dir, owned, num_partitions, varstore, owned)
}

/// [`recover_multi`] with an explicit pending-spill discard scope
/// (#1487/#1575): recovery discards the not-yet-checkpointed spill rows of
/// `discard_pending_for` only — exactly the partitions whose engines the
/// caller is REPLACING with the rebuilt ones (a pending row is stale once the
/// rebuilt engine holds every variable resident). A partition whose live
/// engine keeps serving must NOT be in the scope: its pending rows are the
/// only copy rehydration reads, so deleting them loses or rolls back its
/// spilled variables.
pub fn recover_multi_scoped(
    dir: &Path,
    owned: &[u64],
    num_partitions: usize,
    varstore: Option<&crate::varstore::VarStore>,
    discard_pending_for: &[u64],
) -> io::Result<MultiSegRecovery> {
    recover_multi_scoped_log_deployed(
        dir,
        owned,
        num_partitions,
        varstore,
        discard_pending_for,
        &[],
    )
}

/// [`recover_multi_scoped`] for a node where the partitions in
/// `log_deployed` fold every deployment from their OWN replicated log (Raft
/// partition 0, #2224/#2229): recovery never installs a deployment copy
/// journaled under a sibling partition into them (#2241). Such a copy is a
/// peer fan-in or failover-leader install that carries only the definitions,
/// never the message-start subscriptions or timer-start arming; installing it
/// into a partition-0 replica whose log lags would make the later logged
/// deploy an idempotent no-op there, so the replica would serve the
/// definition without its start triggers.
pub fn recover_multi_scoped_log_deployed(
    dir: &Path,
    owned: &[u64],
    num_partitions: usize,
    varstore: Option<&crate::varstore::VarStore>,
    discard_pending_for: &[u64],
    log_deployed: &[u64],
) -> io::Result<MultiSegRecovery> {
    let recovery = recover_multi_scoped_unchecked(
        dir,
        owned,
        num_partitions,
        varstore,
        discard_pending_for,
        log_deployed,
    )?;
    refuse_legacy_races_after_replay(recovery.engines.iter().map(|(_, e)| e))?;
    Ok(recovery)
}

/// [`recover_multi_scoped_log_deployed`] without the post-replay legacy-race
/// refusal.
fn recover_multi_scoped_unchecked(
    dir: &Path,
    owned: &[u64],
    num_partitions: usize,
    varstore: Option<&crate::varstore::VarStore>,
    discard_pending_for: &[u64],
    log_deployed: &[u64],
) -> io::Result<MultiSegRecovery> {
    fs::create_dir_all(dir)?;
    let active_path = dir.join(ACTIVE_NAME);
    let sealed_files = list_sealed(dir)?;

    // Read every surviving sealed segment in order, tracking global indices.
    // Only the contiguous run up to the active segment counts
    // ([`warn_journal_gap`]); `run` is its first segment. Older segments stay
    // registered, without counts, so compaction removes them.
    let mut run = 0;
    let mut sealed: Vec<SealedSeg> = Vec::with_capacity(sealed_files.len());
    // The run's events with their write-partition tag, in global log order.
    let mut tagged: Vec<(u64, Event)> = Vec::new();
    let mut cursor = sealed_files.first().map_or(0, |(s, _)| *s);
    for (start, path) in &sealed_files {
        let seg_events = read_segment_events_tagged_with(path, num_partitions, TailPolicy::Strict)?;
        if *start != cursor {
            warn_journal_gap(cursor, *start);
            tagged.clear();
            run = sealed.len();
        }
        cursor = start + seg_events.len() as u64;
        sealed.push(SealedSeg {
            start: *start,
            end: cursor,
            path: path.clone(),
            per_partition_end: Vec::new(),
        });
        tagged.extend(seg_events);
    }

    // The active segment begins where the last sealed segment ended; with none,
    // fall back to the persisted head (every sealed segment compacted), else 0.
    let head = read_head(&dir.join(HEAD_NAME))?.unwrap_or(0);
    let active_start = if sealed.is_empty() {
        head
    } else if head > cursor {
        // The segments just before the active one are gone.
        warn_journal_gap(cursor, head);
        tagged.clear();
        run = sealed.len();
        head
    } else {
        cursor
    };

    // `base_p`: per-partition cumulative counts BEFORE the first event of the
    // run (i.e. the count compacted away): the sidecar of its first sealed
    // segment, or the per-partition head when it has none. Only these saved
    // counts are needed, so only they are checked: an older segment may have
    // lost its own to an interrupted compaction.
    let first_index = sealed.get(run).map_or(active_start, |seg| seg.start);
    let saved = if run < sealed.len() {
        read_pp_meta(&dir.join(pp_meta_name(first_index)))?
    } else {
        read_pphead(&dir.join(PPHEAD_NAME))?
    };
    let pp_base = partition_counts_at(saved, num_partitions, first_index)?;

    // Count on from there through the run's segments, keyed by each write's
    // GLOBAL partition TAG. Demultiplexing by the persisted write tag — not the
    // event's key partition — is what lets a clustered node route its durable
    // replicated `ProcessDeployed` (written under its first-owned partition but
    // keyed to the deployment partition) back to the partition that produced it.
    let mut pp_running = pp_base.clone();
    let mut run_events = tagged.iter();
    for seg in sealed.iter_mut().skip(run) {
        for (tag, _) in run_events.by_ref().take((seg.end - seg.start) as usize) {
            let p = (*tag as usize).min(num_partitions.saturating_sub(1));
            if p < pp_running.len() {
                pp_running[p] += 1;
            }
        }
        seg.per_partition_end.clone_from(&pp_running);
    }
    let per_partition_active_start = pp_running;

    let active_events = read_segment_events_tagged(&active_path, num_partitions)?;
    let total_events = active_start + active_events.len() as u64;
    // Per-partition totals = active start + active-segment per-partition counts.
    let mut per_partition_total = per_partition_active_start.clone();
    for (tag, _) in &active_events {
        let p = (*tag as usize).min(num_partitions.saturating_sub(1));
        if p < per_partition_total.len() {
            per_partition_total[p] += 1;
        }
    }
    tagged.extend(active_events);

    // `events` (untagged, global order) drives the caller's read-model catch-up.
    let events: Vec<Event> = tagged.iter().map(|(_, e)| e.clone()).collect();

    // Replicated deployment broadcast set (every `Event::is_deployment` kind —
    // process, DRG, decision, form, generic resource; #1500): a durable deployment copy whose
    // write tag differs from its key partition (a clustered peer journaled it
    // under its first-owned partition, keyed to the deployment partition). It is
    // partition-agnostic, so every owned partition OTHER than the one that
    // produced it needs it installed. Applied version-guarded on recovery so an
    // older surviving copy never regresses a newer snapshot-held definition. In
    // single-node mode a deployment's tag equals its key partition, so this set
    // is empty and nothing is broadcast.
    let broadcast: Vec<(u64, Event)> = recovery_broadcast_set(tagged.iter(), num_partitions);

    // Load the combined snapshot, or fall into the #1071 replay-migrator when it
    // is present but unreadable (incompatible format version, or a payload that no
    // longer deserializes). Migration rebuilds EVERY owned partition from a
    // from-scratch replay of the full history (cold archive + surviving tail),
    // demuxed by write tag — never a rewind — and fail-closes when the history
    // cannot fully reconstruct (a pruned gap, or an unreadable event frame).
    let mut combined = None;
    // The full tagged history for a migration replay (cold-archived prefix +
    // surviving tail), populated only when we fall into the migrator below.
    let mut cold_tagged: Vec<(u64, Event)> = Vec::new();
    // Set when `migrate` is: which path and why, for the #3394 progress lines.
    let mut migrate_kind = "";
    let mut migrate_reason = String::new();
    // The retained cold prefix for the settlement backfill, each event with
    // its GLOBAL journal index (so each partition can apply its own backfill
    // floor). Populated only on the snapshot branch.
    let mut cold_backfill: Vec<(u64, (u64, Event))> = Vec::new();
    sweep_unique_tmp(dir);
    let base_of = |loaded: &io::Result<Option<(MultiEngines, crate::snapstream::MultiMarks)>>,
                   p: u64| {
        let (map, marks) = loaded.as_ref().ok()?.as_ref()?;
        Some((map.get(&p)?.0, marks.base_ids.get(&p).copied()))
    };
    let mut loaded = surface_read_failure(recover_multi_snapshot(dir, |(map, marks)| {
        for &p in owned {
            let entry = map.get(&p);
            let at = entry.map(|(covered, _)| (*covered, marks.base_ids.get(&p).copied()));
            if !floor_reachable(dir, p, at)? {
                return Ok(false);
            }
            // The journal must hold every event after the entry.
            let base = pp_base.get(p as usize).copied().unwrap_or(0);
            let total = per_partition_total.get(p as usize).copied();
            let covered = at.map_or(0, |(covered, _)| covered);
            if covered < base || total.is_some_and(|t| covered > t) {
                return Ok(false);
            }
            let Some((_, snap)) = entry else { continue };
            let position = varstore
                .map(|vs| vs.position(p))
                .transpose()
                .map_err(io::Error::other)?;
            let mark = marks.control_only.get(&p).copied();
            if let Err(e) = snapshot_needs_stored_vars(p, covered, snap, mark, position) {
                tracing::warn!("{e}");
                return Ok(false);
            }
        }
        Ok(true)
    }))?;
    for &p in owned {
        let found = base_of(&loaded, p);
        if resume_staged_base(dir, Some(p), found, varstore)? {
            loaded = surface_read_failure(load_multi_snapshot_marked(dir))?;
        }
    }
    // #2003, #4610: an unmigratable typed load error (a legacy event-gateway
    // race) carries operator guidance; surface it BEFORE the rebase floor, whose
    // generic "re-seed" error would otherwise mask it.
    let loaded = match loaded {
        Err(e) if !is_migratable_snapshot_error(&e) => return Err(e),
        other => other,
    };
    for &p in owned {
        enforce_rebase_floor(dir, Some(p), base_of(&loaded, p))?;
    }
    // The partitions whose snapshot takes its variables from the var store.
    let mut vars_from_store = std::collections::BTreeSet::new();
    if let Ok(Some((map, marks))) = &loaded {
        for &p in owned {
            let Some((covered, snap)) = map.get(&p) else {
                continue;
            };
            let position = varstore
                .map(|vs| vs.position(p))
                .transpose()
                .map_err(io::Error::other)?;
            let mark = marks.control_only.get(&p).copied();
            if snapshot_needs_stored_vars(p, *covered, snap, mark, position)? {
                vars_from_store.insert(p);
            }
        }
    }
    let loaded = loaded.map(|o| o.map(|(m, _)| m));
    let migrate = match loaded {
        Ok(Some(c)) => {
            combined = Some(c);
            // #1608 review: the retained cold prefix feeds the best-effort
            // loss-settlement backfill below (never a replay input on this
            // branch). Unreadable → nothing to backfill (residual window).
            // Read unfenced: each partition applies its own backfill floor
            // below (the floor is per partition, the archive is shared).
            cold_backfill = cold_retained_run(
                dir,
                |path| parse_cold_file_tagged(path, num_partitions),
                |(_, e): &(u64, Event)| e.is_loss_lifecycle(),
            );
            false
        }
        // No combined snapshot. If the journal still starts at index 0 the
        // surviving tail IS the whole history. But if compaction advanced
        // `first_index` above 0, replaying only each partition's surviving tail
        // would silently drop `[0, first_index)` and rewind (#1065): reconstruct
        // from the cold archive + tail through the same fail-closed gate as an
        // unreadable snapshot.
        Ok(None) if first_index == 0 => false,
        Ok(None) => {
            crate::migration_progress::announce_preparation(
                "cold-archive reconstruction",
                &format!("no multi snapshot but the journal starts at {first_index}"),
            );
            match full_cold_prefix_tagged(
                dir,
                num_partitions,
                first_index,
                total_events,
                tagged.len(),
            )? {
                Some(cold) => {
                    cold_tagged = cold;
                    migrate_kind = "cold-archive reconstruction";
                    migrate_reason = format!(
                        "no multi snapshot but the journal starts at {first_index}; replaying \
                         the cold archive + surviving tail"
                    );
                    true
                }
                // A pruned gap: fail closed rather than replaying only the tail
                // and rewinding (#1065 / #1066).
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "no multi snapshot and the cold archive cannot reconstruct \
                         [0, first_index): refusing to replay only the surviving tail \
                         (would rewind)",
                    ));
                }
            }
        }
        Err(e) => {
            if !is_migratable_snapshot_error(&e) {
                return Err(e);
            }
            crate::migration_progress::announce_preparation(
                "snapshot-format migration",
                &format!("multi snapshot unreadable ({e})"),
            );
            match full_cold_prefix_tagged(
                dir,
                num_partitions,
                first_index,
                total_events,
                tagged.len(),
            )? {
                Some(cold) => {
                    cold_tagged = cold;
                    migrate_kind = "snapshot-format migration";
                    migrate_reason = format!("multi snapshot unreadable ({e})");
                    true
                }
                // A pruned gap (or unreadable frame): fail closed with the
                // original typed snapshot error.
                None => return Err(e),
            }
        }
    };

    // When migrating, the replicated-deployment broadcast set must also consider
    // the cold-archived prefix (a cross-partition deployment event may have been
    // compacted out of the hot tail).
    let broadcast: Vec<(u64, Event)> = if migrate {
        recovery_broadcast_set(cold_tagged.iter().chain(tagged.iter()), num_partitions)
    } else {
        broadcast
    };

    let fresh = total_events == 0 && combined.is_none() && !migrate;

    // A compacted journal (`first_index > 0`) has had its event prefix deleted;
    // with no loadable multi-snapshot, replaying just the surviving tail would
    // rewind the partition key generators and silently drop compacted state —
    // refuse instead (see issue #1065). Skipped while `migrate` is set: migration
    // legitimately runs with `combined == None`, reconstructing the compacted
    // prefix from the cold archive (already validated by `full_cold_prefix_tagged`
    // to cover `[0, first_index)`), so it is not a truncated-tail replay.
    if !migrate && combined.is_none() && first_index > 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "multi-partition journal is compacted (first surviving event index \
                 {first_index}) but no loadable snapshot is present; refusing to recover from \
                 a truncated tail, which would rewind the partition key generators and drop \
                 compacted state. See issue #1065."
            ),
        ));
    }

    // Per-partition compaction invariant, enforced defensively on the read path:
    // a partition whose prefix was compacted (`pp_base[p] > 0`) can only be
    // rebuilt if its snapshot entry actually covers the compaction floor
    // (`covered >= pp_base[p]`). A *missing* entry (the `None` arm would do a
    // truncated full replay) or a *stale* one (`covered < pp_base[p]`, whose
    // `saturating_sub` clamps `skip` to 0) would replay only that shard's
    // surviving tail across the compacted `[covered, pp_base[p])` gap — rewinding
    // its key generator and dropping compacted state, the same defect class as
    // #1065. Refuse loud instead. (This mirrors the
    // compaction rule "a segment is deletable only once every partition's
    // snapshot covers `per_partition_end[p]`".) Skipped while `migrate` is set:
    // migration rebuilds every owned partition from its FULL tagged history (cold
    // prefix + surviving tail), so no partition is replayed across a compacted gap.
    for &p in owned {
        if migrate {
            break;
        }
        let base_p = pp_base.get(p as usize).copied().unwrap_or(0);
        if base_p == 0 {
            continue;
        }
        let covered = combined.as_ref().and_then(|m| m.get(&p)).map(|(c, _)| *c);
        if covered.is_none_or(|c| c < base_p) {
            let detail = match covered {
                Some(c) => format!("its loadable snapshot entry only covers up to {c}"),
                None => "no loadable snapshot entry is present for it".to_string(),
            };
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "multi-partition journal partition {p} is compacted (first surviving index \
                     {base_p}) but {detail}; refusing to recover from a truncated tail, which \
                     would rewind that partition's key generator and drop compacted state. See \
                     issue #1065."
                ),
            ));
        }
    }

    // Rebuild each owned partition's engine: snapshot + its surviving tail, or a
    // full replay of its surviving events when there is no snapshot for it. Demux
    // by the write TAG (not the key partition). Then install any replicated
    // deployment broadcast produced under a DIFFERENT partition.
    //
    // Lean-snapshot recovery: when a `varstore` is supplied the combined snapshot
    // is control-only (no variable payloads), so the authoritative durable store
    // holds every live instance's variables as of the snapshot boundary. Load
    // them once and install them onto each from-snapshot engine *before* replaying
    // its tail, so the tail's variable merges/creates apply on the correct base
    // (installing after the tail would regress instances the tail updated). The
    // full-replay branch needs no install — it reconstructs variables from the
    // surviving `ProcessInstanceCreated`/`VariablesUpdated` events directly.
    //
    // Migration branch: rebuild the partition from a from-scratch replay of its
    // FULL tagged history (cold prefix + surviving tail), ignoring the unreadable
    // snapshot — same reconstruction as an unsnapshotted partition, but over the
    // complete history rather than only the tail.
    let stored_vars = varstore.map(|vs| vs.load_all());
    // Pending (not-yet-checkpointed) spill rows are never recovery input
    // (#1487): one may carry the effect of a torn, re-applied frame. The engines
    // rebuilt below hold every owned instance's variables resident, so drop the
    // rebuilt partitions' rows before they could be promoted by a later
    // checkpoint. The scope is the caller's: a cold boot rebuilds (and discards
    // for) every owned partition, while an online repair discards ONLY for the
    // partitions whose engines it actually swaps in — discarding a healthy
    // sibling's rows would delete its live spilled payloads (#1575 review).
    if let Some(vs) = varstore {
        vs.discard_pending(discard_pending_for)
            .map_err(io::Error::other)?;
    }
    let mut partition_progress: Vec<MigrationProgress> = Vec::new();
    let engines: Vec<(u64, Engine)> = owned
        .iter()
        .map(|&p| {
            let p_events: Vec<Event> = tagged
                .iter()
                .filter(|(tag, _)| *tag == p)
                .map(|(_, e)| e.clone())
                .collect();
            let base_p = pp_base.get(p as usize).copied().unwrap_or(0);
            // (snapshot boundary the engine was rebuilt from, tail events replayed
            // on top of it) — logged below as the observable recovery shape.
            let shape: (u64, usize);
            let mut engine = if migrate {
                let p_full: Vec<Event> = cold_tagged
                    .iter()
                    .chain(tagged.iter())
                    .filter(|(tag, _)| *tag == p)
                    .map(|(_, e)| e.clone())
                    .collect();
                verify_replayed_chain(None, &p_full, crate::digest::Coverage::Complete)?;
                shape = (0, p_full.len());
                let mut progress = MigrationProgress::start(
                    migrate_kind,
                    &migrate_reason,
                    Some(p),
                    p_full.len() as u64,
                );
                let engine =
                    Engine::replay_partition(p, p_full.into_iter().inspect(|_| progress.observe()));
                partition_progress.push(progress);
                engine
            } else {
                match combined.as_ref().and_then(|m| m.get(&p)) {
                    Some((covered, snap)) => {
                        let mut engine = Engine::from_snapshot(snap.clone());
                        // #1608 review: best-effort settlement backfill from the
                        // retained covered prefix (see the single-partition path).
                        let skip_b = (covered.saturating_sub(base_p) as usize).min(p_events.len());
                        // Never fold this partition's history below its
                        // backfill floor (a diverged pre-recovery prefix).
                        let floor = read_backfill_floor(dir, Some(p));
                        let hot_prefix = (first_index..)
                            .zip(tagged.iter())
                            .filter(|(_, (tag, _))| *tag == p)
                            .take(skip_b)
                            .filter(|(i, _)| *i >= floor)
                            .map(|(_, (_, e))| e);
                        engine.backfill_settled_orphan_episodes(
                            cold_backfill
                                .iter()
                                .filter(|(i, (tag, _))| *tag == p && *i >= floor)
                                .map(|(_, (_, e))| e)
                                .chain(hot_prefix),
                        );
                        if let Some(all) = stored_vars.as_ref()
                            && vars_from_store.contains(&p)
                        {
                            for (key, vars) in all {
                                if partition_of(*key) == p {
                                    engine.install_variables(*key, vars.clone());
                                }
                            }
                        }
                        let skip = covered.saturating_sub(base_p) as usize;
                        shape = (*covered, p_events.len().saturating_sub(skip));
                        if skip < p_events.len() {
                            let seed = engine
                                .raft_applied()
                                .map(|(_, st)| crate::digest::try_chain_of_raft_state(st))
                                .transpose()
                                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
                                .flatten();
                            verify_replayed_chain(
                                seed,
                                &p_events[skip..],
                                crate::digest::Coverage::Window,
                            )?;
                            engine.apply_replayed_events(p_events[skip..].iter().cloned());
                        }
                        engine
                    }
                    None => {
                        // `base_p == 0`: `p_events` is the partition's COMPLETE history.
                        verify_replayed_chain(None, &p_events, crate::digest::Coverage::Complete)?;
                        shape = (0, p_events.len());
                        Engine::replay_partition(p, p_events)
                    }
                }
            };
            tracing::info!(
                partition = p,
                snapshot_index = shape.0,
                replayed_entries = shape.1,
                "{RECOVERED_PARTITION}"
            );
            // Install partition-agnostic replicated deployments produced under
            // another partition (skips those this partition already replayed as
            // its own tagged events). Version-guarded so it is monotonic.
            // A partition that folds deployments only from its own replicated
            // log never takes a sibling's copy (#2241).
            let broadcast_for_p: Vec<Event> = if log_deployed.contains(&p) {
                Vec::new()
            } else {
                broadcast
                    .iter()
                    .filter(|(tag, _)| *tag != p)
                    .map(|(_, e)| e.clone())
                    .collect()
            };
            if !broadcast_for_p.is_empty() {
                engine.install_deployment_if_newer(&broadcast_for_p);
            }
            Ok((p, engine))
        })
        .collect::<io::Result<_>>()?;

    // Persist the migrated engines as a fresh new-format combined snapshot (each
    // partition covering its full per-partition history), then prune the cold
    // archive up to it. Best-effort: a write failure just means the next boot
    // migrates again.
    //
    // Only in the NON-lean path. A lean (var-store-backed) deployment publishes
    // a control-only snapshot after committing its variables to the store.
    // Rather than reach into the engine to also rewrite the store, we leave the
    // incompatible snapshot in place (this boot already returns the correctly
    // migrated engines) and let the normal maintenance loop write the next
    // in-format lean snapshot + prune — idempotent, and the cold archive stays
    // bounded via that same loop. The migration simply re-runs on any crash-boot
    // before then, which is safe because we did not prune.
    let mut snapshot_outcome = SnapshotOutcome::Deferred;
    if migrate && varstore.is_none() {
        let entries: Vec<(u64, u64, EngineSnapshot)> = engines
            .iter()
            .map(|(p, eng)| {
                let covered = per_partition_total.get(*p as usize).copied().unwrap_or(0);
                (*p, covered, eng.snapshot())
            })
            .collect();
        if let Err(we) = write_multi_snapshot(dir, entries) {
            tracing::warn!("post-migration multi snapshot write failed: {we}");
            snapshot_outcome = SnapshotOutcome::WriteFailed;
        } else {
            prune_cold_archive(dir, total_events);
            snapshot_outcome = SnapshotOutcome::Written;
        }
    }
    for progress in partition_progress {
        progress.finish(snapshot_outcome);
    }

    let shared = Arc::new(SegShared {
        dir: dir.to_path_buf(),
        active_path,
        total_events: AtomicU64::new(total_events),
        active_start: AtomicU64::new(active_start),
        sealed: Mutex::new(sealed),
        segment_bytes: segment_bytes_from_env(),
        per_partition_total: per_partition_total
            .into_iter()
            .map(AtomicU64::new)
            .collect(),
        per_partition_active_start: per_partition_active_start
            .into_iter()
            .map(AtomicU64::new)
            .collect(),
        compress: journal_compress_from_env(),
        checkpoint_gate: Arc::default(),
        chunk_cursor: Mutex::default(),
        write_gate: WriteGate::default(),
    });

    Ok(MultiSegRecovery {
        fresh,
        shared,
        events,
        tagged,
        pp_base,
        first_index,
        total_events,
        engines,
    })
}

/// Deletes every sealed segment that BOTH the read model and every partition's
/// snapshot no longer need: for every partition `p`, `exported[p] >=
/// seg.per_partition_end[p]` (that partition's read-model shard has projected all
/// of the segment's events — each shard consumes only its partition's events, in
/// log order) AND `covered[p] >= seg.per_partition_end[p]` (each partition's
/// snapshot subsumes its events in the segment). Both `exported` and `covered`
/// are indexed by global partition id (0 for partitions that never advanced).
///
/// The per-partition export gate replaces the earlier single global
/// `exported_position` scalar: with a sharded read model (one exporter thread +
/// store per partition) the shards advance independently, so a global sum could
/// pass while a lagging shard still needs a segment's events — deleting it would
/// lose data on that shard's boot re-projection.
///
/// Removes each segment's per-partition sidecar with it. Returns the count removed.
pub fn compact_multi(shared: &SegShared, covered: &[u64], exported: &[u64]) -> usize {
    // Archive the covered prefix into the cold store instead of hard-deleting
    // it (same rolling-window retention as the single-partition `compact`), so
    // a snapshot-format migration can still replay it; a segment is removed
    // only after its events are durably in the cold store.
    compact_prefix_with(
        shared,
        |seg| {
            let export_ok = seg
                .per_partition_end
                .iter()
                .enumerate()
                .all(|(p, end)| exported.get(p).copied().unwrap_or(0) >= *end);
            let snap_ok = seg.per_partition_end.len() <= covered.len()
                && seg
                    .per_partition_end
                    .iter()
                    .enumerate()
                    .all(|(p, end)| covered.get(p).copied().unwrap_or(0) >= *end);
            export_ok && snap_ok
        },
        |seg| archive_cold_segment(&shared.dir, &seg.path, seg.start, seg.end),
    )
}

/// How a boot read-model catch-up must treat one shard, given its persisted
/// `exported_position` relative to the surviving journal window
/// `[floor, floor + surviving)`. `floor` is the shard's compaction boundary:
/// `SegRecovery::first_index` for the single-partition path, `pp_base[p]` for a
/// per-partition shard. Everything below `floor` has been compacted out of the
/// journal (folded into the engine snapshot) and no longer exists to replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUpPlan {
    /// The store sits inside the surviving window: resume projection by skipping
    /// the `skip` surviving events it has already projected, then project the rest.
    Resume { skip: usize },
    /// The store is *ahead* of the surviving log (a truncated/corrupt journal):
    /// reset it and rebuild from whatever survives.
    RebuildFromSurviving,
    /// The store sits *below* the compaction floor: the `missing` events in
    /// `[exported, floor)` it still needs were compacted out of the journal and
    /// cannot be replayed. Resuming would silently drop them — this is the
    /// data-loss failure mode of issue #600 and must never be handled silently.
    CompactedGap { missing: u64 },
}

/// Classifies a read-model shard's catch-up situation. Pure and total so the
/// three boot catch-up sites share one canonical decision (no drift), and the
/// compaction-gap detection is unit-testable in isolation.
///
/// In normal operation `exported >= floor` always holds — compaction is gated on
/// the exporter watermark, so the journal never discards events the read model
/// has not projected. `exported < floor` therefore only arises when the read
/// model was independently wiped or reset (a schema-fingerprint change across a
/// binary upgrade, an unreadable `read-model.sqlite`, or [`ReadStore::reset`])
/// while the journal had already been compacted.
pub fn plan_catch_up(exported: u64, floor: u64, surviving: u64) -> CatchUpPlan {
    if exported < floor {
        CatchUpPlan::CompactedGap {
            missing: floor - exported,
        }
    } else if exported > floor.saturating_add(surviving) {
        CatchUpPlan::RebuildFromSurviving
    } else {
        CatchUpPlan::Resume {
            skip: (exported - floor) as usize,
        }
    }
}

/// Catches one read-model shard up from the LEGACY single-file journal
/// (`NANOBPMN_JOURNAL_SEGMENTED=0`), given the full event log and the engine
/// `state` already rebuilt from it.
///
/// Mirrors [`catch_up_shard`]'s `Resume` path so both single-partition boot
/// paths share one backfill rule: a store migrated from an older schema first
/// backfills its pending projections (`event_waits`,
/// `message_start_subscriptions`) from `state`, THEN replays the unexported
/// tail. A store ahead of the log (truncated/corrupt journal) is reset and
/// rebuilt from scratch. Returns whether a backfill ran.
pub fn catch_up_shard_legacy(
    shard: &crate::readstore::ReadStore,
    events: &[Event],
    state: &nanobpmn_engine_core::State,
    route: TailRoute,
) -> rusqlite::Result<LegacyCatchUp> {
    let journal: Vec<&Event> = events.iter().collect();
    shard.settle_interrupted_rewind(0, &journal)?;
    let mut pos = shard.exported_position();
    if pos > events.len() {
        // #4534 review: with `Redeliver` nothing is replayed into this shard.
        match route {
            TailRoute::Local => shard.rewind_to_journal(0, &journal)?,
            TailRoute::Redeliver => shard.reset()?,
        }
        pos = 0;
    } else if pos == 0 && route == TailRoute::Local {
        // #4534 review: as in [`catch_up_shard`]'s `Resume`.
        shard.retract_replayed_history(events)?;
    }
    if shard.backfill_retained_definition_versions(state)? {
        log_definition_versions_backfill();
    }
    if shard.backfill_sequence_flows(0, events)? {
        log_sequence_flows_backfill();
    }
    let backfilled = shard.backfill_pending_event_waits(state)?;
    if backfilled {
        tracing::info!(
            "backfilled pending read-model projections from the engine state \
             after the read-model schema upgrade (legacy journal)"
        );
    }
    let mut redeliver = Vec::new();
    if pos < events.len() {
        let refs: Vec<&Event> = events[pos..].iter().collect();
        redeliver = route_tail(shard, &refs, route)?;
    }
    // #2278: only once the tail `state` reflects has replayed.
    reconcile_deletions_after_tail(shard, state, route, &redeliver)?;
    Ok(LegacyCatchUp {
        backfilled,
        redeliver,
    })
}

/// Logs the one-time taken-flow backfill of an upgraded read model (#3241).
fn log_sequence_flows_backfill() {
    tracing::info!(
        "backfilled taken sequence flows from the surviving journal after the \
         read-model schema upgrade (flows below the compaction floor stay unknown)"
    );
}

/// Where boot catch-up sends the unexported journal tail (#2634).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TailRoute {
    /// Project the tail into the local shard (`sqlite` / `tee` exporter modes,
    /// where the local shard is the authoritative projection).
    Local,
    /// Hand the tail back to the caller to re-ship through the configured
    /// projection sink (`remote` exporter mode): the local shard is only the
    /// compaction watermark, the tail above it was never acknowledged by the
    /// remote target, so it must be redelivered (at-least-once), not projected
    /// locally. The watermark then advances only on the remote ack.
    Redeliver,
}

/// Result of [`catch_up_shard_legacy`].
#[derive(Debug, Default)]
pub struct LegacyCatchUp {
    /// Whether a pending-projection backfill ran.
    pub backfilled: bool,
    /// The tail to re-ship through the projection sink ([`TailRoute::Redeliver`]
    /// only; always empty for [`TailRoute::Local`]).
    pub redeliver: Vec<Event>,
}

/// Whether boot catch-up must leave `tail` to the exporter's exporting-phase
/// gate (#3276) instead of projecting it directly.
fn tail_is_phase_gated(shard: &crate::readstore::ReadStore, tail: &[&Event]) -> bool {
    shard.exporting_state().0 == nanobpmn_engine_core::ExportingPhase::Paused
        || tail
            .iter()
            .any(|e| matches!(e, Event::ExportingPhaseSet { .. }))
}

/// Reconciles the engine's deletions (#2278) once the tail `state` reflects
/// has replayed. A local tail [`route_tail`] handed to the exporting-phase
/// gate has NOT replayed yet (the gate may hold a suffix of it behind a hard
/// pause), so the reconcile is deferred to the sink's `boot_redelivered`,
/// which the exporter calls only once the whole boot tail, held suffix
/// included, was delivered (#3448).
fn reconcile_deletions_after_tail(
    shard: &crate::readstore::ReadStore,
    state: &nanobpmn_engine_core::State,
    route: TailRoute,
    routed: &[Event],
) -> rusqlite::Result<()> {
    if route == TailRoute::Local && !routed.is_empty() {
        shard.defer_engine_deletions(state)?;
    } else {
        shard.reconcile_engine_deletions(state)?;
    }
    Ok(())
}

/// The single canonical routing of a `Resume` tail: project locally, or return
/// an owned copy for redelivery through the sink.
fn route_tail(
    shard: &crate::readstore::ReadStore,
    tail: &[&Event],
    route: TailRoute,
) -> rusqlite::Result<Vec<Event>> {
    match route {
        // #3276: a tail the exporting phase may gate — the shard is paused, or
        // the tail crosses a phase change — is handed to the exporter thread,
        // whose gate holds everything after a hard pause, never projected at
        // boot behind the pause's back.
        TailRoute::Local if tail_is_phase_gated(shard, tail) => {
            Ok(tail.iter().map(|e| (*e).clone()).collect())
        }
        TailRoute::Local => {
            shard.export(tail)?;
            Ok(Vec::new())
        }
        TailRoute::Redeliver => Ok(tail.iter().map(|e| (*e).clone()).collect()),
    }
}

/// Catches one read-model shard up from a segmented recovery, using the single
/// canonical [`plan_catch_up`] decision. `surviving` are this shard's surviving
/// events (log-ordered, spanning `[floor, floor + surviving.len())`).
///
/// `reseed_state` is this shard's authoritative engine [`State`] as rebuilt for
/// boot (snapshot + surviving tail). When a [`CatchUpPlan::CompactedGap`] is hit —
/// the read model has been wiped/reset (e.g. a schema-fingerprint change across a
/// binary upgrade, or an unreadable `read-model.sqlite`) below the journal
/// compaction floor, so the events that would replay into it are gone — the shard
/// is REPROJECTED from that engine state instead of aborting (issue #732). The
/// compaction invariant guarantees the snapshot covers everything below the floor,
/// so every operationally-live entity is recovered losslessly; only terminal audit
/// history the engine already evicted (which only ever lived in the read model) is
/// not restored. This is logged loudly.
///
/// If no engine state is available (`reseed_state` is `None`), the historical
/// behaviour applies: abort with a panic, unless `NANOBPMN_READ_MODEL_LOSSY_REBUILD=1`
/// opts into a lossy rebuild from the (possibly empty) surviving tail — see #600.
pub fn catch_up_shard(
    shard: &crate::readstore::ReadStore,
    floor: u64,
    surviving: &[&Event],
    reseed_state: Option<&nanobpmn_engine_core::State>,
    route: TailRoute,
) -> rusqlite::Result<Vec<Event>> {
    shard.settle_interrupted_rewind(floor, surviving)?;
    prepare_split_catch_up(shard, floor, surviving)?;
    if shard.split_rebuilding()? {
        return rebuild_split_shard(shard, floor, surviving, reseed_state, route);
    }
    let mut redeliver = Vec::new();
    let exported = shard.exported_position() as u64;
    match plan_catch_up(exported, floor, surviving.len() as u64) {
        CatchUpPlan::Resume { skip } => {
            // #4534 review: a store reset by an incompatible schema replays
            // the journal from its start into an archive that may be ahead of
            // it, as [`rebuild_from_surviving_tail`] does.
            if exported == 0 && route == TailRoute::Local {
                shard.retract_replayed_history(surviving.iter().copied())?;
                mark_undated_replay(shard, surviving)?;
            }
            // A store migrated from before `event_waits` (schema v9) has no rows
            // for waits armed before the upgrade: backfill them from the engine
            // snapshot BEFORE replaying the tail it already reflects (a replayed
            // `*Created` is then a no-op and a replayed settle deletes the row).
            if let Some(state) = reseed_state
                && shard.backfill_retained_definition_versions(state)?
            {
                log_definition_versions_backfill();
            }
            if let Some(state) = reseed_state
                && shard.backfill_pending_event_waits(state)?
            {
                tracing::info!(
                    "backfilled open timer/signal/conditional waits from the engine snapshot \
                     after the read-model schema upgrade"
                );
            }
            // #3241: a store upgraded from before `sequence_flows_taken`
            // backfills its taken flows from the surviving journal (the tail
            // replay below then retracts any instance it deletes).
            if shard.backfill_sequence_flows(floor, surviving.iter().copied())? {
                log_sequence_flows_backfill();
            }
            if skip < surviving.len() {
                redeliver = route_tail(shard, &surviving[skip..], route)?;
            }
            // #2278: reconcile the engine's deletions only after the tail the
            // snapshot reflects has replayed (an earlier removal could drop a
            // row a replayed event still reads, e.g. a migration target).
            if let Some(state) = reseed_state {
                reconcile_deletions_after_tail(shard, state, route, &redeliver)?;
            }
        }
        CatchUpPlan::RebuildFromSurviving => {
            // #2291 review: with a compacted prefix the surviving tail alone
            // misses every instance created below the floor. Reproject from the
            // engine snapshot when one is available, so the read model (and the
            // correlation GC's absence proof) stays complete.
            match reseed_state {
                Some(state) if floor > 0 => {
                    let total = floor.saturating_add(surviving.len() as u64);
                    reseed_from_engine_state(shard, total, state, surviving)?;
                }
                _ => rebuild_from_surviving_tail(
                    shard,
                    floor,
                    surviving,
                    "rebuild read model from surviving journal tail",
                )?,
            }
        }
        CatchUpPlan::CompactedGap { missing } => {
            if let Some(state) = reseed_state {
                let total = floor.saturating_add(surviving.len() as u64);
                tracing::warn!(
                    exported,
                    floor,
                    missing,
                    total,
                    "read model sits below the journal compaction floor (wiped or reset while \
                     the journal was compacted): {missing} events were compacted out of the \
                     journal and cannot be replayed. Reprojecting the read model from the \
                     authoritative engine snapshot instead (issue #732) — all live process \
                     instances, jobs, incidents, user tasks, variables, subscriptions and \
                     definitions are recovered. Terminal/completed audit history that predates \
                     this boot is then restored from the durable terminal-audit archive where \
                     available (issue #831); any history never written to the archive (e.g. \
                     completed before the archive existed) is NOT restored."
                );
                reseed_from_engine_state(shard, total, state, surviving)?;
            } else if read_model_lossy_rebuild_enabled() {
                tracing::error!(
                    exported,
                    floor,
                    missing,
                    "read model sits below the journal compaction floor (wiped or reset while \
                     the journal was compacted): {missing} events were compacted out of the \
                     journal and cannot be replayed. No engine snapshot is available to \
                     reproject from and NANOBPMN_READ_MODEL_LOSSY_REBUILD is set — rebuilding \
                     from the surviving journal tail and PERMANENTLY DROPPING the compacted \
                     history."
                );
                rebuild_from_surviving_tail(
                    shard,
                    floor,
                    surviving,
                    "lossy rebuild read model from surviving journal tail",
                )?;
            } else {
                panic!(
                    "read model at exported_position={exported} is below the journal compaction \
                     floor={floor}: {missing} events were compacted out of the journal (folded \
                     into the engine snapshot) and can no longer be replayed to rebuild the read \
                     model, and no engine snapshot was available to reproject from. This happens \
                     when the read model is wiped or reset — e.g. a schema-fingerprint change \
                     across a binary upgrade, or an unreadable read-model.sqlite — while the \
                     segmented journal has already been compacted. Proceeding would SILENTLY lose \
                     every pre-compaction process instance. Restore the read model \
                     (read-model.sqlite) from a backup, or set NANOBPMN_READ_MODEL_LOSSY_REBUILD=1 \
                     to rebuild from the surviving journal tail and accept the loss. See issues \
                     #600 and #732."
                );
            }
        }
    }
    Ok(redeliver)
}

/// The recovery broadcast set (#1500): every [`Event::is_recovery_broadcast`]
/// record whose write tag differs from its key partition — a clustered peer's
/// durable replicated deployment copy, to be installed into the node's other
/// owned partitions. The single canonical filter for the hot-tail and the
/// cold-archive (migration) paths; deletions are excluded (#1954), since each
/// partition replays its own ordered deletion copy.
fn recovery_broadcast_set<'a>(
    tagged: impl Iterator<Item = &'a (u64, Event)>,
    num_partitions: usize,
) -> Vec<(u64, Event)> {
    tagged
        .filter(|(tag, e)| {
            e.is_recovery_broadcast()
                && *tag
                    != (partition_of(e.max_key()) as usize).min(num_partitions.saturating_sub(1))
                        as u64
        })
        .cloned()
        .collect()
}

fn log_definition_versions_backfill() {
    tracing::info!(
        "read-model schema upgrade boundary (#1954): backfilled every retained \
         decision-requirements and decision version from the authoritative engine snapshot"
    );
}

/// Reconciles a live shard with an engine `state` adopted from a leader's Raft
/// snapshot at runtime (#2589). The exporter runs it in channel order, so every
/// event journaled before the adoption is already projected and the cursor
/// already counts it. Non-destructive and atomic
/// ([`crate::readstore::ReadStore::reconcile_from_engine_state`]): no reset, so
/// the event-derived history the snapshot cannot rebuild (completed element
/// instances, job update timestamps, terminal history) survives, and the cursor
/// is never touched — a failed attempt leaves the shard exactly as it was, so a
/// retry is safe. Returns the net change in Active instance rows.
///
/// `skipped`: the adoption skipped entries this shard never gets. Without that
/// the shard is as complete as before (#4603).
pub fn reseed_from_adopted_state(
    shard: &crate::readstore::ReadStore,
    state: &nanobpmn_engine_core::State,
    skipped: bool,
) -> rusqlite::Result<i64> {
    if skipped {
        // Instances of the adopted state never flowed through this shard, so
        // the correlation GC can no longer prove absence (#2291 review).
        shard.disable_correlation_gc()?;
        // #4603: what finished in the skipped entries is not in the snapshot,
        // only in the stores of voters that applied them. Before the
        // reconcile, so no crash can lose it.
        shard.set_history_incomplete(true)?;
    }
    // One transaction, deletions and tombstones included (#2278, #2589
    // review): a second transaction here could fail after the first
    // committed, and the retry would then report a zero gauge delta.
    shard.reconcile_from_engine_state(state)
}

/// The prefix of a durable "read-model reconciliation pending" marker file
/// (#2589): written in the journal directory before a runtime snapshot
/// adoption is published, removed once the exporter has reconciled the shard.
/// A marker that survives a restart makes boot catch-up reconcile the shard
/// from the recovered engine state, so a crash between adoption and the
/// exporter's reconcile never leaves the snapshot-only state unprojected.
pub(crate) const RESEED_PENDING_PREFIX: &str = "read-model-reseed-pending-p";

/// Durably records that `partition`'s read model must be reconciled with an
/// adopted snapshot (#2589), together with the adopted `state` itself: the
/// adoption evicts the snapshot's terminal shells from memory right after, so
/// a later checkpoint no longer holds them and boot could not project them
/// from the recovered state alone. Each adoption gets its own file, so the
/// exporter clearing one adoption's marker never clears a later one's. The
/// file appears atomically (written and fsynced under a temporary name, then
/// renamed), so a crash never leaves a torn marker. Returns the path to hand
/// to [`clear_reseed_pending`] once reconciled.
///
/// `fence` is the journal position the adopted snapshot covers: `partition`'s
/// cumulative event count at the adoption (the unit of the shard's
/// `exported_position`). Every event below it is already reflected in
/// `state`; boot uses it to skip them (see
/// [`restore_pending_reseeds_before_tail`]). `skipped`: see
/// [`reseed_from_adopted_state`].
pub fn mark_reseed_pending(
    dir: &Path,
    partition: u64,
    fence: u64,
    state: &nanobpmn_engine_core::State,
    skipped: bool,
) -> io::Result<PathBuf> {
    // The name orders adoptions durably (#2589 review): by fence, then by a
    // generation one past every marker of this partition still on disk. Both
    // survive a restart and neither depends on the wall clock, so a clock
    // stepping backwards can never reorder two adoptions.
    // Surviving `.based` sidecars count too (#2589 review): a crash between
    // removing a marker and its sidecar leaves a confirmation behind, and a
    // new marker reusing that name would look checkpointed prematurely.
    let generation = next_reseed_generation(dir, partition)?;
    let name = format!("{RESEED_PENDING_PREFIX}{partition}-{fence:020}-{generation:020}");
    let path = dir.join(&name);
    // Defence in depth: never inherit a confirmation for this pathname.
    remove_if_present(&based_path(&path))?;
    let tmp = dir.join(format!(".{name}.tmp"));
    let written = (|| {
        let file = fs::File::create(&tmp)?;
        let mut out = io::BufWriter::new(file);
        let marker = ReseedMarkerRef {
            fence,
            skipped,
            state,
        };
        serde_json::to_writer(&mut out, &marker).map_err(io::Error::other)?;
        let file = out.into_inner().map_err(|e| e.into_error())?;
        sync_file(&file)?;
        fs::rename(&tmp, &path)?;
        // The marker must survive a crash, or the adoption must not proceed
        // (#2589).
        fsync_dir(dir)
    })();
    if let Err(e) = written {
        let _ = fs::remove_file(&tmp);
        let _ = fs::remove_file(&path);
        return Err(e);
    }
    Ok(path)
}

/// The on-disk form of a reconcile marker (#2589): the adopted state plus the
/// journal position it covers.
#[derive(serde::Serialize)]
struct ReseedMarkerRef<'a> {
    fence: u64,
    skipped: bool,
    state: &'a nanobpmn_engine_core::State,
}

/// A reconcile marker read back from disk (#2589).
#[derive(serde::Deserialize)]
pub struct ReseedMarker {
    /// The journal position (cumulative partition event count) the adopted
    /// snapshot covers.
    pub fence: u64,
    /// Whether the adoption skipped entries (#4603). A marker of an earlier
    /// release does not say, so it counts as one that did.
    #[serde(default = "skipped_unless_recorded")]
    pub skipped: bool,
    /// The adopted engine state.
    pub state: nanobpmn_engine_core::State,
}

fn skipped_unless_recorded() -> bool {
    true
}

/// Every pending reconciliation marker of `partition` in `dir` (#2589), in
/// creation order. A missing directory holds no markers; any other directory
/// or entry read error is returned, since treating it as "nothing pending"
/// would let boot skip a required reconcile.
pub fn pending_reseeds(dir: &Path, partition: u64) -> io::Result<Vec<PathBuf>> {
    Ok(pending_reseed_entries(dir, partition)?
        .into_iter()
        .map(|(_, _, p)| p)
        .collect())
}

/// Every pending marker of `partition` as `(fence, generation, path)`, sorted
/// in adoption order (#2589 review). Generations rise strictly with each
/// adoption while its predecessors' markers remain, and fences never fall, so
/// the sort by `(generation, fence)` is the adoption order.
fn pending_reseed_entries(dir: &Path, partition: u64) -> io::Result<Vec<(u64, u64, PathBuf)>> {
    let prefix = format!("{RESEED_PENDING_PREFIX}{partition}-");
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut found: Vec<(u64, u64, PathBuf)> = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(rest) = name.strip_prefix(&prefix) else {
            continue;
        };
        let Some((fence, generation)) = rest.split_once('-') else {
            continue;
        };
        if let (Ok(fence), Ok(generation)) = (fence.parse(), generation.parse()) {
            found.push((fence, generation, entry.path()));
        }
    }
    found.sort_by_key(|(fence, generation, _)| (*generation, *fence));
    Ok(found)
}

/// The generation for `partition`'s next marker (#2589 review): one past the
/// highest generation any marker OR leftover `.based` sidecar of the partition
/// still on disk carries, so a fresh marker never reuses a pathname whose
/// orphaned confirmation survived a crash.
fn next_reseed_generation(dir: &Path, partition: u64) -> io::Result<u64> {
    let prefix = format!("{RESEED_PENDING_PREFIX}{partition}-");
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    let mut next = 0u64;
    for entry in entries {
        let name = entry?.file_name().to_string_lossy().into_owned();
        let Some(rest) = name.strip_prefix(&prefix) else {
            continue;
        };
        let rest = rest.strip_suffix(RESEED_BASED_SUFFIX).unwrap_or(rest);
        let Some((fence, generation)) = rest.split_once('-') else {
            continue;
        };
        if let (Ok(_), Ok(generation)) = (fence.parse::<u64>(), generation.parse::<u64>()) {
            next = next.max(generation.saturating_add(1));
        }
    }
    Ok(next)
}

/// Reads the adopted state and fence a pending marker carries (#2589). An
/// unreadable marker is an error: silently skipping it would drop its
/// snapshot-only rows.
pub fn read_reseed_pending(path: &Path) -> io::Result<ReseedMarker> {
    let reader = io::BufReader::new(fs::File::open(path)?);
    serde_json::from_reader(reader).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "unreadable read-model reconcile marker {}: {e}",
                path.display()
            ),
        )
    })
}

/// Removes a reconciliation marker once its reconcile committed (#2589),
/// together with every EARLIER marker of the same partition: the committed
/// reconcile brought the shard to a newer adoption, so an older marker whose
/// own removal failed is superseded and replaying it at boot would regress
/// the shard (#2589 review). A marker already gone is fine.
pub fn clear_reseed_pending(path: &Path) -> io::Result<()> {
    if let (Some(dir), Some(name)) = (path.parent(), path.file_name()) {
        let name = name.to_string_lossy();
        if let Some(rest) = name.strip_prefix(RESEED_PENDING_PREFIX)
            && let Some((partition, _)) = rest.split_once('-')
            && let Ok(partition) = partition.parse::<u64>()
        {
            let entries = pending_reseed_entries(dir, partition)?;
            if let Some(pos) = entries.iter().position(|(_, _, p)| p == path) {
                for (_, _, older) in &entries[..pos] {
                    remove_marker(older)?;
                }
            }
        }
    }
    remove_marker(path)
}

fn remove_marker(path: &Path) -> io::Result<()> {
    remove_if_present(path)?;
    remove_if_present(&based_path(path))
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// The suffix of a marker's "adoption checkpointed" sidecar (#2589 review).
/// It never parses as a marker generation, so the marker scan skips it.
const RESEED_BASED_SUFFIX: &str = ".based";

fn based_path(marker: &Path) -> PathBuf {
    let mut name = marker.as_os_str().to_owned();
    name.push(RESEED_BASED_SUFFIX);
    PathBuf::from(name)
}

/// Durably records that the adoption behind `marker` is checkpointed as the
/// journal's recovery base (#2589 review), so the recovered boot engine state
/// covers it and boot may reconcile against it
/// ([`finish_pending_reseeds`]). A marker the exporter already cleared needs
/// no confirmation.
pub fn confirm_reseed_based(marker: &Path) -> io::Result<()> {
    if !marker.exists() {
        return Ok(());
    }
    let based = based_path(marker);
    sync_file(&fs::File::create(&based)?)?;
    if let Some(dir) = marker.parent() {
        fsync_dir(dir)?;
    }
    // The exporter may have cleared the marker meanwhile: drop the sidecar
    // rather than leave it orphaned.
    if !marker.exists() {
        remove_if_present(&based)?;
    }
    Ok(())
}

/// Whether the adoption behind `marker` was checkpointed as the recovery
/// base (see [`confirm_reseed_based`]).
fn reseed_is_based(marker: &Path) -> bool {
    based_path(marker).exists()
}

/// Boot step before the tail replays or any pending adoption marker is
/// restored (#3971): a legacy recorded pause (revision 0, written before
/// #3971 recorded revisions) adopts the recovered engine `state`'s exporting
/// revision, so every replayed phase change and restored marker is ordered
/// against it. A no-op without a recovered state or pending marker.
///
/// The recovered engine can predate an adoption that was never checkpointed
/// as the recovery base (#3971 review r5001294897): its pending marker
/// (under `pending`, the journal directory and partition) then carries a
/// newer phase change than the engine. The newest revision among the engine
/// state and every pending marker's state is the one adopted, so a replayed
/// pre-fence cycle stays stale against it.
pub fn adopt_legacy_exporting_revision(
    shard: &crate::readstore::ReadStore,
    state: Option<&nanobpmn_engine_core::State>,
    pending: Option<(&Path, u64)>,
) -> io::Result<()> {
    let mut newest = state.map(|s| (s.exporting_phase, s.exporting_revision));
    if let Some((dir, partition)) = pending {
        for path in pending_reseeds(dir, partition)? {
            let marker = read_reseed_pending(&path)?;
            let candidate = (
                marker.state.exporting_phase,
                marker.state.exporting_revision,
            );
            if newest.is_none_or(|(_, r)| candidate.1 > r) {
                newest = Some(candidate);
            }
        }
    }
    if let Some((phase, revision)) = newest {
        shard
            .adopt_engine_exporting_revision(phase, revision)
            .map_err(io::Error::other)?;
    }
    Ok(())
}

/// Boot step that must run BEFORE [`catch_up_shard`] replays the surviving
/// tail (#2589 review): finishes every runtime snapshot adoption whose
/// reconcile never committed before the restart (its marker survived), in
/// adoption order. Each marker's full adopted state (definitions, instances,
/// element instances, jobs, ...) is reconciled into the shard, exactly as the
/// exporter would have at the adoption, and the shard's cursor is then raised
/// to the marker's fence, so the tail replay skips every event at or below the
/// position the snapshot covers. That holds whether or not pre-adoption
/// events are still in the tail: none of them is ever projected over the
/// newer snapshot rows.
///
/// A marker whose fence is already behind the cursor is skipped: the exporter
/// only projects events past an adoption after that adoption's reconcile
/// committed, so its state is already in the shard, and restoring it again
/// would regress rows later events moved on. A no-op with
/// [`TailRoute::Redeliver`], whose local shard is not the projection.
///
/// `state` is the recovered engine state, at the end of the journal. It tells
/// which archived copies are ahead of a truncated journal.
pub fn restore_pending_reseeds_before_tail(
    shard: &crate::readstore::ReadStore,
    dir: &Path,
    partition: u64,
    floor: u64,
    surviving: &[&Event],
    route: TailRoute,
    state: Option<&nanobpmn_engine_core::State>,
) -> io::Result<crate::readstore::BootPhases> {
    if route != TailRoute::Local {
        return restore_pending_phase_for_redelivery(shard, dir, partition, floor, surviving);
    }
    let end = floor.saturating_add(surviving.len() as u64);
    shard
        .settle_interrupted_rewind(floor, surviving)
        .and_then(|()| prepare_split_catch_up(shard, floor, surviving))
        .map_err(io::Error::other)?;
    let pending = pending_reseed_entries(dir, partition)?;
    // #4692 review: what an instance ran cannot be concluded across an adoption,
    // whose state may hold a migration no event shows. A shard that was reset
    // replays the events without the earlier adoptions, so what the journal does
    // show is recorded before any of them is projected.
    let adopted = adopted_at(dir, partition)?.max(pending.last().map_or(0, |&(fence, ..)| fence));
    shard.set_adopted_at(adopted);
    let reset = shard.exported_position() == 0
        || (shard.exported_position() as u64) < floor
        || shard.split_rebuilding().map_err(io::Error::other)?;
    if reset && adopted > floor {
        shard
            .restore_surviving_definitions(
                state.unwrap_or(&nanobpmn_engine_core::State::default()),
                floor,
                surviving,
            )
            .map_err(io::Error::other)?;
    }
    // #4534 review: a shard that was reset replays the events after the first
    // fence at or above the floor (all of them when it needs no such fence),
    // across every later adoption, and those rebuild the instances they
    // create. The intervals before that fence are never projected, so what
    // they created comes back from the archive only and must stay there.
    let cursor = shard.exported_position() as u64;
    let replay_from = if cursor < floor {
        pending
            .iter()
            .map(|&(fence, ..)| fence)
            .find(|&f| f >= floor)
    } else {
        (cursor == 0 && !pending.is_empty()).then_some(floor)
    };
    if let Some(from) = replay_from {
        let (_, replayed) = surviving.split_at(span(floor, from.min(end))?);
        shard
            .retract_replayed_history(replayed.iter().copied())
            .map_err(io::Error::other)?;
    }
    // As in [`finish_pending_reseeds`]: before the newest adoption is the
    // recovery base, the recovered engine is older than the adopted state, so
    // an instance it runs may have ended since.
    let at_end = state
        .filter(|_| pending.last().is_some_and(|(_, _, p)| reseed_is_based(p)))
        .map(|state| (state, end));
    for (_, _, path) in pending {
        let marker = read_reseed_pending(&path)?;
        let cursor = shard.exported_position() as u64;
        if cursor > marker.fence {
            continue;
        }
        let below_floor = cursor < floor;
        // #2589 review: first project every still-available event below the
        // fence. The adopted state cannot carry what those events did to
        // rows it no longer holds (a completion, a history deletion between
        // two adoptions), and the reconcile below overrides whatever they
        // set on rows it does hold.
        let from = cursor.max(floor);
        let to = marker.fence.min(end);
        if below_floor {
            // #2589 review: the shard sits below the compaction floor (it was
            // reset), and planting the cursor at this fence bypasses the
            // `CompactedGap` path that would restore completed history from
            // the durable terminal archive. Restore it here, exactly as that
            // path does, then retract every deletion in the skipped interval
            // so the archive never resurrects history deleted there.
            let (skipped, _) = surviving.split_at(span(floor, to)?);
            restore_terminal_archive_below_floor(
                shard,
                at_end,
                Some((&marker.state, floor)),
                skipped,
            )
            .map_err(io::Error::other)?;
        }
        if from == cursor && from < to {
            // #2589 review: an event in the interval may reference a
            // deployment only an earlier adoption supplied (a migration to
            // it); after a shard reset that definition exists nowhere but in
            // this marker's state. Restore the definitions first -- upserts
            // only, so no snapshot deletion or runtime row lands before its
            // adoption boundary.
            shard
                .restore_definition_prerequisites(&marker.state)
                .map_err(io::Error::other)?;
            let lo = usize::try_from(from - floor).map_err(io::Error::other)?;
            let hi = usize::try_from(to - floor).map_err(io::Error::other)?;
            if cursor == 0 {
                mark_undated_replay(shard, &surviving[lo..hi]).map_err(io::Error::other)?;
            }
            shard.export(&surviving[lo..hi]).map_err(io::Error::other)?;
        }
        // #4603: events below the fence that are gone are skipped as well.
        let skipped = marker.skipped || (shard.exported_position() as u64) < marker.fence;
        reseed_from_adopted_state(shard, &marker.state, skipped).map_err(io::Error::other)?;
        if below_floor {
            // The restore above had no running instance to add these to.
            shard.restore_kept_history().map_err(io::Error::other)?;
        }
        // #3430 review: the adoption's phase never reaches the exporting gate
        // when its marker is restored here (no snapshot batch is replayed and
        // the phase events below the fence are skipped), so record it now,
        // before the cursor passes the fence: a paused snapshot stays paused,
        // holding compaction at the pre-fence cursor.
        // #3971: an older marker than the recorded phase is rejected by its
        // revision, so it can never lift a newer pause's hold.
        shard
            .record_exporting_phase_at_cursor(
                marker.state.exporting_phase,
                marker.state.exporting_revision,
            )
            .map_err(io::Error::other)?;
        let cursor = shard.exported_position() as u64;
        let skip =
            usize::try_from(marker.fence.saturating_sub(cursor)).map_err(io::Error::other)?;
        shard.advance_exported(skip).map_err(io::Error::other)?;
    }
    Ok(Vec::new())
}

/// [`TailRoute::Redeliver`] half of [`restore_pending_reseeds_before_tail`]
/// (#3430 review): the local shard is only the remote watermark store, so no
/// row is projected and no acknowledgement is advanced, but each pending
/// adoption's exporting phase must govern the redelivered tail from its fence
/// on. When the cursor already sits at the fence, below the surviving tail
/// (the events up to the fence are gone), or the surviving events between the
/// cursor and the fence hold no phase event, the adopted phase governs the
/// whole tail ahead of the fence too, so it is recorded at the cursor now.
/// Otherwise those pre-fence phase events must pass the gate first, so the
/// adopted phase is returned as a boot-tail phase change at the fence's offset
/// into the redelivered tail (which starts at the cursor): the gate applies it
/// after them and before every event past the fence, whichever phase they set.
fn restore_pending_phase_for_redelivery(
    shard: &crate::readstore::ReadStore,
    dir: &Path,
    partition: u64,
    floor: u64,
    surviving: &[&Event],
) -> io::Result<crate::readstore::BootPhases> {
    let end = floor.saturating_add(surviving.len() as u64);
    let mut at_fence = Vec::new();
    for path in pending_reseeds(dir, partition)? {
        let marker = read_reseed_pending(&path)?;
        let cursor = shard.exported_position() as u64;
        if cursor > marker.fence {
            continue;
        }
        if cursor < marker.fence && cursor >= floor {
            let lo = span(floor, cursor)?;
            let hi = span(floor, marker.fence.min(end))?;
            let carries_phase = surviving
                .get(lo..hi)
                .unwrap_or(&[])
                .iter()
                .any(|e| matches!(e, Event::ExportingPhaseSet { .. }));
            if carries_phase {
                at_fence.push((
                    hi.saturating_sub(lo),
                    marker.state.exporting_phase,
                    marker.state.exporting_revision,
                ));
                continue;
            }
        }
        shard
            .record_exporting_phase_at_cursor(
                marker.state.exporting_phase,
                marker.state.exporting_revision,
            )
            .map_err(io::Error::other)?;
    }
    Ok(at_fence)
}

/// Offset of absolute position `to` into a surviving tail starting at `floor`.
fn span(floor: u64, to: u64) -> io::Result<usize> {
    usize::try_from(to.saturating_sub(floor)).map_err(io::Error::other)
}

/// Restores completed history from the durable terminal-audit archive into a
/// shard recovering from below the compaction floor, then retracts the
/// deletions in `skipped` (events the cursor will be planted past without
/// exporting). Shared by the engine-state reprojection, the tail rebuild and
/// the pending-adoption boot path so none drops archived history (#831, #1948,
/// #2589).
///
/// `end` is the engine state at the end of the journal and that position, if
/// known: archived copies of the instances it runs are ahead of the journal,
/// and are dropped instead (#4554). A failure to drop them is returned, before
/// the caller moves the cursor: a later capture only upserts, so rows of lost
/// events left behind would return on the next rebuild.
///
/// `after_skipped` is the engine state after the last event in `skipped`, and the
/// position before the first. The message correlations of those events may have
/// reached neither the archive nor, ever, an engine state (#4520).
fn restore_terminal_archive_below_floor(
    shard: &crate::readstore::ReadStore,
    end: Option<(&nanobpmn_engine_core::State, u64)>,
    after_skipped: Option<(&nanobpmn_engine_core::State, u64)>,
    skipped: &[&Event],
) -> rusqlite::Result<()> {
    if let Some((state, position)) = end {
        shard.retract_lost_sequence_flows(state, position)?;
        shard.retract_archived_running(state, position)?;
    }
    // Best-effort: an archive read failure must not abort boot recovery of
    // the live state.
    match shard.replay_terminal_archive() {
        Ok(restored) if restored > 0 => tracing::info!(
            restored,
            "restored {restored} terminal/completed process instances from the durable \
             terminal-audit archive during below-floor recovery (issue #831)"
        ),
        Ok(_) => {}
        Err(e) => tracing::warn!(
            error = %e,
            "could not replay the durable terminal-audit archive during below-floor \
             recovery (issue #831); live instances are still recovered"
        ),
    }
    if let Some((state, floor)) = after_skipped {
        shard.restore_surviving_correlations(state, floor, skipped)?;
    }
    shard.retract_deleted_history(skipped.iter().copied())
}

/// Boot half of the #2589 adoption reconcile, run after [`catch_up_shard`]
/// projected the tail past every marker's fence: reconciles the shard with
/// the recovered boot engine `state` (idempotent) and clears the markers,
/// only after that commits. With [`TailRoute::Redeliver`] the local shard is
/// not the projection (the tail is re-shipped to the remote sink, whose
/// reconcile is a no-op), so only the markers whose fence the watermark has
/// reached are cleared; the rest stay durable until a later boot sees the
/// watermark past them. Returns whether a reconcile ran.
///
/// `tail_gated` is whether boot catch-up handed a local tail to the
/// exporting-phase gate instead of projecting it (a non-empty
/// [`catch_up_shard`] result with [`TailRoute::Local`]). That tail is not
/// projected yet (a hard pause may hold it indefinitely), so reconciling the
/// full recovered state now would push post-fence changes into the
/// projection behind the pause's back (#3971): the reconcile and the marker
/// cleanup are deferred to a later boot whose tail is projected. The
/// decision is the pure kernel [`nanobpmn_engine_core::finish_reseeds`].
pub fn finish_pending_reseeds(
    shard: &crate::readstore::ReadStore,
    dir: &Path,
    partition: u64,
    state: Option<&nanobpmn_engine_core::State>,
    route: TailRoute,
    tail_gated: bool,
) -> io::Result<bool> {
    use nanobpmn_engine_core::{FinishRoute, ReseedFinish};
    let pending = pending_reseeds(dir, partition)?;
    // #2589 review: a crash after the marker was written but before its
    // adoption became the recovery base boots an engine OLDER than the
    // adopted state the marker restored. Reconciling that state would
    // terminate the adoption's active elements, and a later re-adoption
    // cannot reopen terminal rows, so defer: keep the markers (the restored
    // snapshot rows stand) until an authoritative adoption supersedes them.
    let newest_based = pending.last().is_some_and(|newest| reseed_is_based(newest));
    let finish_route = match route {
        TailRoute::Local => FinishRoute::Local,
        TailRoute::Redeliver => FinishRoute::Redeliver,
    };
    let decision = nanobpmn_engine_core::finish_reseeds(
        !pending.is_empty(),
        finish_route,
        newest_based,
        tail_gated,
        state.is_some(),
    );
    let (ran, watermark) = match decision {
        ReseedFinish::Nothing => return Ok(false),
        ReseedFinish::DeferUnbased => {
            tracing::warn!(
                partition,
                "read-model reconcile deferred: the newest adopted snapshot was never \
                 checkpointed as the recovery base (#2589)"
            );
            return Ok(false);
        }
        ReseedFinish::DeferGatedTail => {
            tracing::info!(
                partition,
                "read-model reconcile deferred: the boot tail is held by the exporting-phase \
                 gate, so the recovered state is ahead of the projection (#3971)"
            );
            return Ok(false);
        }
        ReseedFinish::ReconcileAndClear => {
            if let Some(state) = state {
                let mut skipped = false;
                for path in &pending {
                    skipped |= read_reseed_pending(path)?.skipped;
                }
                reseed_from_adopted_state(shard, state, skipped).map_err(io::Error::other)?;
            }
            (true, None)
        }
        ReseedFinish::Clear => (false, None),
        // #3430 review: on the redelivery route the adopted phase is held
        // only in memory (staged boot phases) until the gate applies it, so a
        // marker whose fence the remote watermark has not reached stays
        // durable: a crash before the redelivered tail passes the fence
        // re-applies it on the next boot, instead of letting surviving
        // pre-fence phase events decide the phase.
        ReseedFinish::ClearAcked => (false, Some(shard.exported_position() as u64)),
    };
    for path in &pending {
        clear_reseed_pending_once_acked(path, watermark)?;
    }
    Ok(ran)
}

/// Clears the adoption marker at `path` only once its fence is acknowledged
/// (#3430 review): `watermark` is the sink's acknowledged position, `None`
/// for a sink that projects synchronously (its reconcile already committed).
/// A marker whose fence is still above the watermark stays durable, so a
/// crash before the acknowledgement re-applies the adopted phase on the next
/// boot. The single retention rule for both the boot and the live cleanup.
/// Returns whether the marker was cleared.
pub fn clear_reseed_pending_once_acked(path: &Path, watermark: Option<u64>) -> io::Result<bool> {
    if let Some(watermark) = watermark
        && read_reseed_pending(path)?.fence > watermark
    {
        return Ok(false);
    }
    clear_reseed_pending(path)?;
    Ok(true)
}

/// Resets a shard and reprojects it from the authoritative boot engine `state`,
/// then plants the absolute cursor at `total` (== `floor + surviving.len()`, the
/// full projected event count this state already reflects). Setting the cursor is
/// essential: `exported_position` is an ABSOLUTE event index checked against the
/// compaction floor on every boot, so leaving it below the floor would re-trip
/// [`CatchUpPlan::CompactedGap`] on the next boot and reproject forever.
fn reseed_from_engine_state(
    shard: &crate::readstore::ReadStore,
    total: u64,
    state: &nanobpmn_engine_core::State,
    surviving: &[&Event],
) -> rusqlite::Result<()> {
    let floor = total.saturating_sub(surviving.len() as u64);
    shard.settle_rewound_definitions(floor, surviving)?;
    shard.reset_for_reseed()?;
    shard.record_correlation_replay_end(total)?;
    // #4603: before the cursor is planted, so no crash can lose it.
    shard.set_history_incomplete(true)?;
    // #4554: the reset carried the taken flows over, lost ones included. Drop
    // those before the tail's flows below merge into them.
    shard.retract_lost_sequence_flows(state, total)?;
    shard.seed_from_engine_state(state)?;
    // #3206 review: the snapshot carries no traversal history, so the
    // surviving tail's taken flows are projected here, before the tail's
    // history deletions are retracted below.
    shard.restore_surviving_sequence_flows(floor, surviving.iter().copied())?;
    // #4692 review: nor does it say what an instance ran when it consumed a
    // message, and an empty or older store has no record of it.
    shard.restore_surviving_definitions(state, floor, surviving)?;
    // Replay the durable terminal-audit archive on top of the live snapshot
    // (issue #831): the snapshot only carries live instances. #1948: the
    // cursor is planted past the surviving tail WITHOUT exporting it, so every
    // surviving deletion is retracted from the live store and the archive.
    // #4554: `state` alone says what the instances it runs look like.
    restore_terminal_archive_below_floor(
        shard,
        Some((state, total)),
        Some((state, floor)),
        surviving,
    )?;
    // #3430: the reset wiped the recorded exporting phase and hold. Restore
    // the phase from the authoritative engine state, so the exporter's gate
    // starts in it (a paused engine stays paused), holding compaction at the
    // journal floor: nothing above it was acknowledged by this exporter.
    // Written BEFORE the cursor is planted (#3430 review): an interruption
    // between the two leaves the cursor below the floor, so the next boot
    // takes the CompactedGap reseed again instead of resuming unheld.
    let phase = state.exporting_phase;
    shard.record_exporting_state(
        phase,
        nanobpmn_engine_core::next_exporting_hold(phase, None, floor),
        state.exporting_revision,
    )?;
    if total > 0 {
        shard.advance_exported(total as usize)?;
    }
    // The reseeded job rows reflect every event below `total`, so their durable
    // replay floor (#1347) is the planted cursor: a later re-delivery of any
    // event at or below it is held, exactly as for rows built by projection.
    shard.stamp_job_positions_to_cursor()?;
    Ok(())
}

/// #4603: an empty store that replays entries without an instant dates them
/// with this node's clock. Another voter's store has the original dates, so
/// this one must not answer as its equal before it is replaced by a copy.
/// Written before the replay, so no crash can lose it.
fn mark_undated_replay(
    shard: &crate::readstore::ReadStore,
    replayed: &[&Event],
) -> rusqlite::Result<()> {
    if crate::readstore::has_undated_entry(replayed) {
        shard.set_history_incomplete(true)?;
    }
    Ok(())
}

/// Readies a shard whose completed instances live in history files (ADR 0075)
/// for catch-up. One that must be rebuilt is wiped, which first hands over
/// what the log cannot bring back, and starts at the journal floor.
/// Idempotent: an interrupted rebuild starts over, and one that this boot
/// already started goes on. A no-op without the split.
fn prepare_split_catch_up(
    shard: &crate::readstore::ReadStore,
    floor: u64,
    surviving: &[&Event],
) -> rusqlite::Result<()> {
    if !shard.is_split() {
        return Ok(());
    }
    let end = floor.saturating_add(surviving.len() as u64);
    shard.set_split_log_range(crate::split_history::LogRange { floor, end });
    let exported = shard.exported_position() as u64;
    let rebuilding = shard.split_rebuilding()?;
    if (floor..=end).contains(&exported) && (!rebuilding || shard.split_replaying()) {
        return Ok(());
    }
    tracing::warn!(
        exported,
        floor,
        end,
        "rebuilding the read model from the journal; its history files are kept"
    );
    if exported > 0 || !rebuilding {
        shard.rewind_to_journal(floor, surviving)?;
    }
    shard.begin_split_rebuild()?;
    if floor > 0 {
        shard.disable_correlation_gc()?;
        shard.advance_exported(floor as usize)?;
    }
    Ok(())
}

/// Ends the rebuild [`prepare_split_catch_up`] started: replays the journal,
/// then takes from the engine `state` what started before the floor. A tail
/// that [`route_tail`] leaves to the exporter is returned instead, and the end
/// of the rebuild waits for its delivery (`boot_redelivered`).
fn rebuild_split_shard(
    shard: &crate::readstore::ReadStore,
    floor: u64,
    surviving: &[&Event],
    state: Option<&nanobpmn_engine_core::State>,
    route: TailRoute,
) -> rusqlite::Result<Vec<Event>> {
    if floor > 0 && state.is_none() && !read_model_lossy_rebuild_enabled() {
        return Err(nanobpmn_read_model::history::HistoryError::Blocked(format!(
            "the journal starts at event {floor} and there is no engine snapshot to rebuild \
             the read model from"
        ))
        .into());
    }
    let done = (shard.exported_position() as u64).saturating_sub(floor) as usize;
    let rest = surviving.get(done..).unwrap_or(&[]);
    // As in `reseed_from_engine_state`: the wipe took the recorded phase. It
    // comes first, because it may hold the tail. A phase change in the tail
    // supersedes it: the gate takes the phase from there.
    if let Some(state) = state
        && !rest
            .iter()
            .any(|e| matches!(e, Event::ExportingPhaseSet { .. }))
    {
        let phase = state.exporting_phase;
        shard.record_exporting_state(
            phase,
            nanobpmn_engine_core::next_exporting_hold(phase, None, floor),
            state.exporting_revision,
        )?;
    }
    // The tail may name a definition deployed below the floor.
    if let Some(state) = state {
        shard.seed_definitions_from_engine_state(state)?;
        // #4692 review: it may consume for an instance started below the floor,
        // which the store gets only after it.
        shard.restore_surviving_definitions(state, floor, surviving)?;
    }
    let end = crate::split_history::ReplayEnd {
        state: state.cloned(),
        completed: surviving
            .iter()
            .filter_map(|e| e.terminal_instance_key())
            .collect(),
    };
    let routed = if rest.is_empty() {
        Vec::new()
    } else {
        route_tail(shard, rest, route)?
    };
    if routed.is_empty() {
        shard.end_split_replay(&end)?;
    } else {
        shard.defer_split_replay_end(end)?;
    }
    Ok(routed)
}

/// Resets a shard and rebuilds it from just the surviving tail. Because
/// `exported_position` is an ABSOLUTE event index (compared against the
/// compaction `floor` on every boot), the cursor is advanced to `floor` before
/// the tail is projected — so it lands at `floor + surviving.len()`
/// (== `total_events`), not a relative `surviving.len()`. Skipping this would
/// leave the cursor below `floor` and re-trip [`CatchUpPlan::CompactedGap`] on
/// the very next boot, so even the opt-in lossy rebuild would never stick.
fn rebuild_from_surviving_tail(
    shard: &crate::readstore::ReadStore,
    floor: u64,
    surviving: &[&Event],
    export_ctx: &str,
) -> rusqlite::Result<()> {
    // #2147: reset keeps archived correlations (an evicted instance's only copy).
    // #4534 review: the archived history of the instances the tail creates is
    // retracted, whatever the floor: the tail rebuilds them in full.
    shard.rewind_to_journal(floor, surviving)?;
    mark_undated_replay(shard, surviving)?;
    if floor > 0 {
        // #2291 review: the compacted prefix is not replayed, so instances
        // created below the floor may be missing from every store; the
        // correlation GC could no longer prove absence. Fail closed.
        shard.disable_correlation_gc()?;
        shard.set_history_incomplete(true)?;
        // #4534 review: instances that completed in that prefix survive only
        // in the archive. Restored before the cursor is planted, so a crash
        // in between rebuilds again; the tail exported below then applies its
        // own deletions to them.
        restore_terminal_archive_below_floor(shard, None, None, &[])?;
        shard.advance_exported(floor as usize)?;
    }
    // #4692 review: the wipe took the mark that the tail crosses an adoption.
    // There is no engine state here, so only what the events say is recorded.
    shard.restore_surviving_definitions(
        &nanobpmn_engine_core::State::default(),
        floor,
        surviving,
    )?;
    if !surviving.is_empty() {
        shard.export(surviving).inspect_err(|e| {
            // Keep the operator-facing context the `expect` message carried,
            // attached to the typed error rather than a panic payload.
            tracing::error!(error = %e, "{export_ctx}");
        })?;
    }
    Ok(())
}

/// Whether two metadata records describe the same on-disk file (#1385).
#[cfg(unix)]
fn same_file(a: &fs::Metadata, b: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev() && a.ino() == b.ino()
}

/// Non-Unix: no portable file identity; the rotation race may transiently
/// double-count until the next sample.
#[cfg(not(unix))]
fn same_file(_: &fs::Metadata, _: &fs::Metadata) -> bool {
    false
}

#[cfg(test)]
pub(crate) mod tests {
    use nanobpmn_engine_core::{
        Command, PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION,
        PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION,
        PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION,
        PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION,
        PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION,
        PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION,
        PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION,
        PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION,
        PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION, PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION,
        PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION,
        PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION, ProcessBuilder,
    };

    use super::*;

    fn demo() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("demo")
            .start_event("start")
            .service_task("work", "demo-work")
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .expect("valid demo process")
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-seglog-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// Makes the OS itself refuse to open a file for reading, without changing
    /// its contents, until this drops: no permissions on Unix; on Windows, which
    /// has no file modes, a handle that shares the file with nobody.
    struct Unreadable {
        #[cfg(unix)]
        path: PathBuf,
        #[cfg(windows)]
        _exclusive: File,
    }

    impl Unreadable {
        /// The raw OS error of the refused open: `EACCES`, or
        /// `ERROR_SHARING_VIOLATION`.
        const OS_ERROR: i32 = if cfg!(windows) { 32 } else { 13 };

        #[cfg(unix)]
        fn new(path: &Path) -> Self {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o000)).unwrap();
            Self {
                path: path.to_path_buf(),
            }
        }

        #[cfg(windows)]
        fn new(path: &Path) -> Self {
            use std::os::windows::fs::OpenOptionsExt;
            let exclusive = fs::OpenOptions::new().read(true).share_mode(0).open(path);
            Self {
                _exclusive: exclusive.unwrap(),
            }
        }
    }

    #[cfg(unix)]
    impl Drop for Unreadable {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600));
        }
    }

    /// A fresh segmented dir adopts and recovers a deploy + instance across a
    /// reopen (back-compat: the active segment keeps the legacy `journal.jsonl`
    /// name).
    #[test]
    fn reopening_a_segmented_journal_replays_persisted_state() {
        let dir = temp_dir("roundtrip");

        let key = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            assert!(recovery.fresh);
            assert!(journal.is_segmented());
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            // The active segment keeps the historical name.
            assert!(dir.join(ACTIVE_NAME).exists());
            events.iter().find_map(|e| e.instance_key()).unwrap()
        };

        let (reopened, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
        assert!(!recovery.fresh);
        assert!(reopened.instance(key).is_some());
        assert_eq!(reopened.state().processes.len(), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    /// An active segment that holds one batch, past its size limit.
    fn full_segment(dir: &Path) -> ActiveSegment {
        fs::create_dir_all(dir).unwrap();
        let shared = Arc::new(SegShared {
            dir: dir.to_path_buf(),
            active_path: dir.join(ACTIVE_NAME),
            total_events: AtomicU64::new(0),
            active_start: AtomicU64::new(0),
            sealed: Mutex::new(Vec::new()),
            segment_bytes: 1,
            per_partition_total: Vec::new(),
            per_partition_active_start: Vec::new(),
            compress: false,
            checkpoint_gate: Arc::default(),
            chunk_cursor: Mutex::default(),
            write_gate: WriteGate::default(),
        });
        let mut seg = ActiveSegment::open(shared).unwrap();
        seg.write_all(b"{}\n", 1).unwrap();
        seg
    }

    /// #4537: a failed directory sync fails the seal and every later one until
    /// it succeeds. The segment it sealed stays intact and is not sealed again.
    #[test]
    fn a_seal_fails_until_its_directory_is_synced() {
        for by_size in [true, false] {
            let dir = temp_dir("head-dir-sync");
            let mut seg = full_segment(&dir);
            seg.sync_dir = |_| Err(io::Error::other("no sync"));
            let first = if by_size {
                seg.maybe_seal().map(|_| ())
            } else {
                seg.seal().map(|_| ())
            };
            assert!(first.is_err(), "by size: {by_size}");
            assert!(seg.seal().is_err(), "the retry");
            seg.sync_dir = fsync_dir;
            assert_eq!(seg.seal().unwrap().end, 1);
            assert_eq!(read_head(&dir.join(HEAD_NAME)).unwrap(), Some(1));
            let sealed = list_sealed(&dir).unwrap();
            assert_eq!(sealed.len(), 1);
            assert_eq!(fs::read(&sealed[0].1).unwrap(), b"{}\n");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// Forcing a snapshot+rotate seals the active segment, persists a snapshot
    /// covering exactly that boundary, and compaction (at the snapshot
    /// watermark) deletes the sealed segment — while a reopen still recovers all
    /// state from snapshot + the surviving tail.
    #[test]
    fn snapshot_rotate_then_compaction_bounds_disk_and_recovers() {
        let dir = temp_dir("compaction");

        let (key1, key2, shared) = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);

            // First instance: goes into the active segment.
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key1 = events.iter().find_map(|e| e.instance_key()).unwrap();

            // Snapshot + rotate: seals the active segment at the exact covered
            // boundary, so a sealed segment file now exists.
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
            assert!(covered > 0);
            assert_eq!(
                shared.sealed.lock().unwrap().len(),
                1,
                "rotate seals the active segment"
            );
            write_snapshot(&dir, snap, covered).expect("write snapshot");

            // Compaction at the snapshot watermark drops the sealed segment whose
            // events the snapshot now subsumes.
            let removed = compact(&shared, covered);
            assert_eq!(removed, 1, "the sealed prefix is compacted away");
            assert!(shared.sealed.lock().unwrap().is_empty());
            assert!(list_sealed(&dir).unwrap().is_empty());

            // Second instance: lands in the fresh active segment, after the
            // compacted prefix.
            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key2 = events.iter().find_map(|e| e.instance_key()).unwrap();

            (key1, key2, shared)
        };
        drop(shared);

        // Reopen: recovers from snapshot (covers key1's events, which were
        // compacted off disk) + active tail (key2).
        let (reopened, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
        assert!(!recovery.fresh);
        assert!(
            reopened.instance(key1).is_some(),
            "snapshot restores the compacted instance"
        );
        assert!(
            reopened.instance(key2).is_some(),
            "the active tail restores the post-compaction instance"
        );
        assert_eq!(reopened.state().processes.len(), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    /// #1481: a COLD (wholly off-heap) instance whose spill-store row is
    /// definitively absent is quarantined by the rotation fold — and its loss
    /// must be durably journaled BEFORE the seal, so that once the covered prefix
    /// compacts away a reopen still reports a `VariablesLost` incident for it.
    /// Previously the resident-only quarantine command was a no-op for the
    /// non-resident cold instance, and the loss vanished on restart.
    #[test]
    fn cold_orphan_loss_survives_snapshot_compaction_and_reopen() {
        use nanobpmn_engine_core::{IncidentKind, IncidentState};

        let dir = temp_dir("cold-orphan-durable");
        let key = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            let store =
                Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
            journal.set_cold_spill(Arc::clone(&store), 1, 0);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key = events.iter().find_map(|e| e.instance_key()).unwrap();
            assert!(journal.force_cold_spill_all() >= 1, "precondition: cold");
            assert!(journal.instance(key).is_none(), "precondition: off-heap");
            store.forget(&[key]).unwrap();

            let (snap, covered) = journal
                .snapshot_and_rotate()
                .expect("rotation proceeds past a definitive cold orphan");
            assert_eq!(journal.quarantined_orphans(), vec![key]);
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1, "covered prefix compacted");

            // A second rotation does not re-raise (idempotent, index dropped).
            let (snap2, _) = journal.snapshot_and_rotate().expect("second rotation");
            assert_eq!(
                snap2
                    .state
                    .incidents
                    .values()
                    .filter(|i| i.instance_key == key)
                    .count(),
                1
            );
            key
        };

        let (reopened, _) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
        assert!(
            reopened.state().incidents.values().any(|i| {
                i.instance_key == key
                    && i.kind == IncidentKind::VariablesLost
                    && i.state == IncidentState::Active
            }),
            "the cold orphan's VariablesLost incident must survive compaction + restart"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1481 review: a cold orphan DISCOVERED by rehydration (a poll / tick /
    /// command paging it in) BEFORE any rotation drops its cold-index entry, so
    /// the sealing fold can never rediscover it. Its `VariablesLost` incident
    /// must therefore be journaled at discovery, or compaction + restart lose it.
    #[test]
    fn cold_orphan_found_by_rehydration_before_rotation_survives_reopen() {
        use nanobpmn_engine_core::{IncidentKind, IncidentState};

        let dir = temp_dir("cold-orphan-rehydrate");
        let key = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            let store =
                Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
            journal.set_cold_spill(Arc::clone(&store), 1, 0);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key = events.iter().find_map(|e| e.instance_key()).unwrap();
            assert!(journal.force_cold_spill_all() >= 1, "precondition: cold");
            store.forget(&[key]).unwrap();

            // Discovery via rehydration, before any rotation.
            let (_, failed) = journal.rehydrate_all_cold();
            assert_eq!(failed, 1, "the orphan cannot be restored");
            assert_eq!(journal.cold_count(), 0, "routing entry dropped");

            let (snap, covered) = journal.snapshot_and_rotate().expect("rotation");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1, "covered prefix compacted");
            key
        };

        let (reopened, _) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
        assert!(
            reopened.state().incidents.values().any(|i| {
                i.instance_key == key
                    && i.kind == IncidentKind::VariablesLost
                    && i.state == IncidentState::Active
            }),
            "a cold orphan found by rehydration must keep its incident across restart"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1385 disk guard input: the uncompacted footprint counts every segment
    /// still on disk (sealed + active) and their bytes, and shrinks exactly by
    /// what compaction deletes — the gauge a stalled snapshot pipeline grows.
    #[test]
    fn uncompacted_usage_tracks_sealed_and_active_segments_through_compaction() {
        let dir = temp_dir("usage");
        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
        let sealed_bytes = fs::metadata(&shared.sealed.lock().unwrap()[0].path)
            .unwrap()
            .len();
        assert!(sealed_bytes > 0);
        let (segments, bytes) = shared.uncompacted_usage();
        assert_eq!(segments, 2, "one sealed + the active segment");
        assert!(bytes >= sealed_bytes);

        write_snapshot(&dir, snap, covered).expect("write snapshot");
        assert_eq!(compact(&shared, covered), 1);
        let (segments_after, bytes_after) = shared.uncompacted_usage();
        assert_eq!(segments_after, 1, "only the active segment remains");
        assert_eq!(bytes_after, bytes - sealed_bytes);

        drop(journal);
        drop(shared);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1385: a sealed segment whose registry entry is gone but whose file is
    /// still on disk (compaction's delete failed) must still be counted — the
    /// gauge reports disk truth, not the in-memory registry.
    #[test]
    fn uncompacted_usage_counts_segment_files_dropped_from_registry() {
        let dir = temp_dir("usage-orphan");
        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let _ = journal.snapshot_and_rotate().expect("snapshot+rotate");
        let before = shared.uncompacted_usage();
        // Simulate a failed delete: registry entry removed, file retained.
        shared.sealed.lock().unwrap().clear();
        assert_eq!(shared.uncompacted_usage(), before);

        drop(journal);
        drop(shared);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1385: a seal landing BETWEEN the active-file read and the directory
    /// scan must not count the same bytes twice (once as active, once as the
    /// renamed `journal.seg.*`), which could raise a false byte-budget 503.
    #[cfg(unix)]
    #[test]
    fn uncompacted_usage_does_not_double_count_a_seal_mid_sample() {
        let dir = temp_dir("usage-seal-race");
        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);
        // Await durability: the group-commit writer thread appends
        // asynchronously, so sampling the active file before the commit lands
        // races it (an empty active segment under parallel-test load).
        let (_, commit) = journal
            .apply_command(Command::DeployProcess(demo()))
            .unwrap();
        commit.blocking_wait();
        let expected = shared.uncompacted_usage();
        assert!(expected.1 > 0);
        // Interleaving: read active metadata, THEN the writer seals (rename).
        let active = fs::metadata(&shared.active_path).ok();
        fs::rename(&shared.active_path, shared.sealed_name(0)).unwrap();
        assert_eq!(shared.usage_with_active(active), expected);

        drop(journal);
        drop(shared);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1462 defect-class guard. The seal-mid-sample test above failed under
    /// parallel load because it sampled the active segment right after
    /// `apply_command`. The group-commit writer appends asynchronously, so under
    /// load the sample could see an empty file (`expected.1 == 0`). This was a
    /// hidden timing dependency in the test, not a product race: the product
    /// dedups a mid-sample seal by inode. The sync point is
    /// `Commit::blocking_wait`. This test pins the contract every on-disk
    /// sampling test relies on: once a commit resolves, its bytes are visible to
    /// `uncompacted_usage`, exactly and monotonically. It has no sleeps; it is
    /// ordered only by the commit acknowledgement.
    #[test]
    fn resolved_commit_bytes_are_visible_to_uncompacted_usage() {
        let dir = temp_dir("usage-commit-visible");
        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);

        let (_, c1) = journal
            .apply_command(Command::DeployProcess(demo()))
            .unwrap();
        c1.blocking_wait();
        let (segs1, bytes1) = shared.uncompacted_usage();
        let on_disk1 = fs::metadata(&shared.active_path).unwrap().len();
        assert_eq!(segs1, 1, "only the active segment");
        assert!(bytes1 > 0, "a resolved commit's bytes must be on disk");
        assert_eq!(bytes1, on_disk1);

        let (_, c2) = journal
            .apply_command(Command::create_instance("demo"))
            .unwrap();
        c2.blocking_wait();
        let (_, bytes2) = shared.uncompacted_usage();
        assert!(bytes2 > bytes1, "each resolved commit grows the gauge");
        assert_eq!(bytes2, fs::metadata(&shared.active_path).unwrap().len());

        drop(journal);
        drop(shared);
        let _ = fs::remove_dir_all(&dir);
    }

    // ------------------------------------------------------------------------
    // #1463: the local (non-Raft) snapshot path streams the cold/spilled set.
    // ------------------------------------------------------------------------

    /// RED for #1463: the local single-partition snapshot path
    /// (`snapshot_and_rotate` → `write_snapshot`) must never fold the whole
    /// cold/spilled set back into one in-memory [`EngineSnapshot`]. A journal
    /// with cold-spilled (wholly off-heap) instances must stream them straight
    /// from the spill store into the snapshot file — so the cold set stays
    /// off-heap through the capture — and the sealed snapshot must be the
    /// chunked sidecar framing (`format_version` 3), which a restart streams
    /// back chunk-by-chunk.
    ///
    /// Before the fix this fails on every count: `snapshot_and_rotate` folds
    /// every cold row into one in-memory snapshot (the #1337 defect class on
    /// the local path), and `write_snapshot` seals a monolithic v2 payload.
    #[test]
    fn local_snapshot_streams_cold_instances_without_folding_them_resident() {
        use nanobpmn_engine_core::Value;

        let dir = temp_dir("local-streaming-snapshot");
        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);

        let (_, deploy_commit) = journal
            .apply_command(Command::DeployProcess(demo()))
            .unwrap();
        // Order the later on-disk snapshot read after the writer's append of
        // this commit (#1477: the guard requires a sync point before any disk
        // observation that follows a discarded commit).
        deploy_commit.blocking_wait();
        let mut keys = Vec::new();
        for i in 0..4 {
            let mut vars = std::collections::BTreeMap::new();
            vars.insert("data".to_string(), Value::Str(format!("payload-{i}")));
            let events = journal
                .apply_synced(Command::create_instance_with("demo", vars))
                .unwrap();
            keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
        }

        // Shed every instance to the cold tier (wholly off-heap).
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        journal.set_cold_spill(store, 0, 0);
        assert_eq!(
            journal.force_cold_spill_all(),
            4,
            "precondition: all four instances cold"
        );
        assert_eq!(journal.cold_count(), 4);

        // The local-path capture + write. The streaming capture runs on the
        // engine thread (a consistent read); the write streams off it.
        let (capture, cold_keys, stores, covered) = journal
            .streaming_snapshot_and_rotate()
            .expect("streaming snapshot+rotate");
        assert!(covered > 0);
        assert_eq!(
            journal.cold_count(),
            4,
            "cold instances stayed off-heap through the streaming capture"
        );
        write_snapshot_streaming(&dir, capture, &cold_keys, stores, covered, &mut || Ok(()))
            .expect("write streaming snapshot");

        // The sealed snapshot is the chunked sidecar framing at the current
        // format version: header line, control frame, chunk frames, terminal
        // end frame — NOT one monolithic `PersistedSnapshot` JSON value.
        let bytes = fs::read(snap_path(&dir, covered)).unwrap();
        let text = String::from_utf8(bytes).unwrap();
        let mut lines = text.lines();
        let header = lines.next().expect("header line");
        assert!(
            header.contains(&format!(
                "\"format_version\":{PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION}"
            )),
            "chunked framing header at the current format version, got: {header}"
        );
        let control = lines.next().expect("control frame");
        assert!(
            control.contains("\"covered_events\""),
            "a control frame, not a monolithic snapshot: {control}"
        );
        assert!(
            text.contains("\"end\":true"),
            "a terminal end frame marks the clean end of stream"
        );

        // Crash/restart: the v3 snapshot + surviving tail rebuild every cold
        // instance, with payloads, through the streaming reader.
        drop(journal);
        drop(shared);
        let (reopened, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
        assert!(!recovery.fresh);
        for key in &keys {
            let inst = reopened
                .instance(*key)
                .expect("cold instance restored from the streamed snapshot");
            assert!(
                !inst.variables_spilled,
                "restored instance carries its variables (self-contained)"
            );
        }
        assert_eq!(reopened.state().processes.len(), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    /// #1476 review (stale cold routing key): a cold instance whose row is
    /// **definitively absent** from the spill store (quarantined by the capture)
    /// must not be re-captured into `cold_keys` and rejected by the streaming
    /// writer on every tick — that would block snapshots and compaction forever.
    /// The streaming rotation excludes the proven-absent key, so the write
    /// succeeds (without the lost instance) and compaction proceeds.
    #[test]
    fn streaming_rotation_excludes_a_quarantined_absent_cold_row() {
        use nanobpmn_engine_core::Value;

        let dir = temp_dir("streaming-absent-cold");
        let (mut journal, _recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");

        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("lost".to_string()));
        let events = journal
            .apply_synced(Command::create_instance_with("demo", vars))
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();

        // Cold-spill the instance, then DELETE its row out from under the index
        // (simulating a lost cold row).
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        journal.set_cold_spill(Arc::clone(&store), 0, 0);
        assert_eq!(journal.force_cold_spill_all(), 1);
        assert_eq!(journal.cold_count(), 1);
        store.forget(&[key]).expect("delete the cold row");
        assert!(
            store.try_get_cold(key).expect("read").is_none(),
            "precondition: the cold row is definitively absent"
        );

        // The capture does not peek rows on the engine actor (#3579): the
        // off-actor writer hits the lost row, fails closed and signals its key.
        let (capture, cold_keys, stores, covered) = journal
            .streaming_snapshot_and_rotate()
            .expect("first capture");
        assert!(
            write_snapshot_streaming(&dir, capture, &cold_keys, stores, covered, &mut || Ok(()))
                .is_err(),
            "the writer must not seal a snapshot missing a referenced row"
        );

        // The next rotation must quarantine the absent row (journaled
        // incident) and EXCLUDE its key, so the write succeeds and seals.
        let (capture, cold_keys, stores, covered) = journal
            .streaming_snapshot_and_rotate()
            .expect("streaming snapshot+rotate must not abort on a quarantined absent row");
        assert!(
            cold_keys.is_empty(),
            "the proven-absent cold key is excluded from the write"
        );
        write_snapshot_streaming(&dir, capture, &cold_keys, stores, covered, &mut || Ok(()))
            .expect("the write succeeds without the lost row");

        // The loss was journaled as a VariablesLost incident before the seal.
        assert!(
            journal.quarantined_orphans().contains(&key),
            "the absent cold row is quarantined"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #3579 cost ratchet: snapshot capture must make NO off-heap store reads
    /// on the engine actor while no streaming write has failed, however large
    /// the backlog and however many rows are new since the last capture (the
    /// 0.25.0 drain re-spilled ~341k rows between captures). The off-actor
    /// writer reads every row anyway and fails closed on a bad one.
    #[test]
    fn streaming_capture_makes_no_actor_reads_without_a_writer_failure() {
        use nanobpmn_engine_core::Value;

        let dir = temp_dir("streaming-incremental-validate");
        let (mut journal, _recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let create = |journal: &mut crate::journal::Journal, n: usize| {
            for i in 0..n {
                let mut vars = std::collections::BTreeMap::new();
                vars.insert("data".to_string(), Value::Str(format!("p-{i}")));
                journal
                    .apply_synced(Command::create_instance_with("demo", vars))
                    .unwrap();
            }
        };
        const BACKLOG: usize = 2_000;
        create(&mut journal, BACKLOG);
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        journal.set_cold_spill(store, 0, 0);
        assert_eq!(journal.force_cold_spill_all(), BACKLOG);

        let capture = |journal: &mut crate::journal::Journal| {
            let before = journal.offheap_validation_reads();
            let (capture, cold_keys, stores, covered) = journal
                .streaming_snapshot_and_rotate()
                .expect("streaming snapshot+rotate");
            write_snapshot_streaming(&dir, capture, &cold_keys, stores, covered, &mut || Ok(()))
                .expect("write streaming snapshot");
            journal.offheap_validation_reads() - before
        };
        assert_eq!(
            capture(&mut journal),
            0,
            "a fresh backlog costs no actor reads"
        );
        assert_eq!(
            capture(&mut journal),
            0,
            "an unchanged backlog costs no actor reads"
        );
        create(&mut journal, 3);
        assert_eq!(journal.force_cold_spill_all(), 3);
        journal.rehydrate_all_cold();
        assert_eq!(journal.force_cold_spill_all(), BACKLOG + 3);
        assert_eq!(
            capture(&mut journal),
            0,
            "rows new or re-spilled since the last capture cost no actor reads"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #3579: a cold row that goes missing after a successful snapshot is not
    /// peeked on the engine actor, so the streaming writer fails closed on it,
    /// and that failure makes the next capture re-peek the key: the lost row
    /// is quarantined and excluded, and the write succeeds.
    #[test]
    fn streaming_capture_revalidates_a_row_lost_after_validation() {
        use nanobpmn_engine_core::Value;

        let dir = temp_dir("streaming-lost-after-validate");
        let (mut journal, _recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut keys = Vec::new();
        for i in 0..2 {
            let mut vars = std::collections::BTreeMap::new();
            vars.insert("data".to_string(), Value::Str(format!("p-{i}")));
            let events = journal
                .apply_synced(Command::create_instance_with("demo", vars))
                .unwrap();
            keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
        }
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        journal.set_cold_spill(Arc::clone(&store), 0, 0);
        assert_eq!(journal.force_cold_spill_all(), 2);

        let (capture, cold_keys, stores, covered) = journal
            .streaming_snapshot_and_rotate()
            .expect("first capture");
        write_snapshot_streaming(&dir, capture, &cold_keys, stores, covered, &mut || Ok(()))
            .expect("first write");

        // Lose a validated row out from under the journal.
        store.forget(&[keys[0]]).expect("delete the cold row");

        // The capture peeks nothing on the actor; the writer fails closed.
        let (capture, cold_keys, stores, covered) = journal
            .streaming_snapshot_and_rotate()
            .expect("second capture");
        assert!(
            write_snapshot_streaming(&dir, capture, &cold_keys, stores, covered, &mut || Ok(()))
                .is_err(),
            "the writer must not seal a snapshot missing a referenced row"
        );

        // The writer's signal makes the next capture re-peek the key and sweep:
        // quarantined, excluded.
        let (capture, cold_keys, stores, covered) = journal
            .streaming_snapshot_and_rotate()
            .expect("third capture must quarantine, not abort");
        assert!(!cold_keys.contains(&keys[0]), "lost key excluded");
        assert!(cold_keys.contains(&keys[1]), "surviving key kept");
        write_snapshot_streaming(&dir, capture, &cold_keys, stores, covered, &mut || Ok(()))
            .expect("the write succeeds without the lost row");
        assert!(journal.quarantined_orphans().contains(&keys[0]));

        let _ = fs::remove_dir_all(&dir);
    }

    /// #3624: a single-partition segmented journal stamps the batches
    /// the writer forwards with their absolute log position — seeded from
    /// the recovered log, so a reopened journal stays aligned — and
    /// `read_partition_chunk` re-reads them across a seal.
    #[test]
    fn single_partition_export_positions_re_read_from_the_log() {
        let dir = temp_dir("single-chunk-reread");
        {
            let (mut journal, _) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
        }
        let (mut journal, _) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
        let shared = journal.seg_shared().expect("segmented");
        let base = shared.total_events.load(Ordering::Acquire);
        assert!(base > 0, "the reopened log already holds the deployment");
        let (tx, rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        journal.set_exporter(tx, Arc::new(AtomicU64::new(0)));
        journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        journal.snapshot_and_rotate().expect("seal");
        journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();

        let mut forwarded: Vec<Event> = Vec::new();
        let mut end = base;
        while let Ok(batch) = rx.try_recv() {
            let position = batch.position.expect("stamped");
            assert_eq!(position - batch.events.len() as u64, end);
            end = position;
            forwarded.extend(batch.events.iter().cloned());
        }
        assert_eq!(end, shared.total_events.load(Ordering::Acquire));

        let mut reread: Vec<Event> = Vec::new();
        let mut chunks = 0;
        while base + (reread.len() as u64) < end {
            let from = base + reread.len() as u64;
            reread.extend(read_partition_chunk(&shared, 0, from, end).expect("chunk"));
            chunks += 1;
        }
        assert_eq!(reread, forwarded);
        assert!(chunks >= 2, "the sealed segment and the active one");
        assert!(read_partition_chunk(&shared, 1, base, end).is_err());

        drop(journal);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4012: a snapshot adoption on a single-partition segmented journal
    /// re-seeds the export position at the adoption fence, so batches
    /// journaled after it stay stamped (re-readable from the log) and a later
    /// hard pause holds none of them in memory.
    #[test]
    fn single_partition_export_positions_resume_after_a_snapshot_adoption() {
        let dir = temp_dir("single-chunk-adopt");
        let captured = {
            let mut src = crate::journal::Journal::in_memory_partition(0);
            src.apply_synced(Command::DeployProcess(demo())).unwrap();
            src.apply_synced(Command::create_instance("demo")).unwrap();
            src.engine_snapshot()
        };
        let (mut journal, _) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = journal.seg_shared().expect("segmented");
        let (tx, rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        journal.set_exporter(tx, Arc::new(AtomicU64::new(0)));
        journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        journal
            .restore_engine_from_snapshot(captured)
            .expect("adopt");
        let fence = shared.total_events.load(Ordering::Acquire);
        journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();

        let mut after: Vec<crate::journal::ExportBatch> = Vec::new();
        let mut seen_marker = false;
        while let Ok(batch) = rx.try_recv() {
            if batch.adopted_state.is_some() {
                seen_marker = true;
            } else if seen_marker {
                after.push(batch);
            }
        }
        assert!(seen_marker, "the adoption marker reaches the exporter");
        assert!(!after.is_empty(), "post-adoption batches are forwarded");
        let mut end = fence;
        let mut forwarded: Vec<Event> = Vec::new();
        for batch in &after {
            let position = batch
                .position
                .expect("a post-adoption batch is stamped (journal-backed)");
            assert_eq!(position - batch.events.len() as u64, end);
            end = position;
            forwarded.extend(batch.events.iter().cloned());
        }
        assert_eq!(end, shared.total_events.load(Ordering::Acquire));
        let mut reread: Vec<Event> = Vec::new();
        while fence + (reread.len() as u64) < end {
            let from = fence + reread.len() as u64;
            reread.extend(read_partition_chunk(&shared, 0, from, end).expect("chunk"));
        }
        assert_eq!(reread, forwarded);

        drop(journal);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4343: a pause waits for the running write cycle and holds back the
    /// next one, which first flushes what it must not leave waiting.
    #[test]
    fn a_write_pause_falls_between_two_cycles() {
        let gate = WriteGate::default();
        let written = AtomicU64::new(0);
        let flushed = AtomicU64::new(0);
        std::thread::scope(|scope| {
            let cycle = gate.enter(|| panic!("nothing is paused"));
            let pauser = scope.spawn(|| {
                let pause = gate.pause();
                assert_eq!(written.load(Ordering::Acquire), 1, "the cycle ended first");
                pause
            });
            while gate.state.lock().unwrap().pauses == 0 {
                std::thread::yield_now();
            }
            written.store(1, Ordering::Release);
            drop(cycle);
            let pause = pauser.join().unwrap();
            let next = scope.spawn(|| {
                let _cycle = gate.enter(|| flushed.store(1, Ordering::Release));
                written.store(2, Ordering::Release);
            });
            while flushed.load(Ordering::Acquire) == 0 {
                std::thread::yield_now();
            }
            assert_eq!(written.load(Ordering::Acquire), 1, "held back");
            drop(pause);
            next.join().unwrap();
        });
        assert_eq!(written.load(Ordering::Acquire), 2);
    }

    /// #4343: a cycle that a pause holds back has always flushed first, also
    /// when the pause arrives while the cycle starts.
    #[test]
    fn a_held_back_cycle_has_always_flushed() {
        for round in 0..5_000 {
            let gate = WriteGate::default();
            use std::sync::atomic::AtomicBool;
            let (flushed, entered) = (AtomicBool::new(false), AtomicBool::new(false));
            let start = std::sync::Barrier::new(2);
            let silent = std::thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    let cycle = gate.enter(|| flushed.store(true, Ordering::Release));
                    entered.store(true, Ordering::Release);
                    drop(cycle);
                });
                start.wait();
                let pause = gate.pause();
                let held = std::time::Instant::now();
                let mut silent = false;
                while !flushed.load(Ordering::Acquire) && !entered.load(Ordering::Acquire) {
                    if held.elapsed() > std::time::Duration::from_secs(10) {
                        silent = true;
                        break;
                    }
                    std::thread::yield_now();
                }
                drop(pause);
                silent
            });
            assert!(!silent, "round {round}: held back without a flush");
        }
    }

    /// #4426: the boot path and `durable_engine_for` rebuild partitions from
    /// `recover_multi*`, and fall back to `Engine::with_partition` only for a
    /// partition the recovery does not return. A partition restored from a
    /// pre-ledger (v0.25) snapshot and then a log TAIL never reports the lost
    /// history as complete; the tail's `usage-metrics-v1` activation latch
    /// bounds its coverage start, replayed from the journal alone. A
    /// genuinely new (record-less) partition is returned by the recovery
    /// itself and stays complete.
    #[test]
    fn a_pre_ledger_snapshot_plus_tail_recovers_incomplete_usage() {
        let dir = temp_dir("pre-ledger-usage");
        {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1, 2], 3, None)
                    .expect("open multi");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).expect("p0"),
                true,
                &writer,
            );
            let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
            j0.set_exporter(tx, Arc::new(AtomicU64::new(0)));
            j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j0.apply_synced(Command::create_instance("demo")).unwrap();
            // The combined snapshot a pre-ledger release writes: its state
            // carries no `usage` field.
            let (mut snapshot, covered) = j0.snapshot_and_rotate().expect("snapshot p0");
            let mut state = serde_json::to_value(&snapshot.state).expect("state encodes");
            state
                .as_object_mut()
                .expect("state is an object")
                .remove("usage")
                .expect("the current release serializes a ledger");
            snapshot.state = serde_json::from_value(state).expect("state decodes");
            write_multi_snapshot(&dir, vec![(0, covered, snapshot)])
                .expect("write combined snapshot");
            // The tail replayed on top of the pre-ledger snapshot: a start,
            // then the idle `usage-metrics-v1` activation latch (#4426).
            j0.apply_synced(Command::create_instance("demo")).unwrap();
            j0.set_capability_activation_envelope(vec![
                nanobpmn_engine_core::USAGE_METRICS_CAPABILITY.to_string(),
            ]);
            j0.apply_synced(Command::TriggerTimers { now: 0 }).unwrap();
        }
        let recovery = recover_multi(&dir, &[0, 1, 2], 3, None).expect("recover");
        let mut ids: Vec<u64> = recovery.engines.iter().map(|(p, _)| *p).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![0, 1, 2], "every owned partition is recovered");
        for (p, engine) in &recovery.engines {
            let totals = engine.state().usage.totals(0, u64::MAX - 1);
            if *p == 0 {
                assert!(
                    totals.incomplete,
                    "p0: pre-ledger snapshot + tail: {totals:?}"
                );
                assert_eq!(
                    totals.overall().process_instances,
                    1,
                    "restored from the snapshot: only the tail's start is counted"
                );
                // The tail's latch bounds coverage, replayed from the journal
                // alone: bucket-aligned and after the tail's recorded usage.
                let ledger = &engine.state().usage;
                let start = ledger.coverage_starts_at;
                assert_ne!(start, nanobpmn_engine_core::COVERAGE_UNKNOWN, "p0");
                assert_eq!(start % nanobpmn_engine_core::USAGE_BUCKET_MS, 0);
                let last = ledger.buckets.last_key_value().map(|(k, _)| *k);
                assert!(last.is_some_and(|b| start > b), "after recorded usage");
                assert!(!ledger.totals(start, u64::MAX - 1).incomplete);
            } else {
                assert!(!totals.incomplete, "p{p}: a new partition is complete");
            }
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #3624: the shared writer stamps each export batch with its
    /// partition's journal end position, and `read_partition_chunk` re-reads
    /// exactly those events — across a seal, one segment per chunk.
    #[test]
    fn export_positions_re_read_from_the_shared_log() {
        let dir = temp_dir("partition-chunk-reread");
        let (tx, rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        let (writer, recovery) =
            crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                .expect("open multi");
        let shared = writer.seg_shared().expect("segmented");
        let mut engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        let mut j0 = crate::journal::Journal::from_engine_shared(
            0,
            engines.remove(&0).unwrap(),
            true,
            &writer,
        );
        let mut j1 = crate::journal::Journal::from_engine_shared(
            1,
            engines.remove(&1).unwrap(),
            true,
            &writer,
        );
        j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
        let (tx1, _rx1) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        j1.set_exporter(tx1, Arc::new(AtomicU64::new(0)));

        let deploy = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
        j1.install_deployment(&deploy).unwrap();
        for _ in 0..2 {
            j0.apply_synced(Command::create_instance("demo")).unwrap();
            j1.apply_synced(Command::create_instance("demo")).unwrap();
        }
        j0.streaming_snapshot_and_rotate().expect("seal");
        for _ in 0..2 {
            j1.apply_synced(Command::create_instance("demo")).unwrap();
            j0.apply_synced(Command::create_instance("demo")).unwrap();
        }
        drop(tx);

        let mut forwarded: Vec<Event> = Vec::new();
        let mut end = 0u64;
        while let Ok(batch) = rx.recv_timeout(std::time::Duration::from_secs(5)) {
            let position = batch.position.expect("stamped");
            assert_eq!(
                position - batch.events.len() as u64,
                end,
                "batches are contiguous in the partition's log"
            );
            end = position;
            forwarded.extend(batch.events.iter().cloned());
            if forwarded.len() as u64 == shared.per_partition_total[0].load(Ordering::Acquire) {
                break;
            }
        }
        assert!(end > 0);

        let mut reread: Vec<Event> = Vec::new();
        let mut chunks = 0;
        while (reread.len() as u64) < end {
            let chunk = read_partition_chunk(&shared, 0, reread.len() as u64, end).expect("chunk");
            assert!(!chunk.is_empty());
            reread.extend(chunk);
            chunks += 1;
        }
        assert_eq!(reread, forwarded);
        assert!(chunks >= 2, "the sealed segment and the active one");
        // A sub-range starts exactly at `from` and stops at `to`.
        let mid = read_partition_chunk(&shared, 0, 1, 3).expect("mid");
        assert_eq!(mid, forwarded[1..3].to_vec());
        assert!(read_partition_chunk(&shared, 0, end, end + 1).is_err());
        assert!(read_partition_chunk(&shared, 7, 0, 1).is_err());

        drop((j0, j1, writer));
        let _ = fs::remove_dir_all(&dir);
    }

    /// RED for #1463 (multi-partition arm): the combined `msnapshot.bin` write
    /// must stream every owned partition's cold set too — one partition's
    /// cold-spilled instances must not be folded into memory, and a reopen
    /// must restore them per partition.
    #[test]
    fn multi_snapshot_streams_cold_instances_without_folding_them_resident() {
        use nanobpmn_engine_core::Value;

        let dir = temp_dir("multi-streaming-snapshot");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();

        let (key0, key1) = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));

            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();

            let mut vars0 = std::collections::BTreeMap::new();
            vars0.insert("data".to_string(), Value::Str("p0-payload".to_string()));
            let e0 = j0
                .apply_synced(Command::create_instance_with("demo", vars0))
                .unwrap();
            let key0 = e0.iter().find_map(|e| e.instance_key()).unwrap();
            let mut vars1 = std::collections::BTreeMap::new();
            vars1.insert("data".to_string(), Value::Str("p1-payload".to_string()));
            let e1 = j1
                .apply_synced(Command::create_instance_with("demo", vars1))
                .unwrap();
            let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();

            // Cold-spill BOTH partitions' instances off-heap.
            let store0 = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
            let store1 = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
            j0.set_cold_spill(store0, 0, 0);
            j1.set_cold_spill(store1, 0, 0);
            assert_eq!(j0.force_cold_spill_all(), 1);
            assert_eq!(j1.force_cold_spill_all(), 1);

            let (cap0, cold0, stores0, covered0) =
                j0.streaming_snapshot_and_rotate().expect("snapshot p0");
            let (cap1, cold1, stores1, covered1) =
                j1.streaming_snapshot_and_rotate().expect("snapshot p1");
            assert_eq!(j0.cold_count(), 1, "p0 cold set stayed off-heap");
            assert_eq!(j1.cold_count(), 1, "p1 cold set stayed off-heap");

            write_multi_snapshot_streaming(
                &dir,
                vec![
                    (0, covered0, cap0, cold0, stores0, false),
                    (1, covered1, cap1, cold1, stores1, false),
                ],
                &mut || Ok(()),
            )
            .expect("write combined streaming snapshot");

            (key0, key1)
        };

        // Reopen: both partitions restore from the streamed combined snapshot.
        let recovery = recover_multi(&dir, &[0, 1], 2, None).expect("reopen multi");
        assert!(!recovery.fresh);
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        let inst0 = engines[&0]
            .instance(key0)
            .expect("partition 0 cold instance restored");
        let inst1 = engines[&1]
            .instance(key1)
            .expect("partition 1 cold instance restored");
        assert!(!inst0.variables_spilled && !inst1.variables_spilled);

        let _ = fs::remove_dir_all(&dir);
    }

    /// Builds a segmented dir whose journal prefix has been compacted away:
    /// deploy + instance -> snapshot + rotate + compaction (drops the sealed
    /// prefix) -> a second instance in the fresh active segment. Returns the dir
    /// (all writer handles dropped, ready to reopen) and both instance keys.
    /// After this, the only complete source for the compacted prefix is the
    /// snapshot — exactly the state that turns a swallowed snapshot-decode error
    /// into a key-generator rewind (issue #1065).
    fn compacted_dir_with_two_instances(tag: &str) -> (PathBuf, u64, u64) {
        let dir = temp_dir(tag);
        let (key1, key2) = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key1 = events.iter().find_map(|e| e.instance_key()).unwrap();

            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(
                compact(&shared, covered),
                1,
                "the sealed prefix is compacted"
            );
            assert!(list_sealed(&dir).unwrap().is_empty());

            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key2 = events.iter().find_map(|e| e.instance_key()).unwrap();
            (key1, key2)
        };
        (dir, key1, key2)
    }

    /// #1608 review (operator decision, option 1): builds a dir whose snapshot
    /// is PRE-#1608 in shape (no `settled_orphan_episodes`) and covers a stamped
    /// loss episode that was quarantined AND resolved, whose covered prefix
    /// was compacted into the cold archive, and whose surviving tail holds a
    /// delayed duplicate's `OrphanStampSuperseded`. Returns the dir and key.
    fn legacy_resolved_orphan_dir(tag: &str) -> (PathBuf, u64) {
        let (dir, key, _) = legacy_resolved_orphan_dir_with(tag, false);
        (dir, key)
    }

    /// Restamps the snapshot in `dir` with format 3, the one a pre-#1608 build
    /// wrote. A fixture that strips the settlement map needs it: recovery
    /// trusts a newer format to have folded the settlements (#4537).
    pub(crate) fn stamp_pre_settlement_format(dir: &Path) {
        let path = snapshot_file(dir);
        let raw = fs::read_to_string(&path).unwrap();
        let (header, body) = raw.split_once('\n').unwrap();
        let mut header: serde_json::Value = serde_json::from_str(header).unwrap();
        header["format_version"] = STREAMING_SNAPSHOT_FORMAT_VERSION.into();
        fs::write(&path, format!("{header}\n{body}")).unwrap();
    }

    /// [`legacy_resolved_orphan_dir`], optionally preceded by an OLDER
    /// archived generation (unrelated history, compacted cold before the loss
    /// episode); returns that generation's end so a test can prune it.
    fn legacy_resolved_orphan_dir_with(
        tag: &str,
        older_generation: bool,
    ) -> (PathBuf, u64, Option<u64>) {
        let built = stripped_resolved_orphan_dir(tag, older_generation);
        stamp_pre_settlement_format(&built.0);
        built
    }

    /// [`legacy_resolved_orphan_dir_with`], but the snapshot without the
    /// settlement map keeps the format this build writes.
    fn stripped_resolved_orphan_dir(
        tag: &str,
        older_generation: bool,
    ) -> (PathBuf, u64, Option<u64>) {
        let dir = temp_dir(tag);
        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let older_end = older_generation.then(|| {
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1, "older generation archived");
            covered
        });
        let events = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();
        let stale = journal
            .engine()
            .orphan_incident_stamp(key, nanobpmn_engine_core::OrphanKind::Resident)
            .expect("stamp the original report");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let fresh = journal
            .engine()
            .orphan_incident_stamp(key, nanobpmn_engine_core::OrphanKind::Resident)
            .expect("re-stamp the retry");
        let events = journal
            .apply_synced(Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(fresh),
            })
            .unwrap();
        let incident_key = events
            .iter()
            .find_map(|e| match e {
                Event::VariablesLostQuarantined { incident_key, .. } => Some(*incident_key),
                _ => None,
            })
            .expect("the retry quarantines");
        let _ = journal
            .apply_synced(Command::ResolveIncident { incident_key })
            .unwrap();
        let (mut snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
        // A pre-#1608 build never wrote the settlement map.
        assert!(!snap.state.settled_orphan_episodes.is_empty());
        snap.state.settled_orphan_episodes.clear();
        assert!(snap.state.variables_lost_quarantined.is_empty());
        write_snapshot(&dir, snap, covered).expect("write snapshot");
        assert_eq!(compact(&shared, covered), 1, "prefix archived cold");
        let events = journal
            .apply_synced(Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(stale),
            })
            .unwrap();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "the delayed duplicate applies superseded in the tail: {events:?}"
        );
        (dir, key, older_end)
    }

    /// #1608 review: the adoption backfill's hot history must (a) read the
    /// shared writer's `<partition>\t<json>` records tagged, keeping only the
    /// adopting partition's own, and (b) fold sealed segments BEFORE the
    /// active one, so a later termination in the active segment clears the
    /// quarantine an older sealed segment recorded.
    fn read_hot_retained(
        sealed: &[(u64, PathBuf)],
        (active_start, active): (u64, &Path),
        tag: Option<(u64, usize)>,
        floor: u64,
    ) -> Vec<Event> {
        let mut history = LossHistory::new(tag, floor, Vec::new());
        for (start, path) in sealed {
            history.read_sealed(*start, path);
        }
        history.read_on(active_start, active, u64::MAX).unwrap();
        history.events
    }

    #[test]
    fn hot_retained_history_is_partition_tagged_and_chronological() {
        let dir = temp_dir("hot-retained-order");
        fs::create_dir_all(&dir).unwrap();
        let line = |tag: Option<u64>, e: &Event| {
            let json = nanobpmn_engine_core::encode_record_json(e, None).expect("encode");
            match tag {
                Some(t) => format!("{t}\t{json}\n"),
                None => format!("{json}\n"),
            }
        };
        let quarantined = Event::VariablesLostQuarantined {
            instance_key: 10,
            incident_key: 99,
            episode: 8,
        };
        let terminated = Event::ProcessInstanceTerminated {
            instance_key: 10,
            terminated_at: 0,
        };
        let foreign = Event::VariablesLostQuarantined {
            instance_key: 20,
            incident_key: 98,
            episode: 3,
        };
        let sealed = dir.join("sealed.log");
        let active = dir.join("active.log");
        fs::write(
            &sealed,
            line(Some(1), &quarantined) + &line(Some(0), &foreign),
        )
        .unwrap();
        fs::write(&active, line(Some(1), &terminated)).unwrap();
        let hot = read_hot_retained(&[(0, sealed.clone())], (2, &active), Some((1, 2)), 0);
        assert_eq!(hot, vec![quarantined.clone(), terminated.clone()]);
        let mut state = nanobpmn_engine_core::State::default();
        state.backfill_settled_orphan_episodes(hot.iter());
        assert!(state.settled_orphan_episodes.is_empty());
        // Untagged single-partition format reads every record as-is.
        fs::write(&sealed, line(None, &quarantined)).unwrap();
        fs::write(&active, line(None, &terminated)).unwrap();
        let hot = read_hot_retained(&[(0, sealed.clone())], (1, &active), None, 0);
        assert_eq!(hot, vec![quarantined, terminated]);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1608 review: retained-history reads keep ONLY the loss-lifecycle
    /// variants the backfill folds (cold and hot, tagged and untagged), so
    /// recovery never holds the whole archived payload in memory — while the
    /// floor fence still uses the ORIGINAL global indices.
    #[test]
    fn retained_history_keeps_only_loss_lifecycle_events() {
        let dir = temp_dir("retained-lifecycle-only");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let line = |tag: Option<u64>, e: &Event| {
            let json = nanobpmn_engine_core::encode_record_json(e, None).expect("encode");
            match tag {
                Some(t) => format!("{t}\t{json}\n"),
                None => format!("{json}\n"),
            }
        };
        let payload = Event::IncidentResolved {
            incident_key: 1,
            instance_key: 10,
            job_key: None,
            resolved_at: 1,
            operation_reference: None,
        };
        let kept = Event::ProcessInstanceTerminated {
            instance_key: 10,
            terminated_at: 0,
        };
        let kept2 = Event::ProcessInstanceCompleted { instance_key: 11 };
        // Untagged cold [0, 3): payload, kept, payload; floor 1 keeps `kept`.
        let plain = line(None, &payload) + &line(None, &kept) + &line(None, &payload);
        fs::write(
            cold_name(&dir, 0, 3),
            deflate_all(plain.as_bytes()).unwrap(),
        )
        .unwrap();
        assert_eq!(read_cold_retained(&dir, None, 1), vec![kept.clone()]);
        assert_eq!(read_cold_retained(&dir, None, 2), Vec::<Event>::new());
        // Tagged cold: same, demuxed.
        fs::remove_file(cold_name(&dir, 0, 3)).unwrap();
        let tagged = line(Some(1), &payload) + &line(Some(1), &kept) + &line(Some(0), &kept2);
        fs::write(
            cold_name(&dir, 0, 3),
            deflate_all(tagged.as_bytes()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            read_cold_retained(&dir, Some((1, 2)), 0),
            vec![kept.clone()]
        );
        // Hot, untagged and tagged.
        let sealed = dir.join("sealed.log");
        let active = dir.join("active.log");
        fs::write(&sealed, line(None, &payload) + &line(None, &kept)).unwrap();
        fs::write(&active, line(None, &payload) + &line(None, &kept2)).unwrap();
        let hot = read_hot_retained(&[(0, sealed.clone())], (2, &active), None, 1);
        assert_eq!(hot, vec![kept.clone(), kept2.clone()]);
        fs::write(&sealed, line(Some(0), &payload) + &line(Some(0), &kept)).unwrap();
        fs::write(&active, line(Some(0), &payload)).unwrap();
        let hot = read_hot_retained(&[(0, sealed.clone())], (2, &active), Some((0, 2)), 0);
        assert_eq!(hot, vec![kept]);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1608 review: the backfill floor excludes every event below it from the
    /// retained history (tagged and untagged), only ever rises, and fails
    /// CLOSED on a malformed file.
    #[test]
    fn backfill_floor_fences_retained_history_and_fails_closed() {
        let dir = temp_dir("backfill-floor");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let ev = |k: u64| Event::ProcessInstanceTerminated {
            instance_key: k,
            terminated_at: 0,
        };
        let line = |tag: Option<u64>, e: &Event| {
            let json = nanobpmn_engine_core::encode_record_json(e, None).expect("encode");
            match tag {
                Some(t) => format!("{t}\t{json}\n"),
                None => format!("{json}\n"),
            }
        };
        let sealed = dir.join("sealed.log");
        let active = dir.join("active.log");
        // Untagged: sealed [0, 2), active [2, 3); floor 1 drops event 0 only.
        fs::write(&sealed, line(None, &ev(0)) + &line(None, &ev(1))).unwrap();
        fs::write(&active, line(None, &ev(2))).unwrap();
        let hot = read_hot_retained(&[(0, sealed.clone())], (2, &active), None, 1);
        assert_eq!(hot, vec![ev(1), ev(2)]);
        // Tagged: the floor is a GLOBAL index, applied before the demux.
        fs::write(&sealed, line(Some(1), &ev(0)) + &line(Some(0), &ev(1))).unwrap();
        fs::write(&active, line(Some(1), &ev(2))).unwrap();
        let hot = read_hot_retained(&[(0, sealed.clone())], (2, &active), Some((1, 2)), 2);
        assert_eq!(hot, vec![ev(2)]);
        // Floor file: absent -> 0, only rises, per partition, malformed -> MAX.
        assert_eq!(read_backfill_floor(&dir, Some(1)), 0);
        raise_backfill_floor(&dir, Some(1), 7).unwrap();
        raise_backfill_floor(&dir, Some(1), 3).unwrap();
        assert_eq!(read_backfill_floor(&dir, Some(1)), 7);
        assert_eq!(read_backfill_floor(&dir, Some(0)), 0);
        fs::write(backfill_floor_path(&dir, None), "garbage").unwrap();
        assert_eq!(read_backfill_floor(&dir, None), u64::MAX);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1608 review: rolling pruning removes the OLDEST archive generation,
    /// so the retained cold run no longer starts at 0 — but it still holds
    /// the resolved episode, and the backfill must use it (the migrator's
    /// zero-based completeness gate stays strict; see `read_cold_retained`).
    #[test]
    fn recover_backfills_settlement_after_partial_cold_pruning() {
        let (dir, key, older_end) =
            legacy_resolved_orphan_dir_with("legacy-settle-partial-prune", true);
        let older_end = older_end.expect("older generation");
        assert_eq!(prune_cold_archive(&dir, older_end), 1, "oldest gen pruned");
        assert!(read_cold_prefix(&dir).unwrap().0.is_empty());
        let (reopened, _) = crate::journal::Journal::open_segmented(&dir).expect("reopen");
        let state = reopened.engine().state();
        assert!(
            state.pending_orphan_supersedes.is_empty(),
            "the retained generation settles the resolved episode"
        );
        assert!(state.settled_orphan_episodes.contains_key(&key));
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4537: a start under a snapshot whose writer folded the loss lifecycle
    /// must not decode the cold archive, which takes about 20 s per GB. The
    /// missing map would come back if it did.
    #[test]
    fn recover_leaves_the_cold_archive_alone_under_a_folded_snapshot() {
        let (dir, key, _) = stripped_resolved_orphan_dir("folded-snapshot-no-cold", false);
        let (engine, _) = recover(&dir).expect("recover");
        assert!(
            !engine.state().settled_orphan_episodes.contains_key(&key),
            "the cold archive was decoded"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn recover_backfills_settlement_for_a_legacy_snapshot_from_retained_history() {
        let (dir, key) = legacy_resolved_orphan_dir("legacy-settle-retained");
        let (reopened, _) = crate::journal::Journal::open_segmented(&dir).expect("reopen");
        let state = reopened.engine().state();
        assert!(
            state.pending_orphan_supersedes.is_empty(),
            "retained history settles the resolved episode: no new VariablesLost"
        );
        assert!(state.settled_orphan_episodes.contains_key(&key));
        let _ = fs::remove_dir_all(&dir);
    }

    // The documented residual window: the covered prefix was pruned, so the
    // duplicate is recorded pending exactly once (one extra, resolvable
    // `VariablesLost`), and the instance itself survives (no data loss).
    #[test]
    fn recover_with_pruned_history_leaves_one_resolvable_extra_report() {
        let (dir, key) = legacy_resolved_orphan_dir("legacy-settle-pruned");
        let covered = cold_archive_span(&dir).unwrap().expect("archived").1;
        assert_eq!(prune_cold_archive(&dir, covered), 1);
        let (reopened, _) = crate::journal::Journal::open_segmented(&dir).expect("reopen");
        let state = reopened.engine().state();
        assert_eq!(
            state
                .pending_orphan_supersedes
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            vec![key],
        );
        assert!(reopened.instance(key).is_some(), "no data loss");
        let _ = fs::remove_dir_all(&dir);
    }

    /// Recursively copies `src` into a fresh `dst` (test fixture cloning).
    fn copy_dir_all(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).unwrap();
        for e in fs::read_dir(src).unwrap().flatten() {
            let to = dst.join(e.file_name());
            if e.file_type().unwrap().is_dir() {
                copy_dir_all(&e.path(), &to);
            } else {
                fs::copy(e.path(), &to).unwrap();
            }
        }
    }

    /// #4066: when the directory sync after the `msnapshot.bin` rename fails,
    /// the write errors, the new fsynced checkpoint stays in place, and the
    /// caller does not compact. A crash may leave EITHER the old or the new
    /// checkpoint; recovery from each must rebuild the full history.
    #[test]
    fn failed_multi_dir_sync_recovers_from_old_or_new_checkpoint() {
        let dir = temp_dir("multi-dirsync-fail");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        let (keys, old_bytes) = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let seg = Arc::clone(&recovery.shared);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            let deploy = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy).unwrap();
            let mut keys: Vec<(u64, nanobpmn_engine_core::Key)> = Vec::new();
            let mut create = |j: &mut crate::journal::Journal, p: u64| {
                let events = j.apply_synced(Command::create_instance("demo")).unwrap();
                keys.push((p, events.iter().find_map(|e| e.instance_key()).unwrap()));
            };
            create(&mut j0, 0);
            create(&mut j1, 1);

            // The OLD checkpoint: written, synced, and compacted normally.
            let (s0, c0) = j0.snapshot_and_rotate().unwrap();
            let (s1, c1) = j1.snapshot_and_rotate().unwrap();
            write_multi_snapshot(&dir, vec![(0, c0, s0), (1, c1, s1)]).expect("old checkpoint");
            let _ = compact_multi(&seg, &[c0, c1], &[u64::MAX; 2]);
            let old_bytes = fs::read(dir.join(MULTI_SNAP_NAME)).unwrap();

            create(&mut j0, 0);
            create(&mut j1, 1);

            // The NEW checkpoint: the rename lands, the dir sync fails.
            let (s0, c0) = j0.snapshot_and_rotate().unwrap();
            let (s1, c1) = j1.snapshot_and_rotate().unwrap();
            // The barrier also runs before the rename, to make the preserved
            // old checkpoint durable (#4065): only the call that finds the new
            // body in place fails.
            let (mut before_rename, mut after_rename) = (0, 0);
            let err =
                write_multi_snapshot_with_barrier(&dir, vec![(0, c0, s0), (1, c1, s1)], |path| {
                    if fs::read(path)? == old_bytes {
                        before_rename += 1;
                        return Ok(());
                    }
                    after_rename += 1;
                    Err(io::Error::other("injected dir sync failure"))
                })
                .expect_err("a failed dir barrier is surfaced");
            assert_eq!((before_rename, after_rename), (1, 1));
            assert!(err.to_string().contains("injected dir sync failure"));
            let new_bytes = fs::read(dir.join(MULTI_SNAP_NAME)).unwrap();
            assert_ne!(new_bytes, old_bytes, "the new checkpoint stays in place");
            let prev = crate::snapstream::previous_checkpoint_path(&dir.join(MULTI_SNAP_NAME));
            assert_eq!(fs::read(prev).unwrap(), old_bytes, "the old one is kept");
            // The caller contract: no compact_multi after an Err.
            (keys, old_bytes)
        };

        let check = |d: &Path, which: &str| {
            let recovery = recover_multi(d, &[0, 1], 2, None).expect("recover");
            let engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            for (p, key) in &keys {
                assert!(
                    engines[p].instance(*key).is_some(),
                    "{which} checkpoint: partition {p} lost instance {key}"
                );
            }
        };
        // Crash outcome 1: the new checkpoint survived.
        let new_dir = temp_dir("multi-dirsync-fail-new");
        let _ = fs::remove_dir_all(&new_dir);
        copy_dir_all(&dir, &new_dir);
        check(&new_dir, "new");
        // Crash outcome 2: the directory entry rolled back to the old one.
        fs::write(dir.join(MULTI_SNAP_NAME), &old_bytes).unwrap();
        check(&dir, "old");

        let _ = fs::remove_dir_all(&new_dir);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1608 review (multi-partition arm of the operator decision): the
    /// `recover_multi_scoped` backfill must fold each partition's OWN retained
    /// covered prefix — the cold-archived frames tagged to that partition plus
    /// its surviving hot prefix below the snapshot boundary (`skip_b`) — never
    /// a sibling's history. Two partitions each carry a resolved legacy loss
    /// episode (covered, cold-archived) and a delayed duplicate in the tail:
    /// recovery must settle BOTH from retained history, with no cross-tag leak.
    #[test]
    fn recover_multi_backfills_settlement_per_partition_from_retained_history() {
        let dir = temp_dir("legacy-settle-multi");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();

        let (key0, key1) = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let seg = Arc::clone(&recovery.shared);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));

            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();

            // Each partition: original report, retry, quarantine, resolve —
            // a legacy resolved loss episode per partition.
            let episode = |j: &mut crate::journal::Journal| {
                let events = j.apply_synced(Command::create_instance("demo")).unwrap();
                let key = events.iter().find_map(|e| e.instance_key()).unwrap();
                let stale = j
                    .engine()
                    .orphan_incident_stamp(key, nanobpmn_engine_core::OrphanKind::Resident)
                    .expect("stamp the original report");
                let _ = j.apply_synced(Command::create_instance("demo")).unwrap();
                let fresh = j
                    .engine()
                    .orphan_incident_stamp(key, nanobpmn_engine_core::OrphanKind::Resident)
                    .expect("re-stamp the retry");
                let events = j
                    .apply_synced(Command::QuarantineOffheapOrphan {
                        instance_key: key,
                        stamp: Some(fresh),
                    })
                    .unwrap();
                let incident_key = events
                    .iter()
                    .find_map(|e| match e {
                        Event::VariablesLostQuarantined { incident_key, .. } => Some(*incident_key),
                        _ => None,
                    })
                    .expect("the retry quarantines");
                let _ = j
                    .apply_synced(Command::ResolveIncident { incident_key })
                    .unwrap();
                (key, stale)
            };
            let (key0, stale0) = episode(&mut j0);
            let (key1, stale1) = episode(&mut j1);
            assert_eq!(nanobpmn_engine_core::partition_of(key0), 0);
            assert_eq!(nanobpmn_engine_core::partition_of(key1), 1);

            // Snapshot both partitions and strip the settlement map to the
            // pre-#1608 shape, then archive the covered prefix cold.
            let (mut snap0, covered0) = j0.snapshot_and_rotate().expect("snapshot p0");
            let (mut snap1, covered1) = j1.snapshot_and_rotate().expect("snapshot p1");
            assert!(!snap0.state.settled_orphan_episodes.is_empty());
            assert!(!snap1.state.settled_orphan_episodes.is_empty());
            snap0.state.settled_orphan_episodes.clear();
            snap1.state.settled_orphan_episodes.clear();
            write_multi_snapshot(&dir, vec![(0, covered0, snap0), (1, covered1, snap1)])
                .expect("write combined snapshot");
            assert_eq!(
                compact_multi(&seg, &[covered0, covered1], &[u64::MAX; 2]),
                1,
                "the sealed prefix is archived cold"
            );

            // The delayed duplicate of each partition's ORIGINAL report lands
            // in the surviving tail (superseded — the episode is long over).
            for (j, key, stale) in [(&mut j0, key0, stale0), (&mut j1, key1, stale1)] {
                let events = j
                    .apply_synced(Command::QuarantineOffheapOrphan {
                        instance_key: key,
                        stamp: Some(stale),
                    })
                    .unwrap();
                assert!(
                    events
                        .iter()
                        .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
                    "the delayed duplicate applies superseded in the tail: {events:?}"
                );
            }
            (key0, key1)
        };

        let recovery = recover_multi(&dir, &[0, 1], 2, None).expect("reopen multi");
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        for (p, key) in [(0u64, key0), (1u64, key1)] {
            let state = engines[&p].state();
            assert!(
                state.pending_orphan_supersedes.is_empty(),
                "partition {p}: retained history settles the resolved episode"
            );
            assert!(
                state.settled_orphan_episodes.contains_key(&key),
                "partition {p}: its own covered prefix backfilled the episode"
            );
            assert!(
                engines[&p].instance(key).is_some(),
                "partition {p}: no data loss"
            );
        }
        // No cross-tag leak: partition 0's map holds only its own instance.
        assert_eq!(engines[&0].state().settled_orphan_episodes.len(), 1);
        assert_eq!(engines[&1].state().settled_orphan_episodes.len(), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    /// Returns the path of the (single) persisted snapshot file in `dir`.
    fn snapshot_file(dir: &Path) -> PathBuf {
        fs::read_dir(dir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .find(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .and_then(is_snap_file)
                    .is_some()
            })
            .expect("a snapshot file exists")
    }

    // NOTE (merge of epic/snapshot-durability → main): the former
    // `recover_rejects_a_present_but_undeserializable_snapshot` test was removed
    // here. It asserted the pre-epic contract (an undeserializable snapshot must
    // ABORT recovery). This epic supersedes that contract: a present-but-
    // undeserializable snapshot (schema drift) is now MIGRATED by replaying the
    // full history (cold archive + surviving tail) and rewriting a fresh in-format
    // snapshot, failing closed only on a genuine gap. That behaviour — including
    // the #1065 no-rewind guarantee — is owned by
    // `incompatible_snapshot_migrates_by_replay_preserving_key_high_water` and
    // `migration_fails_closed_on_pruned_gap`.

    /// RED/GREEN for the #1065 defect (raised in the #1066 review): a snapshot that is
    /// present but *unreadable by the OS* (e.g. wrong permissions) must fail loud **with
    /// the underlying OS error preserved** — operators need the actionable
    /// cause (e.g. `PermissionDenied`), not a re-mapped `InvalidData` that looks
    /// like schema drift.
    #[test]
    fn recover_reports_the_os_cause_for_an_unreadable_snapshot() {
        let (dir, _key1, _key2) = compacted_dir_with_two_instances("unreadable-snap");
        let snap = snapshot_file(&dir);
        let unreadable = Unreadable::new(&snap);

        let err = match crate::journal::Journal::open_segmented(&dir) {
            Ok(_) => {
                panic!("recovery must refuse an unreadable snapshot, not rewind the key space")
            }
            Err(e) => e,
        };
        assert_eq!(
            err.raw_os_error(),
            Some(Unreadable::OS_ERROR),
            "the OS error must survive the fail-loud wrapping: {err}"
        );

        drop(unreadable);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Same guard for the multi-partition snapshot path: a present-but-unreadable
    /// multi-snapshot must fail loud with the OS error preserved.
    #[test]
    fn load_multi_snapshot_reports_the_os_cause_for_an_unreadable_file() {
        let dir = temp_dir("unreadable-msnap");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(MULTI_SNAP_NAME);
        fs::write(&path, b"opaque").unwrap();
        let unreadable = Unreadable::new(&path);

        let err = load_multi_snapshot(&dir)
            .expect_err("an unreadable multi-snapshot must fail loud, not vanish");
        assert_eq!(
            err.raw_os_error(),
            Some(Unreadable::OS_ERROR),
            "the OS error must survive the fail-loud wrapping: {err}"
        );

        drop(unreadable);
        let _ = fs::remove_dir_all(&dir);
    }

    // NOTE (merge of epic/snapshot-durability → main): the former
    // `recover_rejects_a_compacted_journal_with_no_snapshot` test was removed
    // here. It asserted the pre-epic contract (a compacted journal with no
    // snapshot must ABORT). This epic supersedes it: with no snapshot over a
    // compacted journal, recovery RECONSTRUCTS from the cold archive (+ surviving
    // tail), failing closed only when the cold archive cannot cover the gap. That
    // split contract is owned by `no_snapshot_over_compacted_journal_reconstructs_from_cold`
    // (reconstructs) and `no_snapshot_over_pruned_journal_fails_closed` (fails closed).

    /// RED/GREEN for the round-2 senior finding: a compacted journal with a
    /// *loadable but stale* snapshot — one whose `covered_events` sits **below**
    /// the compaction floor (`covered < first_index`) — must fail loud too. This
    /// is the same #1065 rewind reached through an older-than-floor snapshot
    /// instead of a missing/corrupt one: the newest snapshot is lost after
    /// compaction, an older one survives, `covered.saturating_sub(first_index)`
    /// clamps `skip` to 0, and the compacted `[covered, first_index)` window is
    /// silently dropped. The old `snapshot.is_none()` guard waved it straight
    /// through.
    #[test]
    fn recover_rejects_a_stale_snapshot_below_the_compaction_floor() {
        let (dir, _key1, _key2) = compacted_dir_with_two_instances("stale-snap");

        // Rewrite the surviving snapshot so it still deserializes but reports a
        // `covered_events` below the compaction floor (0 < first_index). At v3
        // the covered count lives in the streaming control frame (line 2), so
        // rewrite it there — the stale-floor guard, not a decode failure, is
        // what must reject it.
        let path = snapshot_file(&dir);
        rewrite_streaming_covered_events(&path, 0);

        let err = match crate::journal::Journal::open_segmented(&dir) {
            Ok(_) => panic!(
                "recovery must refuse a stale snapshot below the compaction floor, not rewind the key space"
            ),
            Err(e) => e,
        };
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let _ = fs::remove_dir_all(&dir);
    }

    /// GREEN guard against the key rewind itself: a *valid* snapshot recovery
    /// preserves the key high-water, so the next minted instance key is strictly
    /// greater than the last one minted before the restart — never a rewound low
    /// key like the incident's `41`.
    #[test]
    fn recover_preserves_the_key_high_water_across_a_valid_snapshot() {
        let (dir, key1, key2) = compacted_dir_with_two_instances("high-water");
        assert!(key2 > key1);

        let next_key = {
            let (mut reopened, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
            assert!(!recovery.fresh);
            assert!(reopened.instance(key1).is_some(), "snapshot restores key1");
            assert!(
                reopened.instance(key2).is_some(),
                "active tail restores key2"
            );
            let events = reopened
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            events.iter().find_map(|e| e.instance_key()).unwrap()
        };
        assert!(
            next_key > key2,
            "the key generator must not rewind across recovery: minted {next_key} <= prior {key2}"
        );

        let _ = fs::remove_dir_all(&dir);
    }
    /// #3270: compaction must not hold the sealed-segment registry lock while
    /// it archives (decodes + deflates) a segment — that can take minutes on a
    /// multi-GB segment and stalled every other registry user meanwhile.
    #[test]
    fn compaction_does_not_hold_the_sealed_registry_across_the_archive() {
        let dir = temp_dir("compact-unlocked");
        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let (_snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
        let archived = std::cell::Cell::new(0usize);
        let removed = compact_prefix_with(
            &shared,
            |seg| seg.end <= covered,
            |seg| {
                assert!(
                    shared.sealed.try_lock().is_ok(),
                    "sealed registry is locked during the archive"
                );
                archived.set(archived.get() + 1);
                archive_cold_segment(&shared.dir, &seg.path, seg.start, seg.end)
            },
        );
        assert_eq!((removed, archived.get()), (1, 1));
        assert!(shared.sealed.lock().unwrap().is_empty());
        drop(journal);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A failed archive keeps that segment and every later one (never a gap).
    #[test]
    fn compaction_keeps_the_segment_whose_archive_fails() {
        let dir = temp_dir("compact-archive-fail");
        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let (_snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
        let removed = compact_prefix_with(
            &shared,
            |seg| seg.end <= covered,
            |_| Err(io::Error::other("injected")),
        );
        assert_eq!(removed, 0);
        let sealed = shared.sealed.lock().unwrap();
        assert_eq!(sealed.len(), 1);
        assert!(sealed[0].path.exists(), "the hot segment must survive");
        drop(sealed);
        drop(journal);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #3270: the sustained-backlog stall. While a compaction cycle holds the
    /// checkpoint permit and is stuck archiving a (multi-GB, in production)
    /// sealed segment, the writer must keep appending, acking durable writes and
    /// sealing (snapshot + rotate) under load. On `main` the archive ran under
    /// the sealed-registry lock, so the writer's next seal blocked on it and every
    /// later append's durable ack stalled until the archive finished.
    #[test]
    fn appends_acks_and_seals_progress_while_compaction_archives() {
        use std::sync::mpsc;
        use std::time::Duration;

        let dir = temp_dir("compact-concurrent");
        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        // A backlog of sealed segments, all covered by the latest snapshot.
        let mut covered = 0;
        for _ in 0..3 {
            for _ in 0..20 {
                let _ = journal
                    .apply_synced(Command::create_instance("demo"))
                    .unwrap();
            }
            covered = journal.snapshot_and_rotate().expect("snapshot+rotate").1;
        }
        assert_eq!(shared.sealed.lock().unwrap().len(), 3);

        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let compactor = {
            let shared = Arc::clone(&shared);
            std::thread::spawn(move || {
                let _permit = shared.try_checkpoint_permit().expect("gate free");
                let release = std::sync::Mutex::new(Some(release_rx));
                compact_prefix_with(
                    &shared,
                    |seg| seg.end <= covered,
                    |seg| {
                        // The first archive stands in for a minutes-long
                        // multi-GB deflate: hold it until the load has run.
                        if let Some(rx) = release.lock().unwrap().take() {
                            let _ = entered_tx.send(());
                            let _ = rx.recv_timeout(Duration::from_secs(60));
                        }
                        archive_cold_segment(&shared.dir, &seg.path, seg.start, seg.end)
                    },
                )
            })
        };
        entered_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("compaction reached the archive");
        assert!(
            shared.try_checkpoint_permit().is_none(),
            "compaction holds the checkpoint gate"
        );

        // Sustained load on another thread: durable appends plus snapshot +
        // rotate (each rotate seals a segment: the writer's registry write).
        let (done_tx, done_rx) = mpsc::channel();
        let load = std::thread::spawn(move || {
            for _ in 0..3 {
                for _ in 0..20 {
                    let _ = journal
                        .apply_synced(Command::create_instance("demo"))
                        .unwrap();
                }
                let _ = journal.snapshot_and_rotate().expect("snapshot+rotate");
            }
            let _ = done_tx.send(());
            journal
        });
        let progressed = done_rx.recv_timeout(Duration::from_secs(30));
        let _ = release_tx.send(());
        let removed = compactor.join().unwrap();
        let journal = load.join().unwrap();
        assert!(
            progressed.is_ok(),
            "appends/acks/seals stalled while compaction archived"
        );
        assert_eq!(removed, 3);
        // The three segments sealed under load survive compaction's drop.
        assert_eq!(shared.sealed.lock().unwrap().len(), 3);
        drop(journal);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_respects_the_watermark() {
        let dir = temp_dir("watermark");

        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);

        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (_snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
        assert_eq!(shared.sealed.lock().unwrap().len(), 1);

        // A watermark of 0 (read model has exported nothing) removes nothing.
        assert_eq!(compact(&shared, 0), 0);
        assert_eq!(shared.sealed.lock().unwrap().len(), 1);

        // Just below the segment boundary: still retained.
        assert_eq!(compact(&shared, covered - 1), 0);
        assert_eq!(shared.sealed.lock().unwrap().len(), 1);

        // At the boundary: removed.
        assert_eq!(compact(&shared, covered), 1);
        assert!(shared.sealed.lock().unwrap().is_empty());

        drop(journal);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Recovery from snapshot + tail reconstructs exactly the same engine state
    /// as a full replay of every event (segment roundtrip + snapshot fidelity).
    #[test]
    fn boot_from_snapshot_matches_full_replay() {
        let dir = temp_dir("fidelity");

        let (keys, all_events) = {
            let (mut journal, _recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let deploy_events = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let mut keys = Vec::new();
            let mut all_events: Vec<Event> = deploy_events.iter().cloned().collect();
            for _ in 0..5 {
                let events = journal
                    .apply_synced(Command::create_instance("demo"))
                    .unwrap();
                keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
                all_events.extend(events.iter().cloned());
            }
            // Snapshot + rotate midway, so recovery must fuse snapshot + tail.
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            // A couple more instances after the snapshot boundary.
            for _ in 0..2 {
                let events = journal
                    .apply_synced(Command::create_instance("demo"))
                    .unwrap();
                keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
                all_events.extend(events.iter().cloned());
            }
            (keys, all_events)
        };

        // Full-replay reference engine.
        let reference = Engine::replay_partition(0, all_events);

        // Snapshot+tail recovery via reopen.
        let (journal, _recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");

        for key in &keys {
            assert_eq!(
                journal.instance(*key).is_some(),
                reference.instance(*key).is_some(),
                "instance {key:?} presence must match full replay"
            );
        }
        assert_eq!(
            journal.state().processes.len(),
            reference.state().processes.len()
        );

        drop(journal);
        let _ = fs::remove_dir_all(&dir);
    }

    /// End-to-end multi-partition bounded-disk cycle: two partitions share one
    /// segmented WAL; a snapshot of every partition + a combined snapshot lets
    /// per-partition compaction drop the sealed prefix, and a reopen restores
    /// every partition's instances from the combined snapshot.
    #[test]
    fn multi_partition_snapshot_compaction_and_recovery() {
        let dir = temp_dir("multi-roundtrip");
        // Keep the exporter receiver alive so shared writes have a wired cell.
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();

        let (key0, key1) = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let seg = Arc::clone(&recovery.shared);
            assert!(recovery.fresh);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));

            // Deploy on partition 0, replicate the definition in-memory to p1.
            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();

            let e0 = j0.apply_synced(Command::create_instance("demo")).unwrap();
            let key0 = e0.iter().find_map(|e| e.instance_key()).unwrap();
            let e1 = j1.apply_synced(Command::create_instance("demo")).unwrap();
            let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();
            assert_eq!(nanobpmn_engine_core::partition_of(key1), 1);

            // Snapshot each partition (each seals the shared active segment; only
            // the first seal produces a non-empty sealed segment).
            let (snap0, covered0) = j0.snapshot_and_rotate().expect("snapshot p0");
            let (snap1, covered1) = j1.snapshot_and_rotate().expect("snapshot p1");
            assert_eq!(seg.sealed.lock().unwrap().len(), 1);

            write_multi_snapshot(&dir, vec![(0, covered0, snap0), (1, covered1, snap1)])
                .expect("write combined snapshot");

            // Below partition 1's watermark: retained (the snapshot for p1 does
            // not yet subsume its events in the sealed segment).
            let held_back = [covered0, covered1.saturating_sub(1)];
            assert_eq!(compact_multi(&seg, &held_back, &[u64::MAX; 2]), 0);
            assert_eq!(seg.sealed.lock().unwrap().len(), 1);

            // With every partition's watermark met AND the read model past the
            // segment: compacted away.
            let covered = [covered0, covered1];
            // Snapshot subsumes the segment for every partition, but p1's
            // read-model shard has not yet projected its events in the segment:
            // the per-partition export gate keeps it.
            let exported_lag = [u64::MAX, covered1.saturating_sub(1)];
            assert_eq!(compact_multi(&seg, &covered, &exported_lag), 0);
            assert_eq!(seg.sealed.lock().unwrap().len(), 1);
            assert_eq!(compact_multi(&seg, &covered, &[u64::MAX; 2]), 1);
            assert!(seg.sealed.lock().unwrap().is_empty());

            (key0, key1)
        };

        // Reopen: both partitions restore purely from the combined snapshot (the
        // sealed prefix was compacted off disk).
        let recovery = recover_multi(&dir, &[0, 1], 2, None).expect("reopen multi");
        assert!(!recovery.fresh);
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        assert!(
            engines[&0].instance(key0).is_some(),
            "partition 0 instance restored from snapshot"
        );
        assert!(
            engines[&1].instance(key1).is_some(),
            "partition 1 instance restored from snapshot"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// RED/GREEN for the multi-partition arm of the round-2 senior finding: a
    /// compacted shared journal whose combined snapshot loads but is *stale for
    /// one owned partition* (`covered < pp_base[p]`) must fail loud. Reached
    /// exactly as #1065 per shard: `covered.saturating_sub(base_p)` clamps that
    /// partition's `skip` to 0, replaying only its surviving tail across the
    /// compacted gap and rewinding its key generator. The old `combined.is_none()`
    /// guard only caught a wholly-absent multi-snapshot, not a per-partition gap.
    #[test]
    fn recover_multi_rejects_a_stale_partition_snapshot_below_the_compaction_floor() {
        let dir = temp_dir("multi-stale-snap");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();

        {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let seg = Arc::clone(&recovery.shared);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));

            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();
            let _ = j0.apply_synced(Command::create_instance("demo")).unwrap();
            let _ = j1.apply_synced(Command::create_instance("demo")).unwrap();

            let (snap0, covered0) = j0.snapshot_and_rotate().expect("snapshot p0");
            let (snap1, covered1) = j1.snapshot_and_rotate().expect("snapshot p1");
            write_multi_snapshot(&dir, vec![(0, covered0, snap0), (1, covered1, snap1)])
                .expect("write combined snapshot");
            assert_eq!(
                compact_multi(&seg, &[covered0, covered1], &[u64::MAX; 2]),
                1,
                "the sealed prefix is compacted for both partitions"
            );
            assert!(seg.sealed.lock().unwrap().is_empty());
        }

        // Simulate the loadable-but-stale case: rewrite partition 1's control
        // frame so its `covered` sits below the compaction floor (0 <
        // pp_base[1]). At v3 each partition's covered count lives in its
        // streaming control frame, so rewrite it there — the per-partition
        // stale-floor guard is what must reject it.
        rewrite_multi_streaming_covered(&dir.join(MULTI_SNAP_NAME), 1, 0);

        let err = recover_multi(&dir, &[0, 1], 2, None)
            .err()
            .expect("recovery must refuse a stale partition snapshot, not rewind the key space");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn multi_partition_recovery_fuses_snapshot_and_tail() {
        let dir = temp_dir("multi-tail");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();

        let (pre0, post1) = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));

            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();

            // Pre-snapshot instance on partition 0.
            let e0 = j0.apply_synced(Command::create_instance("demo")).unwrap();
            let pre0 = e0.iter().find_map(|e| e.instance_key()).unwrap();

            let (snap0, covered0) = j0.snapshot_and_rotate().expect("snapshot p0");
            let (snap1, covered1) = j1.snapshot_and_rotate().expect("snapshot p1");
            write_multi_snapshot(&dir, vec![(0, covered0, snap0), (1, covered1, snap1)])
                .expect("write combined snapshot");

            // Post-snapshot instance on partition 1 (lands in the fresh active
            // tail, not covered by any snapshot). Await its commit so the write
            // is durable before we drop the writer and recover (otherwise it
            // races the background group-commit thread).
            let (e1, commit) = j1.apply_command(Command::create_instance("demo")).unwrap();
            let post1 = e1.iter().find_map(|e| e.instance_key()).unwrap();
            commit.blocking_wait();

            (pre0, post1)
        };

        let recovery = recover_multi(&dir, &[0, 1], 2, None).expect("reopen multi");
        assert!(!recovery.fresh);
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        assert!(
            engines[&0].instance(pre0).is_some(),
            "pre-snapshot instance from snapshot"
        );
        assert!(
            engines[&1].instance(post1).is_some(),
            "post-snapshot instance from the surviving tail"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// Lean-snapshot recovery: with an authoritative var store wired, the
    /// periodic checkpoint captures a **control-only** snapshot (no variables) and
    /// writes the variable delta to the store. Recovery must fuse the control
    /// snapshot + the store's variables + the journal tail so the restored
    /// variables exactly match a full replay — including a `SetVariables` applied
    /// AFTER the checkpoint (which merges onto the store's base on replay).
    #[test]
    fn lean_snapshot_recovery_matches_full_replay() {
        use std::collections::BTreeMap;

        use nanobpmn_engine_core::Value;

        let dir = temp_dir("lean-roundtrip");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        // Authoritative, boot-surviving store. In-process the same Arc models the
        // durable store surviving the journal reopen.
        let varstore = Arc::new(crate::varstore::VarStore::open(None).expect("open var store"));

        let key = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, Some(&varstore))
                    .expect("open multi");
            assert!(recovery.fresh);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            // Lean mode: the store is authoritative for variables on both journals.
            j0.set_varstore(Arc::clone(&varstore));
            j1.set_varstore(Arc::clone(&varstore));

            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();

            // Create with initial variables, then merge a second batch — all
            // BEFORE the checkpoint (so they live only in the store + control
            // snapshot, never in a variable-bearing snapshot).
            let mut init = BTreeMap::new();
            init.insert("a".to_string(), Value::Int(1i64));
            let e0 = j0
                .apply_synced(Command::create_instance_with("demo", init))
                .unwrap();
            let key = e0.iter().find_map(|e| e.instance_key()).unwrap();
            let mut pre = BTreeMap::new();
            pre.insert("b".to_string(), Value::Int(2i64));
            let _ = j0.apply_synced(Command::set_variables(key, pre)).unwrap();

            // Lean checkpoint on both partitions: drain + control-only snapshot +
            // seal, then persist the delta to the store BEFORE writing the snapshot.
            let mut entries = Vec::new();
            for (j, pid) in [(&mut j0, 0u64), (&mut j1, 1u64)] {
                let (snap, covered, upserts, forgets) =
                    j.snapshot_and_rotate_lean().expect("lean checkpoint");
                let ups: Vec<(nanobpmn_engine_core::Key, &BTreeMap<String, Value>)> =
                    upserts.iter().map(|(k, v)| (*k, v.as_ref())).collect();
                varstore.checkpoint(pid, covered, &ups, &forgets).unwrap();
                entries.push((pid, covered, snap));
            }
            write_multi_snapshot_lean(&dir, entries, &varstore, &mut || Ok(()))
                .expect("write lean snapshot");

            // Post-checkpoint variable merge: lands in the fresh active tail (NOT
            // covered by the snapshot, NOT yet in the store's checkpoint) — the
            // merge-onto-base case recovery must get right. Await its commit so
            // the write is durable in the segment before we drop the writer and
            // recover (otherwise it races the background group-commit thread).
            let mut post = BTreeMap::new();
            post.insert("c".to_string(), Value::Int(3i64));
            let (_, commit) = j0.apply_command(Command::set_variables(key, post)).unwrap();
            commit.blocking_wait();

            key
        };

        // Reopen: control from the lean snapshot, variables installed from the
        // store, then the tail `SetVariables` merged on top.
        let recovery = recover_multi(&dir, &[0, 1], 2, Some(&varstore)).expect("reopen multi");
        assert!(!recovery.fresh);
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        let inst = engines[&0].instance(key).expect("instance restored");
        assert_eq!(
            inst.variables.get("a"),
            Some(&Value::Int(1i64)),
            "create-time variable from the store"
        );
        assert_eq!(
            inst.variables.get("b"),
            Some(&Value::Int(2i64)),
            "pre-checkpoint merge from the store"
        );
        assert_eq!(
            inst.variables.get("c"),
            Some(&Value::Int(3i64)),
            "post-checkpoint merge from the journal tail"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #1487 / #1575 review RED/GREEN: an ONLINE repair rebuilds one fenced
    /// partition's engine from durable state while its healthy siblings keep
    /// serving — so the recovery-time discard of not-yet-checkpointed spill
    /// rows must be scoped to the partitions whose engines are actually being
    /// replaced. Discarding a sibling's pending rows deletes its LIVE spilled
    /// payloads (the only copy rehydration reads), so its next rehydration
    /// returns an older checkpointed value or reports the variables missing.
    /// `recover_multi_scoped` carries the discard scope; a cold boot passes the
    /// full owned set (every engine is being rebuilt), the online repair only
    /// the partition it swaps in.
    #[test]
    fn scoped_recovery_discards_pending_spills_only_for_rebuilt_partitions() {
        use std::collections::BTreeMap;

        use nanobpmn_engine_core::Value;

        let dir = temp_dir("lean-scoped-discard");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        let varstore = Arc::new(crate::varstore::VarStore::open(None).expect("open var store"));

        let (key0, key1) = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, Some(&varstore))
                    .expect("open multi");
            assert!(recovery.fresh);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j0.set_varstore(Arc::clone(&varstore));
            j1.set_varstore(Arc::clone(&varstore));

            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();

            // One instance per partition, then a lean checkpoint on both so the
            // post-checkpoint spills below are genuinely PENDING (never promoted).
            // Each carries an initial variable so the checkpointed `vars` row is
            // distinguishable from the pending spill row.
            let mut init0 = BTreeMap::new();
            init0.insert("base".to_string(), Value::Int(0i64));
            let (e0, c0) = j0
                .apply_command(Command::create_instance_with("demo", init0))
                .unwrap();
            c0.blocking_wait();
            let key0 = e0.iter().find_map(|e| e.instance_key()).unwrap();
            let mut init1 = BTreeMap::new();
            init1.insert("base".to_string(), Value::Int(0i64));
            let (e1, c1) = j1
                .apply_command(Command::create_instance_with("demo", init1))
                .unwrap();
            c1.blocking_wait();
            let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();

            let mut entries = Vec::new();
            for (j, pid) in [(&mut j0, 0u64), (&mut j1, 1u64)] {
                let (snap, covered, upserts, forgets) =
                    j.snapshot_and_rotate_lean().expect("lean checkpoint");
                let ups: Vec<(nanobpmn_engine_core::Key, &BTreeMap<String, Value>)> =
                    upserts.iter().map(|(k, v)| (*k, v.as_ref())).collect();
                varstore.checkpoint(pid, covered, &ups, &forgets).unwrap();
                entries.push((pid, covered, snap));
            }
            write_multi_snapshot_lean(&dir, entries, &varstore, &mut || Ok(()))
                .expect("write lean snapshot");

            // Post-checkpoint spills on BOTH partitions: each lands as a pending
            // row — partition 1's models the healthy sibling's LIVE spill. (The
            // spill write-through itself is `Journal`-internal, so the test
            // stages the same pending row directly, exactly as
            // `Journal::shed_variables` does via `VarStore::put_current`.)
            let mut v0 = BTreeMap::new();
            v0.insert("p0".to_string(), Value::Int(10i64));
            let (_, c) = j0
                .apply_command(Command::set_variables(key0, v0.clone()))
                .unwrap();
            c.blocking_wait();
            varstore.put_current(0, key0, &v0).unwrap();
            let mut v1 = BTreeMap::new();
            v1.insert("p1".to_string(), Value::Int(11i64));
            let (_, c) = j1
                .apply_command(Command::set_variables(key1, v1.clone()))
                .unwrap();
            c.blocking_wait();
            varstore.put_current(1, key1, &v1).unwrap();

            (key0, key1)
        };

        // Online repair of partition 0 ONLY: its pending row is stale by
        // construction (the rebuilt engine holds every variable resident), but
        // partition 1's engine is NOT being replaced, so its pending row is the
        // live spilled payload and must survive.
        let recovery =
            recover_multi_scoped(&dir, &[0, 1], 2, Some(&varstore), &[0]).expect("scoped recover");
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        let rebuilt0 = engines[&0].instance(key0).expect("partition 0 instance");
        assert_eq!(
            rebuilt0.variables.get("p0"),
            Some(&Value::Int(10i64)),
            "rebuilt from the durable journal tail"
        );
        assert_eq!(
            varstore
                .try_get(key0)
                .unwrap()
                .and_then(|v| v.get("p0").cloned()),
            None,
            "rebuilt partition's pending row discarded (only the checkpointed base remains)"
        );
        assert_eq!(
            varstore
                .try_get(key1)
                .unwrap()
                .and_then(|v| v.get("p1").cloned()),
            Some(Value::Int(11i64)),
            "untouched sibling's live spill preserved"
        );

        // A COLD boot rebuilds every owned engine, so the full-scope wrapper
        // still discards both partitions' pending rows.
        let recovery = recover_multi(&dir, &[0, 1], 2, Some(&varstore)).expect("cold recover");
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        assert_eq!(
            engines[&1]
                .instance(key1)
                .and_then(|i| i.variables.get("p1")),
            Some(&Value::Int(11i64)),
            "cold rebuild restores the sibling from its journal tail"
        );
        assert_eq!(
            varstore
                .try_get(key1)
                .unwrap()
                .and_then(|v| v.get("p1").cloned()),
            None,
            "cold boot discards every owned partition's pending rows"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// RED for the #1476 review finding (lean regression): a lean checkpoint
    /// whose instance is **variable-spilled** at capture time must still write.
    /// The lean control-only snapshot deliberately retains
    /// `variables_spilled = true` (the var store is authoritative for the
    /// payload), so the combined-snapshot writer must NOT try to resolve that
    /// placeholder against the (empty) spill stores — it must serialize the
    /// control-only placeholder as-is. Before the fix, `write_multi_snapshot`'s
    /// streaming decomposition resolved every spilled flag and failed closed,
    /// blocking every lean snapshot (and so all compaction) whenever an instance
    /// was variable-spilled.
    #[test]
    fn lean_multi_snapshot_writes_a_variable_spilled_instance_as_control_only() {
        use nanobpmn_engine_core::Value;

        let dir = temp_dir("lean-spilled");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        let varstore = Arc::new(crate::varstore::VarStore::open(None).expect("open var store"));

        let key = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, Some(&varstore))
                    .expect("open multi");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j0.set_varstore(Arc::clone(&varstore));
            j1.set_varstore(Arc::clone(&varstore));
            // Classic spill wired too, budget 0: the instance is variable-spilled
            // (placeholder + flag) at checkpoint time. Lean mode writes the spill
            // through to the authoritative var store, so the payload is durable.
            let spill = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
            j0.set_spill(spill, 0);

            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();
            let mut vars = std::collections::BTreeMap::new();
            vars.insert(
                "data".to_string(),
                Value::Str("spilled-payload".to_string()),
            );
            let e0 = j0
                .apply_synced(Command::create_instance_with("demo", vars))
                .unwrap();
            let key = e0.iter().find_map(|e| e.instance_key()).unwrap();
            j0.force_spill_scan();
            assert!(
                j0.engine().is_variables_spilled(key),
                "precondition: variable-spilled at checkpoint"
            );

            let mut entries = Vec::new();
            for (j, pid) in [(&mut j0, 0u64), (&mut j1, 1u64)] {
                let (snap, covered, upserts, forgets) =
                    j.snapshot_and_rotate_lean().expect("lean checkpoint");
                let ups: Vec<(
                    nanobpmn_engine_core::Key,
                    &std::collections::BTreeMap<String, Value>,
                )> = upserts.iter().map(|(k, v)| (*k, v.as_ref())).collect();
                varstore.checkpoint(pid, covered, &ups, &forgets).unwrap();
                entries.push((pid, covered, snap));
            }
            // The lean snapshot retains the spilled placeholder; the write must
            // succeed (control-only serialization), not fail resolving it.
            write_multi_snapshot_lean(&dir, entries, &varstore, &mut || Ok(()))
                .expect("write lean snapshot with a spilled instance");

            key
        };

        // Reopen: control from the lean snapshot, variables installed from the
        // authoritative store (the spilled payload is durable there).
        let recovery = recover_multi(&dir, &[0, 1], 2, Some(&varstore)).expect("reopen multi");
        assert!(!recovery.fresh);
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        let inst = engines[&0].instance(key).expect("instance restored");
        assert_eq!(
            inst.variables.get("data"),
            Some(&Value::Str("spilled-payload".to_string())),
            "the spilled payload is recovered from the authoritative var store"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// Clustered recovery: a node owning partitions {1,2} (NOT the deployment
    /// partition 0) journals a single durable replicated `ProcessDeployed` under
    /// its first-owned partition (1), keyed to partition 0. On recovery, the
    /// write TAG routes it back to partition 1, and the version-guarded broadcast
    /// re-installs the partition-agnostic definition into partition 2, so both
    /// partitions can restore instances that reference it.
    #[test]
    fn clustered_replicated_deployment_recovers_across_owned_partitions() {
        let dir = temp_dir("cluster-deploy");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();

        // Mint a deployment on partition 0 (the definition's home) to obtain the
        // partition-0-keyed `ProcessDeployed` events a peer node would receive.
        let deploy_events: Vec<Event> = {
            let mut p0 = crate::journal::Journal::in_memory_partition(0);
            let evs = p0.apply_synced(Command::DeployProcess(demo())).unwrap();
            evs.iter().cloned().collect()
        };
        assert!(deploy_events.iter().all(|e| partition_of(e.max_key()) == 0));

        let (inst1, inst2) = {
            // This node owns {1,2}; the shared segmented WAL spans a 3-partition
            // cluster.
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[1, 2], 3, None)
                    .expect("open clustered");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            let mut j2 = crate::journal::Journal::from_engine_shared(
                2,
                engines.remove(&2).unwrap(),
                true,
                &writer,
            );
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j2.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));

            // Durable copy on the first-owned partition (tagged 1, keyed 0);
            // in-memory on the rest. Dropping the writer at block end flushes it.
            j1.install_deployment_durable(&deploy_events)
                .unwrap()
                .blocking_wait();
            j2.install_deployment(&deploy_events).unwrap();

            let e1 = j1.apply_synced(Command::create_instance("demo")).unwrap();
            let inst1 = e1.iter().find_map(|e| e.instance_key()).unwrap();
            let e2 = j2.apply_synced(Command::create_instance("demo")).unwrap();
            let inst2 = e2.iter().find_map(|e| e.instance_key()).unwrap();
            assert_eq!(partition_of(inst1), 1);
            assert_eq!(partition_of(inst2), 2);

            // Flush the detached writer deterministically: a rotate is a writer
            // barrier (blocks until every prior write is fsynced). We seal but do
            // NOT write a combined snapshot, so recovery rebuilds by full replay —
            // exercising the broadcast as partition 2's SOLE definition source.
            let _ = j1.snapshot_and_rotate().expect("flush via rotate");

            (inst1, inst2)
        };

        // Reopen as the same clustered node: both partitions must restore the
        // definition (p1 from its tagged durable copy, p2 from the broadcast) and
        // their instances.
        let recovery = recover_multi(&dir, &[1, 2], 3, None).expect("reopen clustered");
        assert!(!recovery.fresh);
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        assert!(
            engines[&1].instance(inst1).is_some(),
            "partition 1 instance restored"
        );
        assert!(
            engines[&2].instance(inst2).is_some(),
            "partition 2 instance restored (definition arrived via broadcast)"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #2241: on a node owning Raft partition 0 AND a sibling, a peer
    /// deployment copy journaled under the sibling must never be installed into
    /// a LAGGING partition 0 on recovery: the copy carries no message-start
    /// subscription or timer-start arming, and partition 0 holding the
    /// definition would apply the later logged deploy as an idempotent no-op.
    /// The sibling still recovers the copy; without the exclusion (the plain
    /// cold-boot form) partition 0 takes it — the defect class this guards.
    #[test]
    fn log_deployed_partition_never_takes_a_sibling_deployment_copy() {
        let dir = temp_dir("log-deployed-p0");
        let deploy_events: Vec<Event> = {
            let mut p0 = crate::journal::Journal::in_memory_partition(0);
            let evs = p0.apply_synced(Command::DeployProcess(demo())).unwrap();
            evs.iter().cloned().collect()
        };
        {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open clustered");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
            // Partition 0 lags: it never folded the logged deploy.
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx, Arc::new(AtomicU64::new(0)));
            j1.install_deployment_durable(&deploy_events)
                .unwrap()
                .blocking_wait();
            let _ = j1.snapshot_and_rotate().expect("flush via rotate");
        }
        let has_demo = |engine: &Engine| engine.state().processes.contains_key("demo");

        let recovery = recover_multi_scoped_log_deployed(&dir, &[0, 1], 2, None, &[0, 1], &[0])
            .expect("reopen with partition 0 log-deployed");
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        assert!(
            !has_demo(&engines[&0]),
            "a log-deployed partition 0 must not take the sibling's deployment copy"
        );
        assert!(has_demo(&engines[&1]), "the sibling keeps its own copy");

        let recovery = recover_multi(&dir, &[0, 1], 2, None).expect("reopen unscoped");
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        assert!(
            has_demo(&engines[&0]),
            "without the exclusion the broadcast installs into partition 0"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #1954: a partition's own ordered `ResourceDeleted` copy (journaled
    /// under its tag but keyed to the deploy-owning partition) must never be
    /// broadcast into a sibling partition on recovery — each partition replays
    /// its own deletion at its own log position, so a broadcast copy would be
    /// installed out of order and diverge a lagging replica. Deployments keyed
    /// to a foreign partition are still broadcast. Both the hot-tail and the
    /// cold-archive migration paths share `recovery_broadcast_set`.
    #[test]
    fn recovery_broadcast_set_excludes_ordered_resource_deletions() {
        let mut p0 = crate::journal::Journal::in_memory_partition(0);
        let deployed: Vec<Event> = p0
            .apply_synced(Command::DeployGenericResources(vec![
                nanobpmn_engine_core::GenericResource {
                    resource_id: "prompt.md".into(),
                    resource_name: "prompt.md".into(),
                    content: "hello".into(),
                    version_tag: None,
                },
            ]))
            .unwrap()
            .iter()
            .filter(|e| e.is_deployment())
            .cloned()
            .collect();
        let resource_key = deployed
            .iter()
            .find_map(|e| match e {
                Event::GenericResourceDeployed { resource_key, .. } => Some(*resource_key),
                _ => None,
            })
            .expect("resource deployed");
        assert_eq!(partition_of(resource_key), 0);
        let deletion = Event::ResourceDeleted {
            resource_key,
            kind: nanobpmn_engine_core::DeletedResourceKind::Resource,
            delete_history: false,
        };
        let mut tagged: Vec<(u64, Event)> = deployed.iter().map(|e| (1, e.clone())).collect();
        tagged.push((1, deletion.clone()));
        tagged.push((2, deletion));
        let set = recovery_broadcast_set(tagged.iter(), 3);
        assert_eq!(
            set.len(),
            deployed.len(),
            "deployments are broadcast: {set:?}"
        );
        assert!(
            set.iter()
                .all(|(_, e)| !matches!(e, Event::ResourceDeleted { .. })),
            "a deletion copy must never be broadcast: {set:?}"
        );
    }

    /// #1500: the segmented recovery broadcast set must re-install EVERY
    /// deployment kind — DRG, decision, form and generic resource, not just
    /// processes — into a clustered peer's other owned partitions (mirroring the
    /// legacy demux). Partition 2's SOLE source for these definitions is the
    /// broadcast (no combined snapshot is written), so a kind missing from the
    /// broadcast predicate is lost on restart.
    #[test]
    fn clustered_replicated_deployment_recovers_every_resource_kind() {
        clustered_deployment_kinds_roundtrip("cluster-deploy-kinds", false);
    }

    /// #1500 (migration path): the same guarantee when the replicated
    /// deployments were compacted into the COLD ARCHIVE and the combined
    /// snapshot is gone, so `recover_multi` migrates by replay and the
    /// cold-prefix broadcast filter is the only source of the definitions.
    #[test]
    fn clustered_replicated_deployment_kinds_survive_cold_archive_migration() {
        clustered_deployment_kinds_roundtrip("cluster-deploy-kinds-cold", true);
    }

    fn clustered_deployment_kinds_roundtrip(name: &str, compact_and_migrate: bool) {
        let dir = temp_dir(name);
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();

        let deploy_events: Vec<Event> = {
            let mut p0 = crate::journal::Journal::in_memory_partition(0);
            let mut evs = Vec::new();
            let drg = nanobpmn_engine_core::dmn::parse_dmn(
                r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greet" name="greet">
                  <decision id="base" name="Base">
                    <literalExpression id="bl"><text>"b"</text></literalExpression>
                  </decision>
                </definitions>"#,
            )
            .unwrap();
            for cmd in [
                Command::DeployDecisionRequirements(vec![drg]),
                Command::DeployForms(vec![nanobpmn_engine_core::FormResource {
                    id: "greeting".into(),
                    resource_name: "greeting.form".into(),
                    schema: r#"{"id":"greeting","components":[]}"#.into(),
                    version_tag: None,
                }]),
                Command::DeployGenericResources(vec![nanobpmn_engine_core::GenericResource {
                    resource_id: "prompt.md".into(),
                    resource_name: "prompt.md".into(),
                    content: "hello".into(),
                    version_tag: None,
                }]),
            ] {
                let e = p0.apply_synced(cmd).unwrap();
                evs.extend(e.iter().filter(|e| e.is_deployment()).cloned());
            }
            evs
        };
        assert!(deploy_events.iter().all(|e| partition_of(e.max_key()) == 0));
        assert_eq!(deploy_events.len(), 4, "DRG + decision + form + resource");

        {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[1, 2], 3, None)
                    .expect("open clustered");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            let mut j2 = crate::journal::Journal::from_engine_shared(
                2,
                engines.remove(&2).unwrap(),
                true,
                &writer,
            );
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j2.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.install_deployment_durable(&deploy_events)
                .unwrap()
                .blocking_wait();
            j2.install_deployment(&deploy_events).unwrap();
            let seg = Arc::clone(&recovery.shared);
            let (snap1, covered1) = j1.snapshot_and_rotate().expect("flush via rotate");
            if compact_and_migrate {
                let (snap2, covered2) = j2.snapshot_and_rotate().expect("snapshot p2");
                write_multi_snapshot(&dir, vec![(1, covered1, snap1), (2, covered2, snap2)])
                    .expect("write combined snapshot");
                // `covered` / `exported` are indexed by GLOBAL partition id.
                assert_eq!(
                    compact_multi(&seg, &[0, covered1, covered2], &[u64::MAX; 3]),
                    1
                );
                assert!(
                    cold_archive_span(&dir).unwrap().is_some(),
                    "replicated deployments archived cold"
                );
                fs::remove_file(dir.join(MULTI_SNAP_NAME)).expect("remove combined snapshot");
            }
        }

        let recovery = recover_multi(&dir, &[1, 2], 3, None).expect("reopen clustered");
        assert!(!recovery.fresh);
        for (p, engine) in recovery.engines {
            let st = engine.state();
            assert!(
                st.decision_requirements.contains_key("greet"),
                "partition {p}: DRG restored"
            );
            assert!(
                st.decisions.contains_key("base"),
                "partition {p}: decision restored"
            );
            assert!(
                st.forms.contains_key("greeting"),
                "partition {p}: form restored"
            );
            assert!(
                st.resources.contains_key("prompt.md"),
                "partition {p}: generic resource restored"
            );
        }

        let _ = fs::remove_dir_all(&dir);
    }

    /// A large, compressible group-commit batch survives the value-codec
    /// round-trip: `frame_compress` shrinks it (the point) and
    /// `decode_segment_bytes` reconstructs the exact original bytes.
    #[test]
    fn journal_frame_compress_roundtrips_and_shrinks() {
        let dir = temp_dir("frame-roundtrip");
        fs::create_dir_all(&dir).unwrap();

        // Realistic-ish repeated JSON lines: highly compressible, one big event.
        let mut buf = Vec::new();
        for i in 0..64 {
            buf.extend_from_slice(
                format!(
                    "0\t{{\"seq\":{i},\"payload\":\"{}\"}}\n",
                    "abcdefgh".repeat(256)
                )
                .as_bytes(),
            );
        }
        assert!(buf.len() >= MIN_FRAME_BYTES, "batch big enough to frame");

        let frame = frame_compress(&buf, 64).expect("large compressible batch frames");
        assert!(
            frame.len() < buf.len(),
            "frame shrank the physical write: {} -> {}",
            buf.len(),
            frame.len()
        );
        assert_eq!(frame[0], FRAME_MAGIC);
        assert_eq!(frame[1], CODEC_DEFLATE_CRC);

        let path = dir.join("frame.bin");
        fs::write(&path, &frame).unwrap();
        assert_eq!(
            decode_segment_bytes(&path, TailPolicy::DropTorn).unwrap(),
            buf,
            "exact round-trip"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// The size/mean-event gates keep the negligible/high-rate regime verbatim:
    /// a small batch (or one of tiny events) declines framing, so the writer
    /// thread is never taxed and the segment stays legacy plaintext.
    #[test]
    fn journal_frame_compress_declines_small_batches() {
        // Below the byte floor.
        assert!(frame_compress(b"0\t{}\n", 1).is_none());
        // Past the byte floor but the mean event is tiny (many small events).
        let many_small: Vec<u8> = std::iter::repeat_n(b"0\t{\"x\":1}\n", 4096)
            .flatten()
            .copied()
            .collect();
        assert!(many_small.len() >= MIN_FRAME_BYTES);
        assert!(
            frame_compress(&many_small, 4096).is_none(),
            "tiny mean event skips compression"
        );
    }

    /// A segment may interleave legacy plaintext lines and compressed frames
    /// (the flag can flip across a restart while the same active segment is
    /// open). `decode_segment_bytes` walks record-by-record and reconstructs the
    /// concatenated logical stream regardless of the mix.
    #[test]
    fn journal_decode_handles_interleaved_plaintext_and_frames() {
        let dir = temp_dir("frame-interleave");
        fs::create_dir_all(&dir).unwrap();

        let head = b"0\t{\"seq\":\"head\"}\n".to_vec();
        let mut mid = Vec::new();
        for i in 0..40 {
            mid.extend_from_slice(
                format!("0\t{{\"seq\":{i},\"p\":\"{}\"}}\n", "z".repeat(1400)).as_bytes(),
            );
        }
        let tail = b"0\t{\"seq\":\"tail\"}\n".to_vec();

        let frame = frame_compress(&mid, 40).expect("mid batch frames");
        let mut file = Vec::new();
        file.extend_from_slice(&head); // legacy plaintext
        file.extend_from_slice(&frame); // compressed frame
        file.extend_from_slice(&tail); // legacy plaintext again

        let path = dir.join("mixed.jsonl");
        fs::write(&path, &file).unwrap();

        let mut expected = head.clone();
        expected.extend_from_slice(&mid);
        expected.extend_from_slice(&tail);
        assert_eq!(
            decode_segment_bytes(&path, TailPolicy::DropTorn).unwrap(),
            expected
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// A torn trailing frame (crash mid-append, never fsynced/acked) is dropped:
    /// decode returns the durable prefix and never errors, matching the writer's
    /// ack-after-write-before-fsync contract.
    #[test]
    fn journal_decode_drops_a_torn_frame_tail() {
        let dir = temp_dir("frame-torn");
        fs::create_dir_all(&dir).unwrap();

        let durable = b"0\t{\"seq\":\"durable\"}\n".to_vec();
        let mut big = Vec::new();
        for i in 0..40 {
            big.extend_from_slice(
                format!("0\t{{\"seq\":{i},\"p\":\"{}\"}}\n", "q".repeat(1400)).as_bytes(),
            );
        }
        let frame = frame_compress(&big, 40).expect("frames");

        // Truncate the frame mid-body to simulate a torn write.
        let mut file = durable.clone();
        file.extend_from_slice(&frame[..frame.len() - 4]);

        let path = dir.join("torn.jsonl");
        fs::write(&path, &file).unwrap();
        assert_eq!(
            decode_segment_bytes(&path, TailPolicy::DropTorn).unwrap(),
            durable,
            "durable prefix survives, torn frame dropped"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// End-to-end through the segment reader: a compressed active segment written
    /// by `ActiveSegment::write_all` (with `compress` on) recovers the exact same
    /// events as the plaintext path.
    #[test]
    fn compressed_active_segment_recovers_events() {
        let dir = temp_dir("frame-active");
        fs::create_dir_all(&dir).unwrap();

        // Serialize real events by minting them through an in-memory journal, so
        // the reader exercises the true event JSON shape.
        let mut j = crate::journal::Journal::in_memory_partition(0);
        let deploy = j.apply_synced(Command::DeployProcess(demo())).unwrap();
        let mut lines = Vec::new();
        let mut n_events: u64 = 0;
        for e in deploy.iter() {
            lines.extend_from_slice(serde_json::to_string(e).unwrap().as_bytes());
            lines.push(b'\n');
            n_events += 1;
        }
        for _ in 0..80 {
            let mut vars = std::collections::BTreeMap::new();
            vars.insert(
                "payload".to_string(),
                nanobpmn_engine_core::Value::Str("y".repeat(16384)),
            );
            let evs = j
                .apply_synced(Command::create_instance_with("demo", vars))
                .unwrap();
            for e in evs.iter() {
                lines.extend_from_slice(serde_json::to_string(e).unwrap().as_bytes());
                lines.push(b'\n');
                n_events += 1;
            }
        }

        // Baseline: plaintext segment.
        let plain_path = dir.join("plain.jsonl");
        fs::write(&plain_path, &lines).unwrap();
        let baseline = read_segment_events(&plain_path).unwrap();
        assert_eq!(baseline.len() as u64, n_events);

        // Compressed active segment via the real writer path.
        let active_path = dir.join(ACTIVE_NAME);
        let shared = Arc::new(SegShared {
            dir: dir.clone(),
            active_path: active_path.clone(),
            total_events: AtomicU64::new(0),
            active_start: AtomicU64::new(0),
            sealed: Mutex::new(Vec::new()),
            segment_bytes: u64::MAX,
            per_partition_total: Vec::new(),
            per_partition_active_start: Vec::new(),
            compress: true,
            checkpoint_gate: Arc::default(),
            chunk_cursor: Mutex::default(),
            write_gate: WriteGate::default(),
        });
        {
            let mut seg = ActiveSegment::open(Arc::clone(&shared)).unwrap();
            seg.write_all(&lines, n_events).unwrap();
            seg.fsync().unwrap();
        }
        // The on-disk segment must actually be a compressed frame, not plaintext.
        let on_disk = fs::read(&active_path).unwrap();
        assert_eq!(
            on_disk[0], FRAME_MAGIC,
            "active segment is frame-compressed"
        );
        assert!(on_disk.len() < lines.len(), "physical write shrank");

        let recovered = read_segment_events(&active_path).unwrap();
        assert_eq!(recovered.len(), baseline.len());
        // The strongest guarantee: the compressed segment decodes to the exact
        // bytes a plaintext write would have produced (re-serializing parsed
        // events would be flaky — the process definition's element map has
        // nondeterministic iteration order).
        assert_eq!(
            decode_segment_bytes(&active_path, TailPolicy::DropTorn).unwrap(),
            lines,
            "compressed active segment decodes byte-for-byte to the plaintext batch"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// A crash mid-append of a plaintext batch leaves the final record without a
    /// terminating newline. `decode_segment_bytes` drops that torn tail (never
    /// hands a truncated line to the reader) and keeps the durable prefix.
    #[test]
    fn journal_decode_drops_a_torn_plaintext_tail() {
        let dir = temp_dir("plain-torn");
        fs::create_dir_all(&dir).unwrap();

        let durable = b"0\t{\"seq\":\"one\"}\n0\t{\"seq\":\"two\"}\n".to_vec();
        let mut file = durable.clone();
        // Unterminated (torn) trailing line — no `\n`.
        file.extend_from_slice(b"0\t{\"seq\":\"tor");

        let path = dir.join("torn-plain.jsonl");
        fs::write(&path, &file).unwrap();
        assert_eq!(
            decode_segment_bytes(&path, TailPolicy::DropTorn).unwrap(),
            durable,
            "durable prefix survives, torn unterminated line dropped"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// Boot recovery must never panic on a torn journal tail. Both a truncated
    /// final record and NUL padding at end-of-file (a preallocated file killed
    /// mid-write) recover the durable prefix instead of erroring — but genuine
    /// corruption before the final line still errors.
    #[test]
    fn read_segment_tolerates_torn_and_nul_padded_tail() {
        let dir = temp_dir("seg-torn-tail");
        fs::create_dir_all(&dir).unwrap();

        // Mint two real events so the reader exercises the true JSON shape.
        let mut j = crate::journal::Journal::in_memory_partition(0);
        let deploy = j.apply_synced(Command::DeployProcess(demo())).unwrap();
        let create = j
            .apply_synced(Command::create_instance_with(
                "demo",
                std::collections::BTreeMap::new(),
            ))
            .unwrap();
        let mut good = Vec::new();
        let mut n: u64 = 0;
        for e in deploy.iter().chain(create.iter()) {
            good.extend_from_slice(serde_json::to_string(e).unwrap().as_bytes());
            good.push(b'\n');
            n += 1;
        }

        // Case 1: truncated final record (no newline).
        let mut torn = good.clone();
        torn.extend_from_slice(br#"{"CreateInstance":{"process":"de"#);
        let p1 = dir.join("torn.jsonl");
        fs::write(&p1, &torn).unwrap();
        assert_eq!(
            read_segment_events(&p1).unwrap().len() as u64,
            n,
            "truncated tail dropped, durable events recovered"
        );

        // Case 2: a fully newline-terminated but unparseable final line — the
        // shape a torn write leaves when reused-block garbage contains a `\n`, so
        // it survives `decode_segment_bytes` and must be dropped by the reader.
        let mut garbage = good.clone();
        garbage.extend_from_slice(b"}\x00torngarbage{not-json\n");
        let p2 = dir.join("garbage.jsonl");
        fs::write(&p2, &garbage).unwrap();
        assert_eq!(
            read_segment_events(&p2).unwrap().len() as u64,
            n,
            "terminated-but-unparseable tail dropped, durable events recovered"
        );

        // Case 3: corruption BEFORE the final valid line still errors — only the
        // tail is allowed to be torn.
        let mut mid_corrupt = Vec::new();
        mid_corrupt.extend_from_slice(b"{ this is not valid json");
        mid_corrupt.push(b'\n');
        mid_corrupt.extend_from_slice(&good);
        let p3 = dir.join("midcorrupt.jsonl");
        fs::write(&p3, &mid_corrupt).unwrap();
        assert!(
            read_segment_events(&p3).is_err(),
            "mid-file corruption is not silently dropped"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// The catch-up classifier is the single source of truth for the three boot
    /// sites. In the normal window it resumes; above the tail it rebuilds; and —
    /// the issue #600 guard — a store *below* the compaction floor is a
    /// `CompactedGap`, never a silent `Resume`.
    #[test]
    fn plan_catch_up_classifies_every_position() {
        // Fresh dir (no compaction): floor 0, resume from the start.
        assert_eq!(plan_catch_up(0, 0, 5), CatchUpPlan::Resume { skip: 0 });
        // Warm resume inside the surviving window.
        assert_eq!(
            plan_catch_up(4850, 4848, 10),
            CatchUpPlan::Resume { skip: 2 }
        );
        // Exactly at the floor: resume, replaying the whole surviving tail.
        assert_eq!(
            plan_catch_up(4848, 4848, 10),
            CatchUpPlan::Resume { skip: 0 }
        );
        // Exactly at the tail end: resume with nothing left to project.
        assert_eq!(
            plan_catch_up(4858, 4848, 10),
            CatchUpPlan::Resume { skip: 10 }
        );
        // Past the tail (truncated/corrupt log): rebuild from what survives.
        assert_eq!(
            plan_catch_up(4859, 4848, 10),
            CatchUpPlan::RebuildFromSurviving
        );
        // Below the floor (wiped/reset read model over a compacted journal): the
        // defect. Must be a gap, NOT `Resume { skip: 0 }` (which silently drops
        // the compacted-away history — issue #600).
        assert_eq!(
            plan_catch_up(0, 4848, 10),
            CatchUpPlan::CompactedGap { missing: 4848 }
        );
        assert_eq!(
            plan_catch_up(4000, 4848, 10),
            CatchUpPlan::CompactedGap { missing: 848 }
        );
    }

    /// End-to-end reproduction of issue #600: a read model wiped below the
    /// journal's compaction floor is **refused** (default) rather than silently
    /// resumed into a partial/empty projection; with the opt-in escape hatch it
    /// rebuilds loudly from the surviving tail.
    /// #3430: reprojecting a wiped shard from the engine snapshot
    /// (`CompactedGap`) restores the engine's exporting phase, so a paused
    /// engine's exporter gate starts paused, with compaction held at the
    /// journal floor; an exporting engine records no hold.
    #[test]
    fn compacted_gap_reseed_restores_the_engine_exporting_phase() {
        use nanobpmn_engine_core::ExportingPhase as P;

        use crate::readstore::ReadStore;
        for (phase, hold) in [
            (P::Paused, Some(5)),
            (P::SoftPaused, Some(5)),
            (P::Exporting, None),
        ] {
            let store = ReadStore::open(None).expect("fresh in-memory read store");
            let state = nanobpmn_engine_core::State {
                exporting_phase: phase,
                ..Default::default()
            };
            assert!(matches!(
                plan_catch_up(0, 5, 0),
                CatchUpPlan::CompactedGap { .. }
            ));
            catch_up_shard(&store, 5, &[], Some(&state), TailRoute::Local).expect("reseed");
            assert_eq!(store.exported_position(), 5);
            assert_eq!(
                store.try_exporting_state().expect("read"),
                (phase, hold),
                "{phase:?}"
            );
        }
    }

    /// #3430: entering a pause installs the hold at the cursor in the same
    /// transaction that reads it; a later pause keeps the earlier hold, and
    /// resuming lifts it.
    #[test]
    fn recording_a_pause_holds_at_the_cursor_and_keeps_an_existing_hold() {
        use nanobpmn_engine_core::ExportingPhase as P;

        use crate::readstore::{ProjectionSink, ReadStore};
        let store = ReadStore::open(None).expect("store");
        store.advance_exported(7).expect("advance");
        ProjectionSink::record_exporting_phase(&store, P::SoftPaused, 1).expect("soft");
        assert_eq!(
            store.try_exporting_state().expect("read"),
            (P::SoftPaused, Some(7))
        );
        store.advance_exported(3).expect("advance");
        ProjectionSink::record_exporting_phase(&store, P::Paused, 2).expect("hard");
        assert_eq!(
            store.try_exporting_state().expect("read"),
            (P::Paused, Some(7))
        );
        ProjectionSink::record_exporting_phase(&store, P::Exporting, 3).expect("resume");
        assert_eq!(
            store.try_exporting_state().expect("read"),
            (P::Exporting, None)
        );
    }

    /// Review r5001294897: the recovered engine (`Exporting/2`) predates a
    /// pending, never-checkpointed adoption (`SoftPaused/3`). A legacy
    /// `SoftPaused/0` hold at 4 must adopt the marker's newer revision, so the
    /// replayed pre-fence `SoftPaused/1 -> Exporting/2` stays stale and the
    /// hold never moves off 4.
    #[test]
    fn legacy_pause_orders_against_a_pending_adoption_newer_than_the_engine() {
        use nanobpmn_engine_core::ExportingPhase as P;

        use crate::readstore::{ProjectionSink, ReadStore};
        let dir = temp_dir("legacy-pause-pending-3971");
        fs::create_dir_all(&dir).unwrap();
        let marker_state = nanobpmn_engine_core::State {
            exporting_phase: P::SoftPaused,
            exporting_revision: 3,
            ..Default::default()
        };
        mark_reseed_pending(&dir, 0, 5, &marker_state, true).unwrap();
        let engine = nanobpmn_engine_core::State {
            exporting_phase: P::Exporting,
            exporting_revision: 2,
            ..Default::default()
        };
        let run = |pending: Option<(&Path, u64)>| {
            let store = ReadStore::open(None).expect("store");
            store.advance_exported(4).expect("advance");
            ProjectionSink::record_exporting_phase(&store, P::SoftPaused, 0).expect("legacy");
            store.advance_exported(1).expect("advance");
            adopt_legacy_exporting_revision(&store, Some(&engine), pending).expect("adopt");
            let mut holds = Vec::new();
            for (phase, rev) in [(P::SoftPaused, 1), (P::Exporting, 2), (P::SoftPaused, 3)] {
                ProjectionSink::record_exporting_phase(&store, phase, rev).expect("replay");
                holds.push(store.try_exporting_state().expect("read").1);
            }
            holds
        };
        assert_eq!(run(Some((&dir, 0))), vec![Some(4); 3]);
        // Red without the pending marker: the hold moves 4 -> None -> 5.
        assert_ne!(run(None), vec![Some(4); 3]);
        fs::remove_dir_all(&dir).ok();
    }

    /// Held by the tests that set `NANOBPMN_READ_MODEL_LOSSY_REBUILD` or need
    /// it unset.
    pub(crate) static LOSSY_REBUILD_ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn wiped_read_model_over_compacted_journal_is_refused() {
        use nanobpmn_engine_core::Command;

        use crate::readstore::ReadStore;

        let _env = LOSSY_REBUILD_ENV.lock().unwrap_or_else(|e| e.into_inner());
        let dir = temp_dir("readmodel-gap-600");

        // Build a segmented journal, snapshot+rotate+compact so history moves
        // into the snapshot and `first_index > 0`, then add a self-consistent
        // post-compaction tail (re-deploy + instance) that projects cleanly.
        {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1, "sealed prefix compacted away");
            // Post-compaction, self-consistent tail.
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
        }

        // Reopen: the surviving tail sits above a non-zero compaction floor.
        let (_engine, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
        assert!(
            recovery.first_index > 0,
            "compaction must leave a non-zero floor to reproduce the gap"
        );
        let surviving: Vec<&Event> = recovery.events.iter().collect();

        // A freshly wiped read model reports `exported_position == 0`, i.e. below
        // the compaction floor — the exact state after a schema-fingerprint wipe.
        let store = ReadStore::open(None).expect("fresh in-memory read store");
        assert_eq!(store.exported_position(), 0);

        // Default: refuse. Suppress the panic hook so the expected abort doesn't
        // spam the test log.
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = catch_up_shard(
                &store,
                recovery.first_index,
                &surviving,
                None,
                TailRoute::Local,
            );
        }));
        std::panic::set_hook(prev);
        assert!(
            refused.is_err(),
            "a read model below the compaction floor must abort, not silently resume"
        );
        assert_eq!(
            store.exported_position(),
            0,
            "the refused catch-up must not have advanced the read model"
        );

        // Opt-in escape hatch: rebuild from the surviving tail (lossy, but loud).
        // Safe from cross-test env races: `LOSSY_REBUILD_ENV` is held.
        unsafe { std::env::set_var("NANOBPMN_READ_MODEL_LOSSY_REBUILD", "1") };
        let rebuilt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = catch_up_shard(
                &store,
                recovery.first_index,
                &surviving,
                None,
                TailRoute::Local,
            );
        }));
        unsafe { std::env::remove_var("NANOBPMN_READ_MODEL_LOSSY_REBUILD") };
        assert!(rebuilt.is_ok(), "the escape hatch must rebuild, not abort");
        assert_eq!(
            store.exported_position() as u64,
            recovery.total_events,
            "lossy rebuild must leave the cursor at the ABSOLUTE tail end \
             (floor + surviving.len() == total_events), not a relative surviving.len()"
        );
        // Regression guard for the re-abort loop: with the cursor now at the
        // absolute tail, a subsequent boot resumes cleanly instead of re-tripping
        // CompactedGap — even without the escape hatch set.
        assert_eq!(
            plan_catch_up(
                store.exported_position() as u64,
                recovery.first_index,
                surviving.len() as u64,
            ),
            CatchUpPlan::Resume {
                skip: surviving.len()
            },
            "the rebuilt cursor must resume, not re-abort, on the next boot"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// Issue #732: a read model wiped below the journal compaction floor is
    /// REPROJECTED from the authoritative engine snapshot (the default when the
    /// boot engine state is available) — no panic, no lossy env flag — recovering
    /// every live entity, and lands the absolute cursor at `total_events`.
    #[test]
    fn wiped_read_model_reprojects_from_engine_snapshot() {
        use nanobpmn_engine_core::Command;

        use crate::readstore::ReadStore;

        let dir = temp_dir("readmodel-reproject-732");

        // Same setup as the #600 test: compact history into the snapshot so
        // `first_index > 0`, then leave a self-consistent post-compaction tail
        // holding a live instance (its service task => a live job).
        {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1, "sealed prefix compacted away");
            // Post-compaction tail: a second live instance.
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
        }

        // Reopen: the reconstructed engine (snapshot + surviving tail) is the
        // authoritative live state; the surviving tail sits above a non-zero floor.
        let (engine, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
        assert!(recovery.first_index > 0, "must reproduce a non-zero floor");
        let surviving: Vec<&Event> = recovery.events.iter().collect();
        let live_instances = engine.engine_state().instances.len();
        let live_jobs = engine.engine_state().jobs.len();
        assert!(
            live_instances >= 2 && live_jobs >= 2,
            "the engine must hold the live instances/jobs to reproject"
        );

        // A freshly wiped read model (exported_position == 0, below the floor).
        let store = ReadStore::open(None).expect("fresh in-memory read store");
        assert_eq!(store.exported_position(), 0);

        // Default path (no env flag): reproject from the engine snapshot. No panic.
        catch_up_shard(
            &store,
            recovery.first_index,
            &surviving,
            Some(engine.engine_state()),
            TailRoute::Local,
        )
        .expect("reprojection catch-up succeeds");

        assert_eq!(
            store.exported_position() as u64,
            recovery.total_events,
            "reprojection must plant the absolute cursor at total_events"
        );
        assert_eq!(
            store.process_instances().len(),
            live_instances,
            "every live process instance must be recovered from the snapshot"
        );
        assert_eq!(
            store.jobs().len(),
            live_jobs,
            "every live job must be recovered from the snapshot"
        );
        // #1347: the reseeded job rows reflect every event below the planted
        // cursor, so their durable replay floor is that cursor — a re-delivered
        // event at or below it is held; the next tail event (cursor + 1) applies.
        for job in store.jobs() {
            assert_eq!(
                job.last_event_position, recovery.total_events,
                "reseeded job {} must carry the planted cursor as its replay floor",
                job.key
            );
        }

        // Regression guard: the planted cursor resumes cleanly on the next boot.
        assert_eq!(
            plan_catch_up(
                store.exported_position() as u64,
                recovery.first_index,
                surviving.len() as u64,
            ),
            CatchUpPlan::Resume {
                skip: surviving.len()
            },
            "the reprojected cursor must resume, not re-abort, on the next boot"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #1954 upgrade boundary: a pre-schema-28 read model kept only the latest
    /// DRG version of each id. Boot catch-up must backfill it from the engine
    /// snapshot, so an older version the engine retains is visible again and
    /// deleting the latest restores it — WITHOUT resetting any other projected
    /// history (a standalone decision evaluation lives only in the read model).
    /// #3241: a read model written before `sequence_flows_taken` (v38) is
    /// warm-resumed with its cursor past every `SequenceFlowTaken`; the boot
    /// catch-up backfills the taken flows from the surviving journal.
    #[test]
    fn v38_read_model_backfills_taken_flows_on_resume() {
        let dir = temp_dir("readmodel-schema38-flows");
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let store_path = dir.join("read-model.sqlite");
        let mut engine = crate::journal::Journal::in_memory_partition(0);
        let def = nanobpmn_engine_core::ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .flow_id("f1")
            .build()
            .unwrap();
        let mut events = Vec::new();
        events.extend(
            engine
                .apply_synced(Command::DeployProcess(def))
                .unwrap()
                .iter()
                .cloned(),
        );
        events.extend(
            engine
                .apply_synced(Command::create_instance("p"))
                .unwrap()
                .iter()
                .cloned(),
        );
        let instance = events
            .iter()
            .find_map(|e| match e {
                Event::SequenceFlowTaken { instance_key, .. } => Some(*instance_key),
                _ => None,
            })
            .expect("a flow is taken");
        {
            let store = crate::readstore::ReadStore::open(Some(&store_path)).expect("read store");
            let refs: Vec<&Event> = events.iter().collect();
            store.export(&refs).expect("export");
        }
        {
            // Rewind to v38: no taken-flow tables, cursor kept.
            let conn = rusqlite::Connection::open(&store_path).expect("raw open");
            conn.execute_batch(
                "DROP TABLE sequence_flows_taken; DROP TABLE sequence_flow_ids_taken; \
                 UPDATE meta SET v = 38 WHERE k = 'schema_version';",
            )
            .expect("rewind to v38");
        }
        let store = crate::readstore::ReadStore::open(Some(&store_path)).expect("migrated store");
        assert!(store.sequence_flow_ids_taken(instance).is_empty());
        let refs: Vec<&Event> = events.iter().collect();
        catch_up_shard(
            &store,
            0,
            &refs,
            Some(engine.engine_state()),
            TailRoute::Local,
        )
        .expect("catch up");
        assert_eq!(store.exported_position(), events.len());
        assert_eq!(
            store
                .sequence_flow_ids_taken(instance)
                .into_iter()
                .map(|t| t.flow)
                .collect::<Vec<_>>(),
            vec!["f1".to_string()]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn schema_28_upgrade_backfills_older_retained_drg_versions() {
        use crate::readstore::ReadStore;

        let dir = temp_dir("readmodel-schema28-reseed");
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let store_path = dir.join("read-model.sqlite");
        let mut engine = crate::journal::Journal::in_memory_partition(0);
        let dmn = |text: &str| {
            nanobpmn_engine_core::dmn::parse_dmn(&format!(
                r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greet" name="greet">
                  <decision id="base" name="Base">
                    <literalExpression id="bl"><text>"{text}"</text></literalExpression>
                  </decision>
                </definitions>"#
            ))
            .unwrap()
        };
        let mut events = Vec::new();
        for text in ["v1", "v2"] {
            let evs = engine
                .apply_synced(Command::DeployDecisionRequirements(vec![dmn(text)]))
                .unwrap();
            events.extend(evs.iter().cloned());
        }
        let evaluated = engine
            .apply_synced(Command::EvaluateDecision {
                decision: nanobpmn_engine_core::DecisionReference::Id("base".into()),
                variables: Default::default(),
            })
            .unwrap();
        events.extend(evaluated.iter().cloned());
        let mut drg_keys: Vec<u64> = engine
            .engine_state()
            .decision_requirements_versions
            .keys()
            .copied()
            .collect();
        drg_keys.sort_unstable();
        assert_eq!(drg_keys.len(), 2, "the engine retains both versions");
        let (v1, v2) = (drg_keys[0], drg_keys[1]);
        {
            let store = ReadStore::open(Some(&store_path)).expect("read store");
            let refs: Vec<&Event> = events.iter().collect();
            store.export(&refs).expect("export deploys");
        }
        {
            // Rewind the store to its pre-v28 shape: no per-version rows.
            let conn = rusqlite::Connection::open(&store_path).expect("raw open");
            conn.execute_batch(
                "DELETE FROM decision_requirements_versions; \
                 DELETE FROM decision_definition_versions; \
                 UPDATE meta SET v = 27 WHERE k = 'schema_version';",
            )
            .expect("rewind to v27");
        }
        let store = ReadStore::open(Some(&store_path)).expect("migrated store");
        assert!(store.definition_versions_backfill_pending().expect("flag"));
        let refs: Vec<&Event> = events.iter().collect();
        catch_up_shard(
            &store,
            0,
            &refs,
            Some(engine.engine_state()),
            TailRoute::Local,
        )
        .expect("catch up");
        assert!(!store.definition_versions_backfill_pending().expect("flag"));
        assert_eq!(store.exported_position(), events.len());
        assert_eq!(
            store.decision_instances().len(),
            1,
            "the standalone evaluation history survives the upgrade"
        );
        assert_eq!(
            store.decision_requirements_by_key(v2).map(|d| d.drg_key),
            Some(v2),
            "the latest version is projected"
        );
        let deleted = engine
            .apply_synced(Command::DeleteResource {
                resource_key: v2,
                distributed: None,
                attempt: 0,
                delete_history: false,
                drain: true,
            })
            .unwrap();
        let refs: Vec<&Event> = deleted.iter().collect();
        store.export(&refs).expect("export deletion");
        // Deleting the latest re-points the id at v1, which only the backfilled
        // per-version rows can supply: the older retained version is visible.
        let drgs = store.decision_requirements();
        assert_eq!(drgs.len(), 1, "v1 is visible after the backfill: {drgs:?}");
        assert_eq!(drgs[0].drg_key, v1);

        let _ = fs::remove_dir_all(&dir);
    }

    /// #2589: a runtime Raft snapshot adoption must reconcile the live read
    /// model with the adopted state (snapshot-only deployments and instances
    /// were never projected), keep the cursor at the already-projected
    /// position, report the Active-row change for the in-flight gauge, and
    /// close the rows of the superseded state the snapshot proves settled.
    #[test]
    fn adopted_snapshot_reconciles_the_live_read_model_and_keeps_the_cursor() {
        use nanobpmn_engine_core::Command;

        use crate::readstore::{ProjectionSink, ReadStore};

        // The leader's state: a deployment and two live instances this
        // follower never projected.
        let mut leader = crate::journal::Journal::in_memory_partition(0);
        let _ = leader.apply_synced(Command::DeployProcess(demo())).unwrap();
        let _ = leader
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let _ = leader
            .apply_synced(Command::create_instance("demo"))
            .unwrap();

        // The follower's read model: an unrelated projection.
        let mut stale = crate::journal::Journal::in_memory_partition(0);
        let events = stale.apply_synced(Command::DeployProcess(demo())).unwrap();
        let mut all: Vec<Event> = events.to_vec();
        all.extend(
            stale
                .apply_synced(Command::create_instance("demo"))
                .unwrap()
                .iter()
                .cloned(),
        );
        let store = ReadStore::open(None).expect("read store");
        store
            .export(&all.iter().collect::<Vec<_>>())
            .expect("export");
        let cursor = store.exported_position();
        assert_eq!(store.active_instance_count(), 1);

        let delta = ProjectionSink::reseed_from_adopted_state(&store, leader.engine_state(), true)
            .expect("reconcile");

        let leader_keys: Vec<_> = leader.engine_state().instances.keys().copied().collect();
        for key in &leader_keys {
            assert!(
                store.process_instance(*key).is_some(),
                "the read model must hold the adopted instance {key}"
            );
        }
        assert_eq!(
            delta,
            store.active_instance_count() as i64 - 1,
            "the reconcile reports the net Active-row change for the gauge"
        );
        assert_eq!(
            store.exported_position(),
            cursor,
            "the reconcile must keep the cursor at the already-projected position"
        );
    }

    fn two_task_demo() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("demo")
            .start_event("start")
            .service_task("first", "first-work")
            .service_task("second", "second-work")
            .end_event("end")
            .connect("start", "first")
            .connect("first", "second")
            .connect("second", "end")
            .build()
            .expect("valid two-task process")
    }

    /// #4906: element-instance `startDate`/`endDate` are the instants the log
    /// recorded, not the projecting replica's clock. The leader, a replica that
    /// replays the journal much later and one reseeded from a snapshot all
    /// report the same dates, for a completed, an open and a cancelled element.
    #[test]
    fn element_instance_dates_are_the_log_instants_on_every_replica() {
        use nanobpmn_engine_core::Command;

        use crate::readstore::{ProjectionSink, ReadStore};

        const START: u64 = 1_000_000;
        const FIRST_DONE: u64 = 2_000_000;
        const CANCELLED: u64 = 3_000_000;

        let project = |events: &[Event]| {
            let store = ReadStore::open(None).expect("read store");
            store
                .export(&events.iter().collect::<Vec<_>>())
                .expect("export");
            store
        };
        let dates = |store: &ReadStore| {
            let mut rows: Vec<_> = store
                .element_instances()
                .iter()
                .map(|e| (e.element_id.clone(), e.start_date_ms, e.end_date_ms))
                .collect();
            rows.sort_unstable();
            rows
        };
        let row = |id: &str, start, end| (id.to_string(), start, end);

        let dir = temp_dir("element-dates");
        let (mut j, _) = crate::journal::Journal::open_segmented(&dir).expect("open");
        let mut all: Vec<Event> = Vec::new();
        let run = |j: &mut crate::journal::Journal, c, now, all: &mut Vec<Event>| {
            let (events, commit) = j.apply_command_at(c, now).expect("apply");
            commit.blocking_wait();
            all.extend(events.iter().cloned());
        };
        run(&mut j, Command::DeployProcess(two_task_demo()), 1, &mut all);
        run(&mut j, Command::create_instance("demo"), START, &mut all);
        let first = j.activate_jobs("first-work", "w", 1, 1_000, START);
        run(
            &mut j,
            Command::complete_job(first[0].key),
            FIRST_DONE,
            &mut all,
        );

        let open = vec![
            row("first", START, Some(FIRST_DONE)),
            row("second", FIRST_DONE, None),
            row("start", START, Some(START)),
        ];
        assert_eq!(dates(&project(&all)), open, "live projection");

        // A restart replays the journal; its snapshot reseeds an empty read
        // model with the open element's real start.
        drop(j);
        let (recovered, _) = recover(&dir).expect("recover");
        let snapshot = serde_json::to_string(&recovered.snapshot()).expect("encode");
        let snapshot = serde_json::from_str(&snapshot).expect("decode");
        let engine = nanobpmn_engine_core::Engine::from_snapshot(snapshot);
        let reseeded = ReadStore::open(None).expect("read store");
        ProjectionSink::reseed_from_adopted_state(&reseeded, engine.state(), true).expect("reseed");
        assert_eq!(dates(&reseeded), [row("second", FIRST_DONE, None)]);

        // Adopting that snapshot over an existing projection keeps every date.
        let adopted = project(&all);
        ProjectionSink::reseed_from_adopted_state(&adopted, engine.state(), false).expect("adopt");
        assert_eq!(dates(&adopted), open, "adopted snapshot");

        let (mut j, _) = crate::journal::Journal::open_segmented(&dir).expect("reopen");
        let instance = first[0].instance_key;
        run(
            &mut j,
            Command::cancel_instance(instance),
            CANCELLED,
            &mut all,
        );
        drop(j);
        let (_, recovery) = recover(&dir).expect("recover");
        assert_eq!(recovery.events, all, "the journal holds every record");
        let ended = vec![
            row("first", START, Some(FIRST_DONE)),
            row("second", FIRST_DONE, Some(CANCELLED)),
            row("start", START, Some(START)),
        ];
        assert_eq!(dates(&project(&all)), ended, "live projection");
        assert_eq!(dates(&project(&recovery.events)), ended, "journal replay");
        // The reseeded store then follows the log to the same end.
        let tail = &all[all.len() - 1..];
        reseeded
            .export(&tail.iter().collect::<Vec<_>>())
            .expect("export");
        assert_eq!(
            dates(&reseeded),
            [row("second", FIRST_DONE, Some(CANCELLED))]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2589 review (data loss): adopting a snapshot must not delete the
    /// event-derived history the snapshot cannot rebuild. A completed task
    /// followed by a waiting task keeps its completed element-instance and job
    /// rows, and a job whose lock expired keeps its `last_update_ms` (the
    /// snapshot only knows its creation instant), even when the adopted state
    /// is the very state the read model already reflects.
    #[test]
    fn adoption_reconcile_keeps_event_derived_history() {
        use nanobpmn_engine_core::{Command, JobState};
        use nanobpmn_read_model::ElementInstanceState;

        use crate::readstore::{ProjectionSink, ReadStore};

        let mut j = crate::journal::Journal::in_memory_partition(0);
        let mut all: Vec<Event> = Vec::new();
        let run = |j: &mut crate::journal::Journal, c: Command, all: &mut Vec<Event>| {
            all.extend(j.apply_synced(c).unwrap().iter().cloned());
        };
        run(&mut j, Command::DeployProcess(two_task_demo()), &mut all);
        run(&mut j, Command::create_instance("demo"), &mut all);
        let first = j.activate_jobs("first-work", "w", 1, 1_000, 0);
        run(&mut j, Command::complete_job(first[0].key), &mut all);
        // The waiting task's job: activated, then its lock expires.
        let second = j.activate_jobs("second-work", "w", 1, 1_000, 10);
        run(&mut j, Command::ExpireJobs { now: 50_000 }, &mut all);

        let store = ReadStore::open(None).expect("read store");
        store
            .export(&all.iter().collect::<Vec<_>>())
            .expect("export");
        let elements_before = store.element_instances();
        let completed_before: Vec<_> = elements_before
            .iter()
            .filter(|e| e.state == ElementInstanceState::Completed)
            .map(|e| (e.element_instance_key, e.end_date_ms))
            .collect();
        assert!(
            !completed_before.is_empty(),
            "the completed first task is projected"
        );
        let jobs_before = store.jobs();
        let expired_before = jobs_before
            .iter()
            .find(|r| r.key == second[0].key)
            .expect("the expired job's row");
        assert_eq!(expired_before.state, JobState::Created);

        let delta = ProjectionSink::reseed_from_adopted_state(&store, j.engine_state(), true)
            .expect("reconcile");
        assert_eq!(delta, 0, "an unchanged snapshot moves no Active row");

        let completed_after: Vec<_> = store
            .element_instances()
            .iter()
            .filter(|e| e.state == ElementInstanceState::Completed)
            .map(|e| (e.element_instance_key, e.end_date_ms))
            .collect();
        assert_eq!(
            completed_after, completed_before,
            "completed element-instance history must survive the adoption"
        );
        let jobs_after = store.jobs();
        let first_after = jobs_after
            .iter()
            .find(|r| r.key == first[0].key)
            .expect("the completed job's row survives");
        assert_eq!(first_after.state, JobState::Completed);
        assert_eq!(
            first_after.worker.as_deref(),
            Some("w"),
            "a completed job keeps its worker attribution on adoption"
        );
        let expired_after = jobs_after
            .iter()
            .find(|r| r.key == second[0].key)
            .expect("the expired job's row");
        assert_eq!(
            expired_after.last_update_ms, expired_before.last_update_ms,
            "a job's last_update_ms must never move backwards on adoption"
        );
        assert_eq!(expired_after.state, JobState::Created);
        assert_eq!(
            expired_after.worker, None,
            "a released job sheds its stale owner"
        );
    }

    /// #2589 review: rows of an instance the adopted snapshot retains, which
    /// the snapshot proves settled (an element no longer open, a job no longer
    /// held), are closed; the instance state follows the snapshot.
    #[test]
    fn adoption_reconcile_closes_rows_the_snapshot_settled() {
        use nanobpmn_engine_core::{Command, JobState};
        use nanobpmn_read_model::ElementInstanceState;

        use crate::readstore::{ProjectionSink, ReadStore};

        let mut j = crate::journal::Journal::in_memory_partition(0);
        let mut projected: Vec<Event> = Vec::new();
        projected.extend(
            j.apply_synced(Command::DeployProcess(two_task_demo()))
                .unwrap()
                .iter()
                .cloned(),
        );
        projected.extend(
            j.apply_synced(Command::create_instance("demo"))
                .unwrap()
                .iter()
                .cloned(),
        );
        let store = ReadStore::open(None).expect("read store");
        store
            .export(&projected.iter().collect::<Vec<_>>())
            .expect("export");
        // The leader moves on: the first task completes (never projected here).
        let first = j.activate_jobs("first-work", "w", 1, 1_000, 0);
        let _ = j.apply_synced(Command::complete_job(first[0].key)).unwrap();
        // Keep the snapshot's view that the first job is gone.
        let mut adopted = j.engine_state().clone();
        adopted.jobs.remove(&first[0].key);

        ProjectionSink::reseed_from_adopted_state(&store, &adopted, true).expect("reconcile");

        let first_row = store
            .element_instances()
            .into_iter()
            .find(|e| e.element_id == "first")
            .expect("the first task row");
        assert_eq!(first_row.state, ElementInstanceState::Terminated);
        assert!(first_row.end_date_ms.is_some());
        assert!(
            store
                .element_instances()
                .iter()
                .any(|e| e.element_id == "second" && e.state == ElementInstanceState::Active),
            "the snapshot's open element is projected"
        );
        let job = store
            .jobs()
            .into_iter()
            .find(|r| r.key == first[0].key)
            .expect("the first job row");
        assert_eq!(job.state, JobState::Canceled);
        assert!(job.end_ms.is_some());
    }

    /// #2589 review: a crash after the marker was written but before the
    /// adoption was checkpointed boots an engine older than the adopted
    /// state. Boot must not reconcile that stale state (it would terminate
    /// the adoption's active rows) and keeps the marker; once confirmed, the
    /// reconcile runs and clears it together with its sidecar.
    #[test]
    fn boot_defers_reconcile_of_an_uncheckpointed_adoption() {
        use nanobpmn_engine_core::Command;

        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-reseed-unbased-2589");
        fs::create_dir_all(&dir).unwrap();
        let mut leader = crate::journal::Journal::in_memory_partition(0);
        let _ = leader.apply_synced(Command::DeployProcess(demo())).unwrap();
        let stale = leader.engine_state().clone();
        let _ = leader
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let marker = mark_reseed_pending(&dir, 0, 0, leader.engine_state(), true).unwrap();
        let store = ReadStore::open(None).expect("read store");
        restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &[], TailRoute::Local, None)
            .unwrap();
        assert_eq!(store.process_instances().len(), 1);
        assert!(
            !finish_pending_reseeds(&store, &dir, 0, Some(&stale), TailRoute::Local, false)
                .unwrap(),
            "a stale boot state is never reconciled"
        );
        assert_eq!(
            store.process_instances()[0].state,
            nanobpmn_engine_core::ProcessInstanceState::Active,
            "the adopted active instance is not terminated"
        );
        assert_eq!(pending_reseeds(&dir, 0).unwrap(), vec![marker.clone()]);

        confirm_reseed_based(&marker).unwrap();
        assert!(based_path(&marker).exists());
        assert!(
            finish_pending_reseeds(
                &store,
                &dir,
                0,
                Some(leader.engine_state()),
                TailRoute::Local,
                false
            )
            .unwrap()
        );
        assert!(pending_reseeds(&dir, 0).unwrap().is_empty());
        assert!(!based_path(&marker).exists(), "the sidecar is cleared too");
        confirm_reseed_based(&marker).expect("confirming a cleared marker is a no-op");
        assert!(!based_path(&marker).exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2589 review: an adoption whose exporter reconcile never committed
    /// before a restart left its durable marker; boot catch-up reconciles the
    /// shard with the recovered engine state and clears the marker. With the
    /// remote tail route the marker is only cleared.
    #[test]
    fn boot_finishes_a_pending_adoption_reconcile() {
        use nanobpmn_engine_core::Command;

        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-reseed-2589");
        fs::create_dir_all(&dir).unwrap();
        let mut leader = crate::journal::Journal::in_memory_partition(0);
        let _ = leader.apply_synced(Command::DeployProcess(demo())).unwrap();
        let _ = leader
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let store = ReadStore::open(None).expect("read store");

        // No marker: nothing to do.
        assert!(
            !finish_pending_reseeds(
                &store,
                &dir,
                0,
                Some(leader.engine_state()),
                TailRoute::Local,
                false
            )
            .unwrap()
        );
        assert!(store.process_instances().is_empty());

        let other = mark_reseed_pending(&dir, 1, 0, leader.engine_state(), true).unwrap();
        let first = mark_reseed_pending(&dir, 0, 0, leader.engine_state(), true).unwrap();
        let second = mark_reseed_pending(&dir, 0, 0, leader.engine_state(), true).unwrap();
        assert_ne!(first, second, "each adoption gets its own marker");
        confirm_reseed_based(&second).unwrap();
        assert!(
            finish_pending_reseeds(
                &store,
                &dir,
                0,
                Some(leader.engine_state()),
                TailRoute::Local,
                false
            )
            .unwrap()
        );
        assert_eq!(store.process_instances().len(), 1);
        assert!(pending_reseeds(&dir, 0).unwrap().is_empty());
        assert!(other.exists(), "another partition's marker is untouched");

        let third = mark_reseed_pending(&dir, 0, 0, leader.engine_state(), true).unwrap();
        confirm_reseed_based(&third).unwrap();
        let fresh = ReadStore::open(None).expect("read store");
        assert!(
            !finish_pending_reseeds(
                &fresh,
                &dir,
                0,
                Some(leader.engine_state()),
                TailRoute::Redeliver,
                false
            )
            .unwrap()
        );
        assert!(pending_reseeds(&dir, 0).unwrap().is_empty());
        clear_reseed_pending(&other).unwrap();
        clear_reseed_pending(&other).expect("clearing a gone marker is fine");
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2589 review: the live reconcile aligns every snapshot-owned field of
    /// a retained instance with the adopted state, not only rows it inserts:
    /// a resolved incident clears its flags, a reassigned user task moves, a
    /// settled timer wait disappears, a suspension and a migration land on the
    /// instance row, and a resource deletion is applied.
    #[test]
    fn adoption_reconcile_refreshes_snapshot_owned_fields() {
        use nanobpmn_engine_core::{Command, DeletedResourceKind, IncidentState};

        use crate::readstore::{ProjectionSink, ReadStore};

        let task = ProcessBuilder::new("task")
            .start_event("start")
            .user_task("ut")
            .end_event("end")
            .connect("start", "ut")
            .connect("ut", "end")
            .build()
            .expect("valid user-task process");
        let wait = ProcessBuilder::new("wait")
            .start_event("start")
            .timer_intermediate_catch_event("t", 60_000)
            .end_event("end")
            .connect("start", "t")
            .connect("t", "end")
            .build()
            .expect("valid timer process");
        let target = ProcessBuilder::new("target")
            .start_event("start")
            .user_task("ut2")
            .end_event("end")
            .connect("start", "ut2")
            .connect("ut2", "end")
            .build()
            .expect("valid target process");
        let doomed = ProcessBuilder::new("doomed")
            .start_event("start")
            .end_event("end")
            .connect("start", "end")
            .build()
            .expect("valid doomed process");

        let mut j = crate::journal::Journal::in_memory_partition(0);
        let mut all: Vec<Event> = Vec::new();
        let run = |j: &mut crate::journal::Journal, c: Command, all: &mut Vec<Event>| {
            all.extend(j.apply_synced(c).unwrap().iter().cloned());
        };
        for def in [demo(), task, wait, target, doomed] {
            run(&mut j, Command::DeployProcess(def), &mut all);
        }
        run(&mut j, Command::create_instance("task"), &mut all);
        run(&mut j, Command::create_instance("wait"), &mut all);
        run(&mut j, Command::create_instance("demo"), &mut all);
        let job = j.activate_jobs("demo-work", "w", 1, 1_000, 0);
        run(&mut j, Command::fail_job(job[0].key, 0, "boom"), &mut all);

        let store = ReadStore::open(None).expect("read store");
        store
            .export(&all.iter().collect::<Vec<_>>())
            .expect("export");
        let incident = store.incidents().into_iter().next().expect("an incident");
        assert_eq!(incident.state, IncidentState::Active);
        assert!(
            store
                .process_instance(incident.instance_key)
                .unwrap()
                .has_incident
        );
        assert_eq!(store.event_waits().len(), 1, "the timer wait is projected");

        // The adopted state differs only in snapshot-owned fields.
        let mut adopted = j.engine_state().clone();
        for inc in adopted.incidents.values_mut() {
            inc.state = IncidentState::Resolved;
        }
        let ut = adopted.user_tasks.values_mut().next().expect("a user task");
        ut.assignee = Some("bob".into());
        ut.priority = 80;
        let task_instance = ut.instance_key;
        let wait_instance = adopted.timers.values().next().unwrap().instance_key;
        adopted.timers.clear();
        let target_key = adopted.processes["target"].key;
        let doomed_key = adopted.processes["doomed"].key;
        adopted
            .deleted_resources
            .insert(doomed_key, DeletedResourceKind::Process);
        let wait_inst = adopted.instances.get_mut(&wait_instance).unwrap();
        wait_inst.suspended_at = Some(123);
        let task_inst = adopted.instances.get_mut(&task_instance).unwrap();
        task_inst.process_id = "target".into();
        task_inst.process_definition_key = target_key;
        // A non-identity element mapping `ut` -> `ut2`.
        for id in task_inst.active.values_mut() {
            if id.as_str() == "ut" {
                *id = "ut2".into();
            }
        }
        for t in adopted.user_tasks.values_mut() {
            t.element_id = "ut2".into();
        }
        for job in adopted.jobs.values_mut() {
            if job.instance_key == task_instance {
                job.element_id = "ut2".into();
            }
        }

        ProjectionSink::reseed_from_adopted_state(&store, &adopted, true).expect("reconcile");

        let incident = store.incidents().into_iter().next().unwrap();
        assert_eq!(incident.state, IncidentState::Resolved);
        assert!(
            !store
                .process_instance(incident.instance_key)
                .unwrap()
                .has_incident
        );
        assert!(
            store
                .element_instances()
                .iter()
                .all(|e| !e.has_incident && e.incident_key.is_none()),
            "a resolved incident leaves no element flag"
        );
        let task_row = store.user_tasks().into_iter().next().unwrap();
        assert_eq!(task_row.assignee.as_deref(), Some("bob"));
        assert_eq!(task_row.priority, 80);
        assert_eq!(task_row.process_definition_key, target_key.to_string());
        assert_eq!(
            task_row.element_id, "ut2",
            "the mapped id lands on the task"
        );
        let el = store
            .element_instances()
            .into_iter()
            .find(|e| e.element_instance_key == task_row.element_instance_key)
            .expect("the task's element row");
        assert_eq!(el.element_id, "ut2", "the mapped id lands on the element");
        assert_eq!(el.element_type, "USER_TASK");
        assert!(store.event_waits().is_empty(), "a settled wait is removed");
        assert_eq!(
            store
                .process_instance(wait_instance)
                .unwrap()
                .suspended_date_ms,
            Some(123)
        );
        assert_eq!(
            store
                .process_instance(task_instance)
                .unwrap()
                .process_definition_key,
            target_key.to_string()
        );
        assert!(
            store
                .process_definitions()
                .iter()
                .all(|d| d.key != doomed_key),
            "a snapshot-only deletion is applied"
        );
    }

    /// #2589 review (round 5): an adoption reconcile must not blank or leave
    /// stale any event-derived column the snapshot projection also owns — a
    /// DRG's synthesized resource name on an unchanged snapshot, the
    /// retry/ownership flags of an absent (now canceled) failed job, the
    /// name/type of an element an identity-mapped migration re-homed, and the
    /// definition identity of the migrated instance's variables.
    #[test]
    fn adoption_reconcile_keeps_derived_columns_consistent() {
        use nanobpmn_engine_core::{Command, JobState};

        use crate::readstore::{ProjectionSink, ReadStore};

        let src = ProcessBuilder::new("src")
            .start_event("start")
            .user_task("ut")
            .end_event("end")
            .connect("start", "ut")
            .connect("ut", "end")
            .build()
            .expect("valid source process");
        let dst = ProcessBuilder::new("dst")
            .start_event("start")
            .service_task("ut", "dst-work")
            .end_event("end")
            .connect("start", "ut")
            .connect("ut", "end")
            .build()
            .expect("valid target process");
        let drg = nanobpmn_engine_core::dmn::parse_dmn(
            r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greet" name="greet">
              <decision id="base" name="Base">
                <literalExpression id="bl"><text>"v1"</text></literalExpression>
              </decision>
            </definitions>"#,
        )
        .unwrap();

        let mut j = crate::journal::Journal::in_memory_partition(0);
        let mut all: Vec<Event> = Vec::new();
        let run = |j: &mut crate::journal::Journal, c: Command, all: &mut Vec<Event>| {
            all.extend(j.apply_synced(c).unwrap().iter().cloned());
        };
        for def in [demo(), src, dst] {
            run(&mut j, Command::DeployProcess(def), &mut all);
        }
        run(
            &mut j,
            Command::DeployDecisionRequirements(vec![drg]),
            &mut all,
        );
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("x".to_string(), nanobpmn_engine_core::Value::Bool(true));
        run(&mut j, Command::create_instance_with("src", vars), &mut all);
        run(&mut j, Command::create_instance("demo"), &mut all);
        let job = j.activate_jobs("demo-work", "w", 1, 1_000, 0);
        run(&mut j, Command::fail_job(job[0].key, 1, "boom"), &mut all);

        let store = ReadStore::open(None).expect("read store");
        store
            .export(&all.iter().collect::<Vec<_>>())
            .expect("export");
        assert_eq!(store.decision_requirements()[0].resource_name, "greet.dmn");
        let failed = store
            .jobs()
            .into_iter()
            .find(|r| r.key == job[0].key)
            .unwrap();
        assert!(failed.has_failed_with_retries_left);

        let mut adopted = j.engine_state().clone();
        adopted.jobs.remove(&job[0].key);
        let dst_key = adopted.processes["dst"].key;
        let src_instance = *adopted
            .instances
            .iter()
            .find(|(_, i)| i.process_id == "src")
            .unwrap()
            .0;
        let inst = adopted.instances.get_mut(&src_instance).unwrap();
        inst.process_id = "dst".into();
        inst.process_definition_key = dst_key;

        ProjectionSink::reseed_from_adopted_state(&store, &adopted, true).expect("reconcile");

        assert_eq!(
            store.decision_requirements()[0].resource_name,
            "greet.dmn",
            "an unchanged snapshot keeps the DRG resource name"
        );
        let canceled = store
            .jobs()
            .into_iter()
            .find(|r| r.key == job[0].key)
            .unwrap();
        assert_eq!(canceled.state, JobState::Canceled);
        assert!(
            !canceled.has_failed_with_retries_left,
            "no longer retry-eligible"
        );
        assert!(canceled.worker.is_none());
        let el = store
            .element_instances()
            .into_iter()
            .find(|e| e.instance_key == src_instance && e.element_id == "ut")
            .expect("the migrated element row");
        assert_eq!(
            el.element_type, "SERVICE_TASK",
            "target metadata on an unchanged id"
        );
        let var = store
            .variables()
            .into_iter()
            .find(|v| v.instance_key == src_instance)
            .expect("the instance variable");
        assert_eq!(var.process_definition_id, "dst");
        assert_eq!(var.process_definition_key, dst_key.to_string());
    }

    /// #2589 review: a job the snapshot re-homed to a target element, whose
    /// row already went terminal before the adoption, takes the target
    /// definition identity with the target element id, never pairing the new
    /// id with the source definition.
    #[test]
    fn adoption_reconcile_rehomes_terminal_mapped_rows() {
        use nanobpmn_engine_core::Command;

        use crate::readstore::{ProjectionSink, ReadStore};

        let dst = ProcessBuilder::new("dst")
            .start_event("start")
            .service_task("work2", "demo-work")
            .end_event("end")
            .connect("start", "work2")
            .connect("work2", "end")
            .build()
            .expect("valid target process");
        let mut j = crate::journal::Journal::in_memory_partition(0);
        let mut all = journal_events(
            &mut j,
            vec![
                Command::DeployProcess(demo()),
                Command::DeployProcess(dst),
                Command::create_instance("demo"),
                activate_demo_work(),
            ],
        );
        let job = activated_job_key(&all);
        let mut adopted = j.engine_state().clone();
        all.extend(journal_events(&mut j, vec![Command::complete_job(job)]));
        let store = ReadStore::open(None).expect("read store");
        store
            .export(&all.iter().collect::<Vec<_>>())
            .expect("export");

        let dst_key = adopted.processes["dst"].key;
        for inst in adopted.instances.values_mut() {
            inst.process_id = "dst".into();
            inst.process_definition_key = dst_key;
        }
        adopted.jobs.get_mut(&job).unwrap().element_id = "work2".into();
        ProjectionSink::reseed_from_adopted_state(&store, &adopted, true).expect("reconcile");

        let row = store.jobs().into_iter().find(|r| r.key == job).unwrap();
        assert_eq!(row.element_id, "work2");
        assert_eq!(row.process_definition_id, "dst");
        assert_eq!(row.process_definition_key, dst_key.to_string());
    }

    /// #2589 review: a business id only the adopted snapshot assigned to an
    /// existing instance row lands on it, as the assignment event would.
    #[test]
    fn adoption_reconcile_applies_snapshot_business_id() {
        use nanobpmn_engine_core::Command;

        use crate::readstore::{ProjectionSink, ReadStore};

        let mut j = crate::journal::Journal::in_memory_partition(0);
        let mut all: Vec<Event> = Vec::new();
        for c in [
            Command::DeployProcess(demo()),
            Command::create_instance("demo"),
        ] {
            all.extend(j.apply_synced(c).unwrap().iter().cloned());
        }
        let store = ReadStore::open(None).expect("read store");
        store
            .export(&all.iter().collect::<Vec<_>>())
            .expect("export");
        let mut adopted = j.engine_state().clone();
        let inst = adopted.instances.values_mut().next().unwrap();
        let key = inst.key;
        assert!(store.process_instance(key).unwrap().business_id.is_none());
        inst.business_id = Some("order-7".into());
        ProjectionSink::reseed_from_adopted_state(&store, &adopted, true).expect("reconcile");
        assert_eq!(
            store.process_instance(key).unwrap().business_id.as_deref(),
            Some("order-7")
        );
    }

    /// Runs `commands` on `journal`, returning every journaled event.
    fn journal_events(
        journal: &mut crate::journal::Journal,
        commands: Vec<nanobpmn_engine_core::Command>,
    ) -> Vec<Event> {
        let mut out = Vec::new();
        for command in commands {
            out.extend(journal.apply_synced(command).unwrap().iter().cloned());
        }
        out
    }

    fn activate_demo_work() -> nanobpmn_engine_core::Command {
        nanobpmn_engine_core::Command::ActivateJobs {
            job_type: "demo-work".into(),
            worker: "w".into(),
            max_jobs: 1,
            timeout: 1_000,
            now: 0,
            fetch_variables: Vec::new(),
            with_lease: false,
        }
    }

    fn activated_job_key(events: &[Event]) -> u64 {
        events
            .iter()
            .find_map(|e| match e {
                Event::JobActivated { job_key, .. } => Some(*job_key),
                _ => None,
            })
            .expect("a job was activated")
    }

    /// #3430 review: a pending adoption restored at boot records the adopted
    /// exporting phase, holding compaction at the pre-fence cursor, so a
    /// paused snapshot never resumes exporting unheld after a restart.
    #[test]
    fn boot_pending_adoption_restores_the_exporting_phase_and_hold() {
        use nanobpmn_engine_core::{Command, ExportingPhase};

        use crate::readstore::ReadStore;

        for phase in [ExportingPhase::Paused, ExportingPhase::SoftPaused] {
            let dir = temp_dir("pending-reseed-phase-3430");
            fs::create_dir_all(&dir).unwrap();
            let mut leader = crate::journal::Journal::in_memory_partition(0);
            let tail = journal_events(
                &mut leader,
                vec![
                    Command::DeployProcess(demo()),
                    Command::create_instance("demo"),
                ],
            );
            let mut adopted = leader.engine_state().clone();
            adopted.exporting_phase = phase;
            let fence = tail.len() as u64;
            let marker = mark_reseed_pending(&dir, 0, fence, &adopted, true).unwrap();
            confirm_reseed_based(&marker).unwrap();
            let store = ReadStore::open(None).expect("read store");
            let surviving: Vec<&Event> = tail.iter().collect();
            restore_pending_reseeds_before_tail(
                &store,
                &dir,
                0,
                0,
                &surviving,
                TailRoute::Local,
                None,
            )
            .unwrap();
            assert_eq!(store.exported_position() as u64, fence);
            let (got, hold) = store.exporting_state();
            assert_eq!(got, phase);
            assert!(hold.is_some_and(|h| h <= fence), "{phase:?}: hold {hold:?}");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #3430 review: in remote mode ([`TailRoute::Redeliver`]) a restart
    /// after a durable adoption whose remote watermark already sits at the
    /// fence has no phase event left to redeliver, so boot restores the
    /// adopted phase and hold into the watermark store without advancing the
    /// cursor. A watermark below the fence inside the surviving tail is left
    /// to the in-order redelivery only when that interval carries a phase
    /// event; a phase-free interval is governed by the adopted phase.
    #[test]
    fn redeliver_boot_restores_the_adopted_phase_at_the_fence() {
        use nanobpmn_engine_core::{Command, ExportingPhase};

        use crate::readstore::ReadStore;

        for phase in [ExportingPhase::Paused, ExportingPhase::SoftPaused] {
            let dir = temp_dir("pending-reseed-redeliver-phase-3430");
            fs::create_dir_all(&dir).unwrap();
            let mut leader = crate::journal::Journal::in_memory_partition(0);
            let tail = journal_events(
                &mut leader,
                vec![
                    Command::DeployProcess(demo()),
                    Command::create_instance("demo"),
                ],
            );
            let mut adopted = leader.engine_state().clone();
            adopted.exporting_phase = phase;
            let fence = tail.len() as u64;
            let marker = mark_reseed_pending(&dir, 0, fence, &adopted, true).unwrap();
            confirm_reseed_based(&marker).unwrap();
            let surviving: Vec<&Event> = tail.iter().collect();

            // Watermark below the fence, inside a phase-free tail: nothing
            // in the redelivered interval carries the phase, so it is
            // restored now and survives the marker cleanup.
            let below = ReadStore::open(None).expect("read store");
            restore_pending_reseeds_before_tail(
                &below,
                &dir,
                0,
                0,
                &surviving,
                TailRoute::Redeliver,
                None,
            )
            .unwrap();
            assert_eq!(below.exported_position(), 0, "no ack advanced");
            assert_eq!(below.exporting_state().0, phase, "phase-free tail");
            assert!(
                !finish_pending_reseeds(&below, &dir, 0, None, TailRoute::Redeliver, false)
                    .unwrap()
            );
            assert_eq!(below.exporting_state().0, phase, "kept after cleanup");
            assert_eq!(
                pending_reseeds(&dir, 0).unwrap().len(),
                1,
                "below fence: kept"
            );

            // A tail carrying a phase event below the fence: left to the
            // in-order redelivery.
            let mut phased = tail.clone();
            phased.extend(journal_events(
                &mut leader,
                vec![Command::SetExportingPhase { phase, revision: 1 }],
            ));
            let phased_fence = phased.len() as u64;
            let phased_dir = temp_dir("pending-reseed-redeliver-phased-3430");
            fs::create_dir_all(&phased_dir).unwrap();
            let pm = mark_reseed_pending(&phased_dir, 0, phased_fence, &adopted, true).unwrap();
            confirm_reseed_based(&pm).unwrap();
            let phased_refs: Vec<&Event> = phased.iter().collect();
            let inorder = ReadStore::open(None).expect("read store");
            let at_fence = restore_pending_reseeds_before_tail(
                &inorder,
                &phased_dir,
                0,
                0,
                &phased_refs,
                TailRoute::Redeliver,
                None,
            )
            .unwrap();
            assert_eq!(inorder.exporting_state().0, ExportingPhase::Exporting);
            assert_eq!(
                at_fence,
                [(phased.len(), phase, adopted.exporting_revision)],
                "the adopted phase applies at the fence, after the pre-fence event"
            );
            let _ = fs::remove_dir_all(&phased_dir);

            // Watermark at the fence: restored, cursor untouched.
            let store = ReadStore::open(None).expect("read store");
            store.advance_exported(tail.len()).unwrap();
            restore_pending_reseeds_before_tail(
                &store,
                &dir,
                0,
                0,
                &surviving,
                TailRoute::Redeliver,
                None,
            )
            .unwrap();
            assert_eq!(store.exported_position() as u64, fence, "no ack advanced");
            let (got, hold) = store.exporting_state();
            assert_eq!(got, phase);
            assert!(hold.is_some_and(|h| h <= fence), "{phase:?}: hold {hold:?}");
            assert!(
                !finish_pending_reseeds(&store, &dir, 0, None, TailRoute::Redeliver, false)
                    .unwrap()
            );
            assert_eq!(
                store.exporting_state().0,
                phase,
                "kept after the marker clears"
            );
            assert!(
                pending_reseeds(&dir, 0).unwrap().is_empty(),
                "at fence: cleared"
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #3430 review: a pre-fence phase event that DIFFERS from the adopted
    /// phase (the follower never saw the leader's later change that the
    /// snapshot carries) must not decide the phase past the fence: boot
    /// returns the adopted phase at the fence's offset into the redelivered
    /// tail, in both directions, and the marker cleanup cannot drop it.
    #[test]
    fn redeliver_boot_carries_a_differing_adopted_phase_to_the_fence() {
        use nanobpmn_engine_core::{Command, ExportingPhase};

        use crate::readstore::ReadStore;

        for (logged, adopted_phase) in [
            (ExportingPhase::Paused, ExportingPhase::Exporting),
            (ExportingPhase::Exporting, ExportingPhase::Paused),
        ] {
            let dir = temp_dir("pending-reseed-redeliver-differing-3430");
            fs::create_dir_all(&dir).unwrap();
            let mut leader = crate::journal::Journal::in_memory_partition(0);
            let mut tail = journal_events(
                &mut leader,
                vec![
                    Command::DeployProcess(demo()),
                    Command::SetExportingPhase {
                        phase: ExportingPhase::Paused,
                        revision: 1,
                    },
                ],
            );
            if logged == ExportingPhase::Exporting {
                tail.extend(journal_events(
                    &mut leader,
                    vec![Command::SetExportingPhase {
                        phase: ExportingPhase::Exporting,
                        revision: 2,
                    }],
                ));
            }
            assert!(tail.iter().any(|e| matches!(
                e,
                Event::ExportingPhaseSet { phase, .. } if *phase == logged
            )));
            let mut adopted = leader.engine_state().clone();
            adopted.exporting_phase = adopted_phase;
            let fence = tail.len() as u64;
            let marker = mark_reseed_pending(&dir, 0, fence, &adopted, true).unwrap();
            confirm_reseed_based(&marker).unwrap();
            tail.extend(journal_events(
                &mut leader,
                vec![Command::create_instance("demo")],
            ));
            let surviving: Vec<&Event> = tail.iter().collect();
            let store = ReadStore::open(None).expect("read store");
            let at_fence = restore_pending_reseeds_before_tail(
                &store,
                &dir,
                0,
                0,
                &surviving,
                TailRoute::Redeliver,
                None,
            )
            .unwrap();
            assert_eq!(
                at_fence,
                [(fence as usize, adopted_phase, adopted.exporting_revision)],
                "{logged:?} logged, {adopted_phase:?} adopted"
            );
            assert!(
                !finish_pending_reseeds(&store, &dir, 0, None, TailRoute::Redeliver, false)
                    .unwrap()
            );
            // The watermark has not reached the fence: the marker stays
            // durable, so a crash before the gate applies the phase re-applies
            // it on the second restart (a fresh, phase-less shard).
            assert_eq!(
                pending_reseeds(&dir, 0).unwrap().len(),
                1,
                "kept below fence"
            );
            let restarted = ReadStore::open(None).expect("read store");
            let again = restore_pending_reseeds_before_tail(
                &restarted,
                &dir,
                0,
                0,
                &surviving,
                TailRoute::Redeliver,
                None,
            )
            .unwrap();
            assert_eq!(again, at_fence, "second restart re-applies the phase");
            // Once the redelivered tail passes the fence, cleanup clears it.
            restarted.advance_exported(surviving.len()).unwrap();
            assert!(
                !finish_pending_reseeds(&restarted, &dir, 0, None, TailRoute::Redeliver, false)
                    .unwrap()
            );
            assert!(pending_reseeds(&dir, 0).unwrap().is_empty());
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #2589 review: a restart with a pending adoption whose pre-adoption
    /// journal events were never projected. Boot restores the marker's full
    /// state (instances, element instances, jobs) before the tail and skips
    /// every event below the marker's fence, so no row is duplicated or
    /// regressed by an older event, and the post-adoption tail lands on top.
    /// #3430 review: the live and boot marker cleanups share one retention
    /// rule — a marker whose fence the acknowledged watermark has not reached
    /// stays durable; a synchronous sink (`None`) clears it at once.
    #[test]
    fn adoption_marker_survives_until_watermark_reaches_its_fence() {
        let dir = temp_dir("marker-acked-3430");
        fs::create_dir_all(&dir).unwrap();
        let leader = crate::journal::Journal::in_memory_partition(0);
        let marker = mark_reseed_pending(&dir, 0, 5, leader.engine_state(), true).unwrap();
        assert!(!clear_reseed_pending_once_acked(&marker, Some(4)).unwrap());
        assert!(marker.exists(), "unacknowledged fence must keep the marker");
        assert!(clear_reseed_pending_once_acked(&marker, Some(5)).unwrap());
        assert!(!marker.exists());
        let marker = mark_reseed_pending(&dir, 0, 9, leader.engine_state(), true).unwrap();
        assert!(clear_reseed_pending_once_acked(&marker, None).unwrap());
        assert!(!marker.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn boot_restores_marker_state_and_skips_pre_adoption_events() {
        use nanobpmn_engine_core::{Command, ProcessInstanceState};

        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-reseed-fence-2589");
        fs::create_dir_all(&dir).unwrap();
        let mut leader = crate::journal::Journal::in_memory_partition(0);
        let mut tail = journal_events(
            &mut leader,
            vec![
                Command::DeployProcess(demo()),
                Command::create_instance("demo"),
                activate_demo_work(),
            ],
        );
        let job = activated_job_key(&tail);
        tail.extend(journal_events(
            &mut leader,
            vec![Command::complete_job(job)],
        ));
        let adopted = leader.engine_state().clone();
        let done: Vec<u64> = adopted.instances.keys().copied().collect();
        assert_eq!(done.len(), 1);
        assert_eq!(
            adopted.instances[&done[0]].state,
            ProcessInstanceState::Completed
        );
        // The snapshot covers every event so far; none was projected.
        let fence = tail.len() as u64;
        let marker = mark_reseed_pending(&dir, 0, fence, &adopted, true).unwrap();
        confirm_reseed_based(&marker).unwrap();
        // Post-adoption: a second instance, its job activated.
        tail.extend(journal_events(
            &mut leader,
            vec![Command::create_instance("demo"), activate_demo_work()],
        ));
        // The recovered state: the adopted shell evicted.
        let mut recovered = leader.engine_state().clone();
        recovered.instances.retain(|k, _| !done.contains(k));

        let store = ReadStore::open(None).expect("read store");
        let surviving: Vec<&Event> = tail.iter().collect();
        restore_pending_reseeds_before_tail(
            &store,
            &dir,
            0,
            0,
            &surviving,
            TailRoute::Redeliver,
            None,
        )
        .unwrap();
        assert_eq!(store.exported_position(), 0, "redeliver: no-op");
        restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &surviving, TailRoute::Local, None)
            .unwrap();
        assert_eq!(
            store.exported_position() as u64,
            fence,
            "cursor at the fence"
        );
        catch_up_shard(&store, 0, &surviving, Some(&recovered), TailRoute::Local).unwrap();
        assert!(
            finish_pending_reseeds(&store, &dir, 0, Some(&recovered), TailRoute::Local, false)
                .unwrap()
        );
        assert_eq!(store.exported_position(), tail.len());
        assert!(pending_reseeds(&dir, 0).unwrap().is_empty());

        let instances = store.process_instances();
        assert_eq!(instances.len(), 2, "no duplicate instance rows");
        let first = store.process_instance(done[0]).expect("adopted instance");
        assert_eq!(
            first.state,
            ProcessInstanceState::Completed,
            "the adopted completion is not regressed by its older creation event"
        );
        let jobs = store.jobs();
        assert_eq!(jobs.len(), 2, "one job per instance, none duplicated");
        let mut keys: Vec<u64> = store
            .element_instances()
            .iter()
            .map(|e| e.element_instance_key)
            .collect();
        let n = keys.len();
        keys.sort_unstable();
        keys.dedup();
        assert_eq!(keys.len(), n, "no duplicate element instance rows");
        let _ = fs::remove_dir_all(&dir);
    }

    /// #3971 item 1: after restoring a `Paused` adoption on the local route,
    /// a phase-free post-fence tail is handed to the exporting-phase gate
    /// (held by the pause), so the final reconcile against the recovered
    /// state -- which already holds the post-fence instance -- is deferred
    /// with the markers, instead of leaking that instance into the
    /// projection while hard-paused.
    #[test]
    fn paused_local_boot_defers_the_final_reconcile_behind_the_gate() {
        use nanobpmn_engine_core::{Command, ExportingPhase};

        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-reseed-paused-local-3971");
        fs::create_dir_all(&dir).unwrap();
        let mut leader = crate::journal::Journal::in_memory_partition(0);
        let mut tail = journal_events(
            &mut leader,
            vec![
                Command::DeployProcess(demo()),
                Command::create_instance("demo"),
            ],
        );
        let mut adopted = leader.engine_state().clone();
        adopted.exporting_phase = ExportingPhase::Paused;
        adopted.exporting_revision = 1;
        let fence = tail.len() as u64;
        let marker = mark_reseed_pending(&dir, 0, fence, &adopted, true).unwrap();
        confirm_reseed_based(&marker).unwrap();
        // Post-fence, phase-free: a second instance the pause must hold.
        tail.extend(journal_events(
            &mut leader,
            vec![Command::create_instance("demo")],
        ));
        let recovered = leader.engine_state().clone();
        assert_eq!(recovered.instances.len(), 2);

        let store = ReadStore::open(None).expect("read store");
        let surviving: Vec<&Event> = tail.iter().collect();
        restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &surviving, TailRoute::Local, None)
            .unwrap();
        assert_eq!(
            store.exporting_state(),
            (ExportingPhase::Paused, Some(fence))
        );
        let routed =
            catch_up_shard(&store, 0, &surviving, Some(&recovered), TailRoute::Local).unwrap();
        assert!(!routed.is_empty(), "the paused tail goes to the gate");
        assert!(
            !finish_pending_reseeds(
                &store,
                &dir,
                0,
                Some(&recovered),
                TailRoute::Local,
                !routed.is_empty(),
            )
            .unwrap(),
            "no reconcile while the tail is gated"
        );
        assert_eq!(
            store.process_instances().len(),
            1,
            "the post-fence instance stays held behind the pause"
        );
        assert_eq!(
            pending_reseeds(&dir, 0).unwrap(),
            vec![marker],
            "the marker survives for a later boot"
        );
        assert_eq!(store.exported_position() as u64, fence);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #3971 item 2: an older pending `Exporting` adoption marker (fence 5)
    /// restored after a newer soft pause was recorded (hold 4, ack through
    /// 5) on a restart with the existing store is rejected by its revision,
    /// on both routes, so the hold stays at the original pause boundary.
    /// Likewise, replaying the older resume event before the recorded pause
    /// keeps the hold.
    #[test]
    fn stale_adoption_marker_cannot_move_a_newer_pause_hold() {
        use nanobpmn_engine_core::{ExportingPhase, exporting_compaction_watermark};

        use crate::readstore::{ProjectionSink, ReadStore};

        for route in [TailRoute::Local, TailRoute::Redeliver] {
            let dir = temp_dir("stale-marker-ordering-3971");
            fs::create_dir_all(&dir).unwrap();
            let path = dir.join("watermark.db");
            let leader = crate::journal::Journal::in_memory_partition(0);
            let mut stale = leader.engine_state().clone();
            stale.exporting_phase = ExportingPhase::Exporting;
            stale.exporting_revision = 1;
            {
                let store = ReadStore::open(Some(&path)).expect("open");
                store.advance_exported(4).unwrap();
                ProjectionSink::record_exporting_phase(&store, ExportingPhase::SoftPaused, 2)
                    .unwrap();
                mark_reseed_pending(&dir, 0, 5, &stale, true).unwrap();
                store.advance_exported(1).unwrap();
            }
            // Restart with the existing store.
            let store = ReadStore::open(Some(&path)).expect("reopen");
            assert_eq!(store.exported_position(), 5);
            restore_pending_reseeds_before_tail(&store, &dir, 0, 5, &[], route, None).unwrap();
            assert_eq!(
                store.exporting_state(),
                (ExportingPhase::SoftPaused, Some(4)),
                "{route:?}: the stale marker is rejected"
            );
            // The remote-restart replay: the older resume, then the pause.
            ProjectionSink::record_exporting_phase(&store, ExportingPhase::Exporting, 1).unwrap();
            ProjectionSink::record_exporting_phase(&store, ExportingPhase::SoftPaused, 2).unwrap();
            assert_eq!(
                exporting_compaction_watermark(
                    store.exported_position() as u64,
                    store.exporting_state().1
                ),
                4,
                "{route:?}: compaction never passes the original pause boundary"
            );
            // A newer resume still lifts it.
            ProjectionSink::record_exporting_phase(&store, ExportingPhase::Exporting, 3).unwrap();
            assert_eq!(store.exporting_state(), (ExportingPhase::Exporting, None));
            drop(store);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #2589 review: the journal interval below a marker's fence is replayed
    /// before the marker's state is reconciled. When the shard was reset after
    /// an earlier adoption supplied a snapshot-only deployment, a migration to
    /// it in that interval must still find its target definition: boot restores
    /// the marker's definitions first instead of failing.
    #[test]
    fn boot_replays_a_migration_to_a_snapshot_only_definition() {
        use nanobpmn_engine_core::{Command, ProcessInstanceState};

        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-reseed-migrate-2589");
        fs::create_dir_all(&dir).unwrap();
        let mut leader = crate::journal::Journal::in_memory_partition(0);
        let mut tail = journal_events(&mut leader, vec![Command::DeployProcess(demo())]);
        // The target deployment reached this node only inside an earlier
        // adopted snapshot (whose marker already cleared), and the shard was
        // reset since: its deploy events are in no journal this boot reads.
        let mut target_def = demo();
        target_def.id = "demo-v2".into();
        let _snapshot_only = journal_events(&mut leader, vec![Command::DeployProcess(target_def)]);
        let target = leader.engine_state().processes["demo-v2"].key;
        tail.extend(journal_events(
            &mut leader,
            vec![Command::create_instance("demo")],
        ));
        let instance = *leader.engine_state().instances.keys().next().unwrap();
        tail.extend(journal_events(
            &mut leader,
            vec![Command::migrate_instance(
                instance,
                target,
                vec![("work".into(), "work".into())],
            )],
        ));
        let adopted = leader.engine_state().clone();
        let marker = mark_reseed_pending(&dir, 0, tail.len() as u64, &adopted, true).unwrap();
        confirm_reseed_based(&marker).unwrap();

        let store = ReadStore::open(None).expect("read store");
        let surviving: Vec<&Event> = tail.iter().collect();
        restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &surviving, TailRoute::Local, None)
            .expect("the interval replays over the restored target definition");
        assert_eq!(store.exported_position(), tail.len());
        let row = store.process_instance(instance).expect("migrated instance");
        assert_eq!(row.state, ProcessInstanceState::Active);
        assert_eq!(row.process_definition_key, target.to_string());
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2589 review: as above, but the migrated instance then completes and
    /// the target version is deleted before the adoption, so the marker's
    /// state holds it only in the deletion archive. The interval must still
    /// replay (the archived version is restored as a prerequisite), and the
    /// deleted version must not survive the adoption boundary.
    #[test]
    fn boot_replays_a_migration_to_a_definition_deleted_in_the_interval() {
        use nanobpmn_engine_core::{Command, ProcessInstanceState};

        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-reseed-migrate-deleted-2589");
        fs::create_dir_all(&dir).unwrap();
        let mut leader = crate::journal::Journal::in_memory_partition(0);
        let mut tail = journal_events(&mut leader, vec![Command::DeployProcess(demo())]);
        let mut target_def = demo();
        target_def.id = "demo-v2".into();
        let _snapshot_only = journal_events(&mut leader, vec![Command::DeployProcess(target_def)]);
        let target = leader.engine_state().processes["demo-v2"].key;
        tail.extend(journal_events(
            &mut leader,
            vec![Command::create_instance("demo")],
        ));
        let instance = *leader.engine_state().instances.keys().next().unwrap();
        tail.extend(journal_events(
            &mut leader,
            vec![
                Command::migrate_instance(instance, target, vec![("work".into(), "work".into())]),
                activate_demo_work(),
            ],
        ));
        let job = activated_job_key(&tail);
        tail.extend(journal_events(
            &mut leader,
            vec![
                Command::complete_job(job),
                Command::DeleteResource {
                    resource_key: target,
                    distributed: None,
                    attempt: 0,
                    delete_history: false,
                    drain: true,
                },
            ],
        ));
        let adopted = leader.engine_state().clone();
        assert!(
            adopted
                .deleted_resource_archive
                .processes
                .contains_key(&target),
            "the target survives only in the deletion archive"
        );
        let marker = mark_reseed_pending(&dir, 0, tail.len() as u64, &adopted, true).unwrap();
        confirm_reseed_based(&marker).unwrap();

        let store = ReadStore::open(None).expect("read store");
        let surviving: Vec<&Event> = tail.iter().collect();
        restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &surviving, TailRoute::Local, None)
            .expect("the interval replays over the restored archived definition");
        assert_eq!(store.exported_position(), tail.len());
        let row = store.process_instance(instance).expect("migrated instance");
        assert_eq!(row.state, ProcessInstanceState::Completed);
        assert!(
            store.process_definition_by_key(target).is_none(),
            "the deleted version does not outlive the adoption"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2589 review: a crash between removing a marker and its `.based`
    /// sidecar leaves an orphaned confirmation. A later adoption at the same
    /// fence must not reuse that pathname, or it would look checkpointed
    /// before its adoption became the recovery base.
    #[test]
    fn a_new_marker_never_inherits_an_orphaned_confirmation() {
        let dir = temp_dir("pending-reseed-orphan-based-2589");
        fs::create_dir_all(&dir).unwrap();
        let state = nanobpmn_engine_core::State::default();
        let first = mark_reseed_pending(&dir, 0, 7, &state, true).unwrap();
        confirm_reseed_based(&first).unwrap();
        // Crash mid-`remove_marker`: the marker is gone, its sidecar is not.
        fs::remove_file(&first).unwrap();
        assert!(based_path(&first).exists());
        assert!(pending_reseeds(&dir, 0).unwrap().is_empty());

        let second = mark_reseed_pending(&dir, 0, 7, &state, true).unwrap();
        assert_ne!(
            second, first,
            "the orphaned sidecar's generation is skipped"
        );
        assert!(
            !reseed_is_based(&second),
            "an unconfirmed adoption never looks checkpointed"
        );
        assert_eq!(pending_reseeds(&dir, 0).unwrap(), vec![second.clone()]);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2589 review: two adoptions pending at restart are restored in
    /// adoption order, so an instance only the first snapshot held (absent
    /// from the second and from the recovered state) keeps its row. A marker
    /// whose fence is behind the cursor (its reconcile already committed) is
    /// skipped, so later projected rows never regress.
    #[test]
    fn boot_restores_every_pending_adoption_in_order() {
        use nanobpmn_engine_core::{Command, ProcessInstanceState};

        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-reseed-two-2589");
        fs::create_dir_all(&dir).unwrap();
        let mut leader = crate::journal::Journal::in_memory_partition(0);
        let mut tail = journal_events(
            &mut leader,
            vec![
                Command::DeployProcess(demo()),
                Command::create_instance("demo"),
                activate_demo_work(),
            ],
        );
        let job = activated_job_key(&tail);
        tail.extend(journal_events(
            &mut leader,
            vec![Command::complete_job(job)],
        ));
        let first_state = leader.engine_state().clone();
        let first_key = *first_state.instances.keys().next().unwrap();
        mark_reseed_pending(&dir, 0, tail.len() as u64, &first_state, true).unwrap();
        tail.extend(journal_events(
            &mut leader,
            vec![Command::create_instance("demo")],
        ));
        let mut second_state = leader.engine_state().clone();
        second_state.instances.remove(&first_key);
        let marker = mark_reseed_pending(&dir, 0, tail.len() as u64, &second_state, true).unwrap();
        confirm_reseed_based(&marker).unwrap();

        let store = ReadStore::open(None).expect("read store");
        let surviving: Vec<&Event> = tail.iter().collect();
        restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &surviving, TailRoute::Local, None)
            .unwrap();
        catch_up_shard(&store, 0, &surviving, Some(&second_state), TailRoute::Local).unwrap();
        finish_pending_reseeds(
            &store,
            &dir,
            0,
            Some(&second_state),
            TailRoute::Local,
            false,
        )
        .unwrap();
        assert_eq!(store.process_instances().len(), 2);
        assert_eq!(
            store.process_instance(first_key).unwrap().state,
            ProcessInstanceState::Completed,
            "the first snapshot's instance survives the second adoption"
        );

        // A stale marker behind the cursor is skipped, not re-applied.
        let mut stale = first_state.clone();
        stale.instances.get_mut(&first_key).unwrap().state = ProcessInstanceState::Active;
        mark_reseed_pending(&dir, 0, 1, &stale, true).unwrap();
        let cursor = store.exported_position();
        restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &surviving, TailRoute::Local, None)
            .unwrap();
        assert_eq!(store.exported_position(), cursor);
        assert_eq!(
            store.process_instance(first_key).unwrap().state,
            ProcessInstanceState::Completed
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2589 review: adoption order is durable and clock-free. Markers sort
    /// by a generation persisted in their names, a committed reconcile
    /// clears every older marker of its partition (so a superseded marker
    /// whose removal failed can never regress a newer adoption at boot), and
    /// the marker round-trips through the buffered writer and reader.
    #[test]
    fn reseed_markers_order_durably_and_clear_superseded() {
        let dir = temp_dir("pending-reseed-order-2589");
        fs::create_dir_all(&dir).unwrap();
        let state = crate::journal::Journal::in_memory_partition(0)
            .engine_state()
            .clone();
        let a = mark_reseed_pending(&dir, 0, 5, &state, true).unwrap();
        let b = mark_reseed_pending(&dir, 0, 5, &state, true).unwrap();
        let c = mark_reseed_pending(&dir, 0, 9, &state, true).unwrap();
        assert_eq!(
            pending_reseeds(&dir, 0).unwrap(),
            vec![a.clone(), b.clone(), c.clone()]
        );
        assert_eq!(read_reseed_pending(&b).unwrap().fence, 5);
        // B's reconcile commits while A's marker removal had failed: A is
        // superseded and goes with B, C (newer) stays.
        clear_reseed_pending(&b).unwrap();
        assert_eq!(pending_reseeds(&dir, 0).unwrap(), vec![c.clone()]);
        // A marker made after the others were cleared still sorts last.
        let d = mark_reseed_pending(&dir, 0, 9, &state, true).unwrap();
        assert_eq!(pending_reseeds(&dir, 0).unwrap(), vec![c, d]);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2589 review: with two adoptions pending, the journal interval between
    /// them is projected before the second reconcile, so an instance the
    /// first snapshot held that completed before the second (absent from it)
    /// does not keep its stale live rows.
    #[test]
    fn boot_projects_the_interval_between_pending_adoptions() {
        use nanobpmn_engine_core::{Command, ProcessInstanceState};

        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-reseed-interval-2589");
        fs::create_dir_all(&dir).unwrap();
        let mut leader = crate::journal::Journal::in_memory_partition(0);
        let mut tail = journal_events(
            &mut leader,
            vec![
                Command::DeployProcess(demo()),
                Command::create_instance("demo"),
                activate_demo_work(),
            ],
        );
        let job = activated_job_key(&tail);
        let first_state = leader.engine_state().clone();
        let key = *first_state.instances.keys().next().unwrap();
        mark_reseed_pending(&dir, 0, tail.len() as u64, &first_state, true).unwrap();
        tail.extend(journal_events(
            &mut leader,
            vec![Command::complete_job(job)],
        ));
        let mut second_state = leader.engine_state().clone();
        second_state.instances.remove(&key);
        mark_reseed_pending(&dir, 0, tail.len() as u64, &second_state, true).unwrap();

        let store = ReadStore::open(None).expect("read store");
        let surviving: Vec<&Event> = tail.iter().collect();
        restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &surviving, TailRoute::Local, None)
            .unwrap();
        assert_eq!(store.exported_position(), tail.len());
        assert_eq!(
            store.process_instance(key).unwrap().state,
            ProcessInstanceState::Completed,
            "the completion between the adoptions is projected"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2589 review: a marker directory that cannot be listed is an error, not
    /// "nothing pending"; only a missing directory means no markers.
    #[test]
    fn pending_reseeds_propagates_directory_errors() {
        let base = temp_dir("pending-reseed-dir-err-2589");
        fs::create_dir_all(&base).unwrap();
        assert!(pending_reseeds(&base.join("absent"), 0).unwrap().is_empty());
        let not_dir = base.join("file");
        fs::write(&not_dir, b"x").unwrap();
        assert!(pending_reseeds(&not_dir, 0).is_err());
        let _ = fs::remove_dir_all(&base);
    }

    /// #2589 review: a marker that cannot be made durable fails rather than
    /// reporting success, and an unreadable marker fails boot rather than
    /// being skipped.
    #[test]
    fn reseed_marker_failures_fail_closed() {
        use crate::readstore::ReadStore;

        let state = crate::journal::Journal::in_memory_partition(0)
            .engine_state()
            .clone();
        let missing = temp_dir("pending-reseed-missing-2589").join("absent");
        assert!(mark_reseed_pending(&missing, 0, 0, &state, true).is_err());

        let dir = temp_dir("pending-reseed-torn-2589");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(format!("{RESEED_PENDING_PREFIX}0-1-0")), b"{torn").unwrap();
        let store = ReadStore::open(None).expect("read store");
        assert!(
            restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &[], TailRoute::Local, None)
                .is_err()
        );
        assert_eq!(
            pending_reseeds(&dir, 0).unwrap().len(),
            1,
            "the marker is kept"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2291 review: a read model AHEAD of a compacted journal (truncated
    /// tail) must be reprojected from the engine snapshot, not rebuilt from the
    /// surviving tail alone — which would drop every live instance created
    /// below the floor and let the correlation GC treat it as absent.
    #[test]
    fn read_model_ahead_of_compacted_journal_reseeds_from_engine_snapshot() {
        use nanobpmn_engine_core::Command;

        use crate::readstore::ReadStore;

        let dir = temp_dir("readmodel-ahead-compacted-2291");
        {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1, "sealed prefix compacted away");
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
        }
        let (engine, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen segmented");
        assert!(recovery.first_index > 0, "must reproduce a non-zero floor");
        let surviving: Vec<&Event> = recovery.events.iter().collect();
        let live_instances = engine.engine_state().instances.len();
        assert!(live_instances >= 2);

        let store = ReadStore::open(None).expect("fresh in-memory read store");
        // Ahead of the surviving tail: the RebuildFromSurviving plan.
        store
            .advance_exported(recovery.total_events as usize + 5)
            .expect("advance");
        assert_eq!(
            plan_catch_up(
                store.exported_position() as u64,
                recovery.first_index,
                surviving.len() as u64
            ),
            CatchUpPlan::RebuildFromSurviving
        );
        catch_up_shard(
            &store,
            recovery.first_index,
            &surviving,
            Some(engine.engine_state()),
            TailRoute::Local,
        )
        .expect("catch-up succeeds");
        assert_eq!(
            store.process_instances().len(),
            live_instances,
            "the pre-floor live instance must be reseeded from the snapshot"
        );
        assert_eq!(store.exported_position() as u64, recovery.total_events);

        let _ = fs::remove_dir_all(&dir);
    }

    /// #2291 review: a rebuild from a compacted tail with NO engine snapshot
    /// (truncated tail, or the opt-in lossy gap rebuild) leaves the projection
    /// incomplete, so it must permanently disable the correlation GC.
    #[test]
    fn lossy_rebuild_above_a_floor_disables_correlation_gc() {
        use crate::readstore::ReadStore;

        let dir = temp_dir("readmodel-lossy-gc-2291");
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).expect("open");
        store.establish_correlation_gc_floor().expect("floor");
        store.advance_exported(500).expect("advance");
        // Ahead of the (empty) surviving tail above floor 100, no snapshot.
        catch_up_shard(&store, 100, &[], None, TailRoute::Local).expect("rebuild");
        assert!(
            !store.correlation_gc_enabled().expect("read gc state"),
            "an incomplete rebuild must disable the correlation GC"
        );
        // Floor 0 replays the whole journal: complete, GC stays enabled.
        let dir0 = temp_dir("readmodel-full-gc-2291");
        std::fs::create_dir_all(&dir0).expect("create temp dir");
        let full = ReadStore::open(Some(&dir0.join("read-model.sqlite"))).expect("open");
        full.establish_correlation_gc_floor().expect("floor");
        full.advance_exported(5).expect("advance");
        catch_up_shard(&full, 0, &[], None, TailRoute::Local).expect("rebuild");
        assert!(full.correlation_gc_enabled().expect("read gc state"));

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&dir0);
    }

    /// #2589 review: a shard reset below a nonzero compaction floor, with a
    /// pending adoption whose fence reaches the floor, has its cursor planted
    /// by the marker and so never takes the `CompactedGap` archive restore.
    /// Completed history absent from the marker must still come back from the
    /// durable terminal archive.
    #[test]
    fn pending_adoption_below_floor_restores_terminal_archive() {
        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-reseed-archive-2589");
        fs::create_dir_all(&dir).unwrap();
        let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap();
        let created = Event::ProcessInstanceCreated {
            instance_key: 999,
            process_id: "demo".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let done = Event::ProcessInstanceCompleted { instance_key: 999 };
        store.export(&[&created, &done]).unwrap();
        store.reset().unwrap();
        assert!(store.process_instance(999).is_none());

        let engine_dir = temp_dir("pending-reseed-archive-2589-engine");
        let (engine, _) = crate::journal::Journal::open_segmented(&engine_dir).unwrap();
        let marker = mark_reseed_pending(&dir, 0, 100, engine.engine_state(), true).unwrap();
        confirm_reseed_based(&marker).unwrap();
        restore_pending_reseeds_before_tail(&store, &dir, 0, 100, &[], TailRoute::Local, None)
            .unwrap();
        assert_eq!(store.exported_position(), 100);
        assert_eq!(
            store.process_instance(999).map(|r| r.state),
            Some(nanobpmn_engine_core::ProcessInstanceState::Completed),
            "archived completed history survives a below-floor pending adoption"
        );
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&engine_dir);
    }

    /// #4534 review: a rebuild from the surviving tail cannot replay the
    /// compacted prefix, so instances that completed there and were still
    /// queued for the archive must be archived before the wipe and be readable
    /// afterwards. A deletion in the tail still applies to them.
    #[test]
    fn a_tail_rebuild_keeps_completed_instances_still_queued_for_the_archive() {
        use nanobpmn_engine_core::ProcessInstanceState;

        use crate::readstore::ReadStore;

        let dir = temp_dir("tail-rebuild-queued-4534");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("read-model.sqlite");
        let created = |instance_key| Event::ProcessInstanceCreated {
            instance_key,
            process_id: "demo".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let prefix: Vec<Event> = (1..=5)
            .flat_map(|key| {
                [
                    created(key),
                    Event::ProcessInstanceCompleted { instance_key: key },
                ]
            })
            .collect();
        {
            let store = ReadStore::open(Some(&path)).unwrap();
            store
                .export_at_deferring_capture(None, &prefix.iter().collect::<Vec<_>>())
                .unwrap();
            // Ahead of the surviving journal, whose tail was lost.
            store.advance_exported(100).unwrap();
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        let tail = [
            created(6),
            Event::ProcessInstanceHistoryDeleted { instance_key: 5 },
        ];
        let surviving: Vec<&Event> = tail.iter().collect();
        let floor = prefix.len() as u64;
        assert_eq!(
            plan_catch_up(store.exported_position() as u64, floor, 2),
            CatchUpPlan::RebuildFromSurviving
        );
        catch_up_shard(&store, floor, &surviving, None, TailRoute::Local).unwrap();
        assert_eq!(store.exported_position() as u64, floor + 2);
        let state = |key| store.process_instance(key).map(|r| r.state);
        for key in 1..=4 {
            assert_eq!(state(key), Some(ProcessInstanceState::Completed), "{key}");
        }
        assert_eq!(state(5), None, "deleted in the surviving tail");
        assert_eq!(state(6), Some(ProcessInstanceState::Active));
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4534 review: the truncated journal kept an instance's creation but
    /// lost its completion. The archive's completed copy must not be restored
    /// over the replay, which leaves the instance active, as in the engine.
    #[test]
    fn a_tail_rebuild_leaves_instances_the_tail_creates_to_the_replay() {
        use nanobpmn_engine_core::ProcessInstanceState;

        use crate::readstore::ReadStore;

        let dir = temp_dir("tail-rebuild-truncated-4534");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("read-model.sqlite");
        let created = |instance_key| Event::ProcessInstanceCreated {
            instance_key,
            process_id: "demo".to_string(),
            variables: std::collections::BTreeMap::from([(
                "x".to_string(),
                nanobpmn_engine_core::Value::Str("1".into()),
            )]),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let completed = |instance_key| Event::ProcessInstanceCompleted { instance_key };
        let lost = Event::VariablesUpdated {
            instance_key: 2,
            variables: std::collections::BTreeMap::from([(
                "late".to_string(),
                nanobpmn_engine_core::Value::Str("2".into()),
            )]),
        };
        // Floor 2; the journal lost everything from `lost` on.
        let log = [
            created(1),
            completed(1),
            created(2),
            created(3),
            completed(3),
            lost,
            completed(2),
        ];
        let surviving: Vec<&Event> = log[2..5].iter().collect();
        let store = ReadStore::open(Some(&path)).unwrap();
        store.export(&log.iter().collect::<Vec<_>>()).unwrap();
        assert_eq!(store.instance_variables(2).len(), 2);
        assert_eq!(
            plan_catch_up(store.exported_position() as u64, 2, 3),
            CatchUpPlan::RebuildFromSurviving
        );
        catch_up_shard(&store, 2, &surviving, None, TailRoute::Local).unwrap();
        let state = |key| store.process_instance(key).map(|r| r.state);
        assert_eq!(state(1), Some(ProcessInstanceState::Completed));
        assert_eq!(state(2), Some(ProcessInstanceState::Active));
        assert_eq!(state(3), Some(ProcessInstanceState::Completed));
        assert_eq!(
            store.instance_variables(2).len(),
            1,
            "no row of the lost events"
        );
        // The instance completes again and is archived again.
        store.export(&[&completed(2)]).unwrap();
        assert_eq!(state(2), Some(ProcessInstanceState::Completed));
        while store.drain_terminal_captures(16).unwrap() {}
        // A second rebuild, whose tail no longer creates it, restores the new
        // archived copy: nothing of the lost events may be left in there.
        rebuild_from_surviving_tail(&store, 6, &[], "second rebuild").unwrap();
        for key in 1..=3 {
            assert_eq!(state(key), Some(ProcessInstanceState::Completed));
            assert_eq!(store.instance_variables(key).len(), 1, "instance {key}");
        }
        drop(store);

        // The same with an uncompacted journal, segmented and legacy.
        for legacy in [false, true] {
            let path = dir.join(format!("read-model-{legacy}.sqlite"));
            let store = ReadStore::open(Some(&path)).unwrap();
            store.export(&log.iter().collect::<Vec<_>>()).unwrap();
            while store.drain_terminal_captures(16).unwrap() {}
            if legacy {
                let state = nanobpmn_engine_core::State::default();
                catch_up_shard_legacy(&store, &log[..5], &state, TailRoute::Local).unwrap();
            } else {
                let surviving: Vec<&Event> = log[..5].iter().collect();
                catch_up_shard(&store, 0, &surviving, None, TailRoute::Local).unwrap();
            }
            store.export(&[&completed(2)]).unwrap();
            while store.drain_terminal_captures(16).unwrap() {}
            rebuild_from_surviving_tail(&store, 6, &[], "second rebuild").unwrap();
            for key in 1..=3 {
                assert_eq!(
                    store.process_instance(key).map(|r| r.state),
                    Some(ProcessInstanceState::Completed)
                );
                assert_eq!(store.instance_variables(key).len(), 1, "instance {key}");
            }
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4534 review: the pending-adoption boot path, on a store reset below
    /// the compaction floor. The archive holds a completed copy of an instance
    /// whose completion the truncated journal lost. The events past the fence
    /// create that instance, so the replay alone rebuilds it, and its old
    /// archived rows never return on a later rebuild. Instances archived below
    /// the floor or before the fence are restored.
    #[test]
    fn a_pending_adoption_leaves_instances_created_past_its_fence_to_the_replay() {
        use nanobpmn_engine_core::ProcessInstanceState;

        use crate::readstore::ReadStore;

        let dir = temp_dir("pending-adoption-truncated-4534");
        fs::create_dir_all(&dir).unwrap();
        let variable = |name: &str| {
            std::collections::BTreeMap::from([(
                name.to_string(),
                nanobpmn_engine_core::Value::Str("1".into()),
            )])
        };
        let created = |instance_key| Event::ProcessInstanceCreated {
            instance_key,
            process_id: "demo".to_string(),
            variables: variable("x"),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let completed = |instance_key| Event::ProcessInstanceCompleted { instance_key };
        // Floor 2, adoption fence 4; the journal lost everything from
        // position 5 on.
        let (floor, fence) = (2u64, 4u64);
        let log = [
            created(1),
            completed(1),
            created(2),
            completed(2),
            created(3),
            Event::VariablesUpdated {
                instance_key: 3,
                variables: variable("late"),
            },
            completed(3),
        ];
        let surviving: Vec<&Event> = log[2..5].iter().collect();
        let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap();
        store.export(&log.iter().collect::<Vec<_>>()).unwrap();
        while store.drain_terminal_captures(16).unwrap() {}
        assert_eq!(store.instance_variables(3).len(), 2);
        store.reset().unwrap();
        let adopted = nanobpmn_engine_core::State::default();
        let marker = mark_reseed_pending(&dir, 0, fence, &adopted, true).unwrap();
        confirm_reseed_based(&marker).unwrap();

        restore_pending_reseeds_before_tail(
            &store,
            &dir,
            0,
            floor,
            &surviving,
            TailRoute::Local,
            None,
        )
        .unwrap();
        assert_eq!(store.exported_position() as u64, fence);
        catch_up_shard(&store, floor, &surviving, None, TailRoute::Local).unwrap();
        assert_eq!(store.exported_position(), 5);
        let state = |key| store.process_instance(key).map(|r| r.state);
        for key in 1..=2 {
            assert_eq!(state(key), Some(ProcessInstanceState::Completed), "{key}");
        }
        assert_eq!(state(3), Some(ProcessInstanceState::Active));
        assert_eq!(
            store.instance_variables(3).len(),
            1,
            "no row of the lost events"
        );

        // It completes again and is archived again; a rebuild whose tail no
        // longer creates it then restores only the new copy.
        store.export(&[&completed(3)]).unwrap();
        while store.drain_terminal_captures(16).unwrap() {}
        rebuild_from_surviving_tail(&store, 6, &[], "second rebuild").unwrap();
        for key in 1..=3 {
            assert_eq!(state(key), Some(ProcessInstanceState::Completed), "{key}");
            assert_eq!(store.instance_variables(key).len(), 1, "instance {key}");
        }
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    fn created_with_x(instance_key: u64) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: "demo".to_string(),
            variables: one_variable("x"),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    fn one_variable(name: &str) -> std::collections::BTreeMap<String, nanobpmn_engine_core::Value> {
        std::collections::BTreeMap::from([(
            name.to_string(),
            nanobpmn_engine_core::Value::Str("1".into()),
        )])
    }

    /// #4534 review: a reset store over an uncompacted journal (cursor and
    /// floor both 0) replays every event, so the archived history of what they
    /// create is retracted there too, with and without a pending adoption, on
    /// the segmented and the legacy path.
    #[test]
    fn a_reset_store_at_floor_zero_never_restores_the_lost_events() {
        use nanobpmn_engine_core::ProcessInstanceState;

        use crate::readstore::ReadStore;

        let completed = Event::ProcessInstanceCompleted { instance_key: 1 };
        let log = [
            created_with_x(1),
            Event::VariablesUpdated {
                instance_key: 1,
                variables: one_variable("late"),
            },
            completed.clone(),
        ];
        // The journal lost everything after the creation.
        let surviving = [&log[0]];
        let adopted = nanobpmn_engine_core::State::default();
        for case in ["adoption", "segmented", "legacy"] {
            let dir = temp_dir(&format!("floor-zero-{case}-4534"));
            fs::create_dir_all(&dir).unwrap();
            let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap();
            store.export(&log.iter().collect::<Vec<_>>()).unwrap();
            while store.drain_terminal_captures(16).unwrap() {}
            store.reset().unwrap();
            if case == "adoption" {
                let marker = mark_reseed_pending(&dir, 0, 0, &adopted, true).unwrap();
                confirm_reseed_based(&marker).unwrap();
                restore_pending_reseeds_before_tail(
                    &store,
                    &dir,
                    0,
                    0,
                    &surviving,
                    TailRoute::Local,
                    None,
                )
                .unwrap();
            }
            if case == "legacy" {
                catch_up_shard_legacy(&store, &log[..1], &adopted, TailRoute::Local).unwrap();
            } else {
                catch_up_shard(&store, 0, &surviving, None, TailRoute::Local).unwrap();
            }
            store.export(&[&completed]).unwrap();
            while store.drain_terminal_captures(16).unwrap() {}
            rebuild_from_surviving_tail(&store, 2, &[], "second rebuild").unwrap();
            assert_eq!(
                store.process_instance(1).map(|r| r.state),
                Some(ProcessInstanceState::Completed),
                "{case}"
            );
            assert_eq!(store.instance_variables(1).len(), 1, "{case}");
            drop(store);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4534 review: a pending adoption that ends above the cursor replays the
    /// events before its fence, so a reset store at floor 0 retracts those
    /// too, not only the ones past the fence.
    #[test]
    fn a_pending_adoption_at_floor_zero_retracts_what_it_replays_below_its_fence() {
        use crate::readstore::ReadStore;

        let dir = temp_dir("floor-zero-fence-4534");
        fs::create_dir_all(&dir).unwrap();
        let completed = Event::ProcessInstanceCompleted { instance_key: 1 };
        let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap();
        let late = Event::VariablesUpdated {
            instance_key: 1,
            variables: one_variable("late"),
        };
        let created = created_with_x(1);
        store.export(&[&created, &late, &completed]).unwrap();
        while store.drain_terminal_captures(16).unwrap() {}
        store.reset().unwrap();
        let adopted = nanobpmn_engine_core::State::default();
        let marker = mark_reseed_pending(&dir, 0, 2, &adopted, true).unwrap();
        confirm_reseed_based(&marker).unwrap();
        let surviving = [&created, &completed];
        restore_pending_reseeds_before_tail(&store, &dir, 0, 0, &surviving, TailRoute::Local, None)
            .unwrap();
        while store.drain_terminal_captures(16).unwrap() {}
        rebuild_from_surviving_tail(&store, 2, &[], "second rebuild").unwrap();
        assert!(store.process_instance(1).is_some());
        assert_eq!(store.instance_variables(1).len(), 1);
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4534 review: pending adoptions on both sides of the compaction floor.
    /// The events between the floor and the second fence are skipped, so an
    /// instance they create and complete must come back from the archive.
    #[test]
    fn pending_adoptions_straddling_the_floor_keep_the_skipped_history() {
        use nanobpmn_engine_core::ProcessInstanceState;

        use crate::readstore::ReadStore;

        let dir = temp_dir("straddling-adoptions-4534");
        fs::create_dir_all(&dir).unwrap();
        let completed = |instance_key| Event::ProcessInstanceCompleted { instance_key };
        let log = [
            created_with_x(1),
            completed(1),
            created_with_x(2),
            completed(2),
            created_with_x(3),
            completed(3),
            created_with_x(4),
            completed(4),
        ];
        let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap();
        store.export(&log.iter().collect::<Vec<_>>()).unwrap();
        while store.drain_terminal_captures(16).unwrap() {}
        store.reset().unwrap();
        let adopted = nanobpmn_engine_core::State::default();
        for fence in [2, 6] {
            let marker = mark_reseed_pending(&dir, 0, fence, &adopted, true).unwrap();
            confirm_reseed_based(&marker).unwrap();
        }
        let surviving: Vec<&Event> = log[4..].iter().collect();
        restore_pending_reseeds_before_tail(&store, &dir, 0, 4, &surviving, TailRoute::Local, None)
            .unwrap();
        catch_up_shard(&store, 4, &surviving, None, TailRoute::Local).unwrap();
        assert_eq!(store.exported_position(), log.len());
        for key in 1..=4 {
            assert_eq!(
                store.process_instance(key).map(|r| r.state),
                Some(ProcessInstanceState::Completed),
                "instance {key}"
            );
        }
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #3247: a below-floor reseed races a definition deletion that is
    /// committed (the engine state no longer holds the definition) but not yet
    /// projected (the shard still has it live). An instance of that definition
    /// was pruned into the terminal archive, so the reseed restores it from the
    /// archive — and it must still resolve its taken flows against the
    /// definition XML, or its endpoint flow ids are lost.
    #[test]
    fn reseed_racing_an_unprojected_deletion_keeps_archived_instance_xml() {
        use nanobpmn_engine_core::{Engine, ProcessInstanceState};

        use crate::readstore::ReadStore;

        let dir = temp_dir("reseed-unprojected-deletion-3247");
        fs::create_dir_all(&dir).unwrap();
        let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap();
        let mut def = ProcessBuilder::new("demo")
            .start_event("start")
            .end_event("end")
            .connect("start", "end")
            .build()
            .unwrap();
        def.xml = "<definitions id=\"demo-3247\"/>".to_string();
        let mut engine = Engine::new();
        let mut journal = engine.apply_command(Command::DeployProcess(def)).unwrap();
        let def_key = journal
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .expect("definition deployed");
        let started = engine
            .apply_command(Command::create_instance("demo"))
            .unwrap();
        let instance = started.iter().find_map(|e| e.instance_key()).unwrap();
        journal.extend(started);
        // A newer completed instance of a *different* definition, so a
        // keep-one prune evicts `instance` and leaves no projected instance
        // referencing `def_key`: its XML is needed only by the archive.
        let other = ProcessBuilder::new("other")
            .start_event("start")
            .end_event("end")
            .connect("start", "end")
            .build()
            .unwrap();
        journal.extend(engine.apply_command(Command::DeployProcess(other)).unwrap());
        journal.extend(
            engine
                .apply_command(Command::create_instance("other"))
                .unwrap(),
        );
        store.export(&journal.iter().collect::<Vec<_>>()).unwrap();
        assert_eq!(
            store.process_instance(instance).map(|r| r.state),
            Some(ProcessInstanceState::Completed)
        );
        let taken = store.sequence_flows_taken(instance);
        assert!(!taken.is_empty(), "the instance took a flow");
        // Prune the terminal instance: it now lives only in the archive.
        store.prune_terminal_instances(1, 16).unwrap();
        assert!(store.process_instance(instance).is_none());

        // Commit the deletion on the engine, but never project it.
        let deleted = engine
            .apply_command(Command::DeleteResource {
                resource_key: def_key,
                distributed: None,
                attempt: 0,
                delete_history: false,
                drain: true,
            })
            .unwrap();
        assert!(!deleted.is_empty(), "deletion committed");
        assert!(store.process_definition_xml(def_key).is_some());
        // The host evicts the projected completed instance from hot state, so
        // the reseed can only recover it from the terminal archive.
        assert!(
            engine.evict_instance(instance),
            "completed instance evicted"
        );
        assert!(!engine.state().instances.contains_key(&instance));

        reseed_from_engine_state(&store, 100, engine.state(), &[]).unwrap();
        assert_eq!(
            store.process_instance(instance).map(|r| r.state),
            Some(ProcessInstanceState::Completed),
            "the archived instance is restored"
        );
        assert_eq!(store.sequence_flows_taken(instance), taken);
        assert_eq!(
            store.history_definition_xml(def_key).as_deref(),
            Some("<definitions id=\"demo-3247\"/>"),
            "the restored instance's definition XML survives the reseed"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4692 review: the owner of an instance loses the end of its journal
    /// while the definitions it recorded have no exact position: a bound (an
    /// upgraded store) or none (an older archive). One whose consumption the
    /// journal still has must still fill its correlation. One it lost must not
    /// fill that of a new instance with the same keys, neither before nor after
    /// the owner projects it.
    #[test]
    fn a_rewound_owner_attributes_only_surviving_consumptions() {
        use std::sync::Arc;

        use nanobpmn_engine_core::{MessageSubscriptionKind, State, compose_key};

        use crate::readstore::{CorrelationAttribution, ReadModel, ReadStore};

        let (kept, lost) = (compose_key(1, 100), compose_key(1, 200));
        let created =
            |instance_key: u64, process_definition_key: u64| Event::ProcessInstanceCreated {
                instance_key,
                process_id: format!("p{process_definition_key}"),
                variables: Default::default(),
                created_at: 1,
                tags: Vec::new(),
                business_id: None,
                process_definition_key,
                version: 1,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            };
        let kind = MessageSubscriptionKind::IntermediateCatch;
        let consumed = |instance_key: u64, message_key: u64| Event::MessageCorrelated {
            subscription_key: 5,
            message_key,
            instance_key,
            element_instance_key: instance_key + 1,
            element_id: "e".to_string(),
            variables: Default::default(),
            boundary_element_id: None,
        };
        let correlated = |instance_key: u64, message_key: u64| {
            [
                Event::MessageSubscriptionCreated {
                    start_message_key: None,
                    subscription_key: 5,
                    instance_key,
                    element_instance_key: instance_key + 1,
                    element_id: "e".to_string(),
                    message_name: "m".to_string(),
                    correlation_key: "k".to_string(),
                    kind: kind.clone(),
                    process_id: None,
                },
                Event::RemoteMessageCorrelation {
                    subscription_key: 5,
                    message_key,
                    instance_key,
                    element_instance_key: instance_key + 1,
                    element_id: "e".to_string(),
                    kind: kind.clone(),
                    variables: Default::default(),
                    delivery_key: 0,
                    ack_partition: None,
                },
            ]
        };
        for (recorded, engine) in [(5, true), (0, true), (5, false), (0, false)] {
            let case = format!("recorded position {recorded}, engine state {engine}");
            let dir = temp_dir(&format!("4692-rewound-{recorded}-{engine}"));
            fs::create_dir_all(&dir).unwrap();
            let owner = Arc::new(ReadStore::open(Some(&dir.join("o.sqlite"))).unwrap());
            let message = Arc::new(ReadStore::open(None).unwrap());
            let write = |file: &str, sql: &str| {
                let path = dir.join(file);
                assert!(path.exists(), "{file}");
                rusqlite::Connection::open(path)
                    .unwrap()
                    .execute(sql, [])
                    .unwrap()
            };
            let define = "INSERT OR IGNORE INTO process_definitions \
                            (process_id, key, version, xml) \
                          VALUES ('p21', 21, 1, ''), ('p22', 22, 1, '')";
            write("o.sqlite", define);
            let journal = [
                created(kept, 21),
                consumed(kept, 1),
                Event::ProcessInstanceCompleted { instance_key: kept },
                created(lost, 21),
                consumed(lost, 2),
            ];
            owner.export(&journal.iter().collect::<Vec<_>>()).unwrap();
            while owner.drain_terminal_captures(16).unwrap() {}
            let sql =
                format!("UPDATE message_correlation_definitions SET event_position = {recorded}");
            assert_eq!(write("o.sqlite", &sql), 2, "{case}");
            assert_eq!(write("o.terminal-archive.sqlite", &sql), 1, "{case}");

            // The last two are lost, and the first is compacted.
            let surviving: Vec<&Event> = journal[1..3].iter().collect();
            if engine {
                reseed_from_engine_state(&owner, 3, &State::default(), &surviving).unwrap();
            } else {
                rebuild_from_surviving_tail(&owner, 1, &surviving, "rewound").unwrap();
            }
            write("o.sqlite", define);
            let model = ReadModel::from_shards(vec![(0, message.clone()), (1, owner.clone())]);
            let definition = |message_key: u64| {
                message
                    .correlated_message_subscriptions()
                    .into_iter()
                    .find(|r| r.message_key == message_key)
                    .and_then(|r| r.definition)
                    .map(|d| d.key)
            };
            let mut attribution = CorrelationAttribution::default();
            for events in [correlated(kept, 1), correlated(lost, 2)] {
                message.export(&events.iter().collect::<Vec<_>>()).unwrap();
            }
            attribution.pass(&[&model], 10, 4);
            assert_eq!(definition(1), Some(21), "{case}");
            assert_eq!(definition(2), None, "{case}");
            owner
                .export(&[&created(lost, 22), &consumed(lost, 2)])
                .unwrap();
            attribution.pass(&[&model], 10, 4);
            assert_eq!(definition(2), Some(22), "{case}");
            drop((model, message, owner));
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4692 review: the owner of an instance loses the end of its journal, once
    /// or twice. A definition the journal still has must survive every rebuild as
    /// it was at the consumption: after a migration of the instance, and when the
    /// consumption is compacted, so that no replay brings it back.
    #[test]
    fn a_surviving_definition_outlives_every_rewind() {
        use std::sync::Arc;

        use nanobpmn_engine_core::{Engine, MessageSubscriptionKind, compose_key};

        use crate::readstore::{CorrelationAttribution, ReadModel, ReadStore};
        use crate::split_history::{LogRange, SplitConfig};

        let key = compose_key(1, 100);
        let created = |instance_key: u64| Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p21".to_string(),
            variables: Default::default(),
            created_at: 1,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 21,
            version: 1,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let deployed = |id: &str, definition: u64| Event::ProcessDeployed {
            deployment_key: definition,
            process_definition_key: definition,
            version: 1,
            process: nanobpmn_engine_core::ProcessBuilder::new(id)
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let kind = MessageSubscriptionKind::IntermediateCatch;
        let consumed = Event::MessageCorrelated {
            subscription_key: 5,
            message_key: 1,
            instance_key: key,
            element_instance_key: key + 1,
            element_id: "e".to_string(),
            variables: Default::default(),
            boundary_element_id: None,
        };
        let migrated = Event::ProcessInstanceMigrated {
            instance_key: key,
            target_process_id: "p22".to_string(),
            target_process_definition_key: 22,
            element_mappings: Vec::new(),
            migrated_flow_scopes: Vec::new(),
            subscriptions: Vec::new(),
            child_instances: Vec::new(),
            join_scoped: true,
            compensation_subscriptions: Vec::new(),
            compensation_migrated: true,
        };
        let correlated = [
            Event::MessageSubscriptionCreated {
                start_message_key: None,
                subscription_key: 5,
                instance_key: key,
                element_instance_key: key + 1,
                element_id: "e".to_string(),
                message_name: "m".to_string(),
                correlation_key: "k".to_string(),
                kind: kind.clone(),
                process_id: None,
            },
            Event::RemoteMessageCorrelation {
                subscription_key: 5,
                message_key: 1,
                instance_key: key,
                element_instance_key: key + 1,
                element_id: "e".to_string(),
                kind,
                variables: Default::default(),
                delivery_key: 0,
                ack_partition: None,
            },
        ];
        // (split, with the engine state, completed, compacted events)
        for (split, engine, completed, floor) in [
            (false, false, true, 1),
            (false, false, true, 2),
            (false, false, false, 2),
            (false, true, true, 1),
            (false, true, false, 2),
            (true, true, false, 1),
            (true, true, false, 2),
        ] {
            for interrupted in [false, true].into_iter().take(1 + usize::from(split)) {
                let case = format!(
                    "split {split}, engine {engine}, completed {completed}, floor {floor}, \
                     interrupted {interrupted}"
                );
                let dir = temp_dir("4692-outlives");
                fs::create_dir_all(&dir).unwrap();
                // The definitions are deployed here late, above every floor.
                let mut journal = vec![created(key), consumed.clone()];
                journal.extend([deployed("p21", 21), deployed("p22", 22)]);
                journal.push(migrated.clone());
                if completed {
                    journal.push(Event::ProcessInstanceCompleted { instance_key: key });
                }
                let kept = journal.len();
                journal.extend((201..=203).map(|k| created(compose_key(1, k))));
                let path = dir.join("o.sqlite");
                let owner = if split {
                    let config = SplitConfig {
                        partition: 1,
                        ..Default::default()
                    };
                    let log = LogRange { floor: 0, end: 0 };
                    ReadStore::open_split(&path, config, log, 0, Box::new(|| None)).unwrap()
                } else {
                    ReadStore::open(Some(&path)).unwrap()
                };
                let owner = Arc::new(owner);
                let catch_up = |floor: usize, end: usize| {
                    let state = Engine::replay(journal[..end].iter().cloned());
                    let tail: Vec<&Event> = journal[floor..end].iter().collect();
                    let state = engine.then(|| state.state());
                    catch_up_shard(&owner, floor as u64, &tail, state, TailRoute::Local).unwrap();
                };
                catch_up(0, kept + 3);
                while owner.drain_terminal_captures(16).unwrap() {}
                catch_up(floor, kept + 1);
                if interrupted {
                    // A rebuild stopped right after the wipe, then a second loss.
                    let tail: Vec<&Event> = journal[floor..=kept].iter().collect();
                    owner.rewind_to_journal(floor as u64, &tail).unwrap();
                }
                catch_up(floor, kept);

                let message = Arc::new(ReadStore::open(None).unwrap());
                message
                    .export(&correlated.iter().collect::<Vec<_>>())
                    .unwrap();
                let model = ReadModel::from_shards(vec![(0, message.clone()), (1, owner.clone())]);
                CorrelationAttribution::default().pass(&[&model], 10, 4);
                let rows = message.correlated_message_subscriptions();
                let got = rows[0].definition.as_ref().map(|d| d.key);
                assert_eq!(got, Some(21), "{case}");
                drop((model, message, owner));
                let _ = fs::remove_dir_all(&dir);
            }
        }

        // The second loss takes the consumption, after a rebuild that kept its
        // definition stopped. The next one with its keys has its own.
        for (split, legacy) in [(false, false), (false, true), (true, false)] {
            let dir = temp_dir("4692-lost-again");
            fs::create_dir_all(&dir).unwrap();
            let path = dir.join("o.sqlite");
            let store = if split {
                let log = LogRange { floor: 0, end: 0 };
                let config = SplitConfig {
                    partition: 1,
                    ..Default::default()
                };
                ReadStore::open_split(&path, config, log, 0, Box::new(|| None)).unwrap()
            } else {
                ReadStore::open(Some(&path)).unwrap()
            };
            let catch_up = |journal: &[Event]| {
                let state = Engine::replay(journal.iter().cloned());
                if legacy {
                    catch_up_shard_legacy(&store, journal, state.state(), TailRoute::Local)
                        .unwrap();
                } else {
                    let tail: Vec<&Event> = journal.iter().collect();
                    catch_up_shard(&store, 0, &tail, Some(state.state()), TailRoute::Local)
                        .unwrap();
                }
            };
            let start = [deployed("p21", 21), deployed("p22", 22), created(key)];
            let first = [&start[..], &[consumed.clone(), created(key + 50)]].concat();
            catch_up(&first);
            store
                .rewind_to_journal(0, &first[..4].iter().collect::<Vec<_>>())
                .unwrap();
            catch_up(&start);
            catch_up(&[&start[..], &[migrated.clone(), consumed.clone()]].concat());
            drop(store);
            let definition: i64 = rusqlite::Connection::open(&path)
                .unwrap()
                .query_row(
                    "SELECT CAST(process_definition_key AS INTEGER) \
                     FROM message_correlation_definitions",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(definition, 22, "split {split}, legacy {legacy}");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// An instance that consumes a message through subscription 5, and what it
    /// runs: definition 21, then 22 and 23 when it is migrated (#4692 review).
    struct Consumer {
        key: u64,
    }

    impl Consumer {
        fn deployed(definition: u64) -> Event {
            Event::ProcessDeployed {
                deployment_key: definition,
                process_definition_key: definition,
                version: 1,
                process: ProcessBuilder::new(format!("p{definition}"))
                    .start_event("s")
                    .end_event("e")
                    .connect("s", "e")
                    .build()
                    .unwrap(),
            }
        }

        fn created(&self) -> Event {
            Event::ProcessInstanceCreated {
                instance_key: self.key,
                process_id: "p21".to_string(),
                variables: Default::default(),
                created_at: 1,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: 21,
                version: 1,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            }
        }

        fn consumed(&self, message_key: u64) -> Event {
            Event::MessageCorrelated {
                subscription_key: 5,
                message_key,
                instance_key: self.key,
                element_instance_key: self.key + 1,
                element_id: "e".to_string(),
                variables: Default::default(),
                boundary_element_id: None,
            }
        }

        fn migrated(&self, definition: u64) -> Event {
            Event::ProcessInstanceMigrated {
                instance_key: self.key,
                target_process_id: format!("p{definition}"),
                target_process_definition_key: definition,
                element_mappings: Vec::new(),
                migrated_flow_scopes: Vec::new(),
                subscriptions: Vec::new(),
                child_instances: Vec::new(),
                join_scoped: true,
                compensation_subscriptions: Vec::new(),
                compensation_migrated: true,
            }
        }

        /// The `(message, definition)` pairs the closed store at `path` has.
        fn recorded(path: &Path) -> Vec<(i64, i64)> {
            let conn = rusqlite::Connection::open(path).unwrap();
            let mut rows = conn
                .prepare(
                    "SELECT message_key, CAST(process_definition_key AS INTEGER) \
                     FROM message_correlation_definitions ORDER BY message_key",
                )
                .unwrap();
            rows.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        }
    }

    /// Boots an owner whose store, in the empty `dir`, is lost once `journal` is
    /// compacted to `floor`. Its completed history lives in history files if
    /// `split`. Returns the definitions it has then.
    fn definitions_after_store_loss(
        dir: &Path,
        split: bool,
        journal: &[Event],
        floor: usize,
    ) -> Vec<(i64, i64)> {
        use nanobpmn_engine_core::Engine;

        use crate::readstore::ReadStore;
        use crate::split_history::{LogRange, SplitConfig};

        let path = dir.join("o.sqlite");
        let boot = |floor: usize, end: usize| {
            let store = if split {
                let config = SplitConfig {
                    partition: 1,
                    ..Default::default()
                };
                let log = LogRange {
                    floor: floor as u64,
                    end: end as u64,
                };
                ReadStore::open_split(&path, config, log, 0, Box::new(|| None)).unwrap()
            } else {
                ReadStore::open(Some(&path)).unwrap()
            };
            let state = Engine::replay(journal[..end].iter().cloned());
            let tail: Vec<&Event> = journal[floor..end].iter().collect();
            let state = Some(state.state());
            catch_up_shard(&store, floor as u64, &tail, state, TailRoute::Local).unwrap();
            assert_eq!(store.exported_position(), end);
            store
        };
        let store = boot(0, floor);
        if split {
            store.refresh_split_log_bound().unwrap();
        }
        drop(store);
        for suffix in ["", "-wal", "-shm"] {
            let _ = fs::remove_file(dir.join(format!("o.sqlite{suffix}")));
        }
        drop(boot(floor, journal.len()));
        Consumer::recorded(&path)
    }

    /// #4692 review: a journal loses its end, and the store its cursor, before
    /// the two meet. What is left that shows the loss (the cursor a schema
    /// rebuild replaced, or a definition beyond the end, live or archived) must
    /// remove the definitions of unknown position: another consumption may get
    /// their keys.
    #[test]
    fn a_loss_is_seen_after_the_cursor_is_gone() {
        use nanobpmn_engine_core::{Engine, compose_key};

        use crate::readstore::ReadStore;

        let (kept, lost) = (
            Consumer {
                key: compose_key(1, 100),
            },
            Consumer {
                key: compose_key(1, 200),
            },
        );
        let journal = [
            Consumer::deployed(21),
            kept.created(),
            kept.consumed(1),
            lost.created(),
            lost.consumed(2),
            lost.consumed(3),
            Event::ProcessInstanceCompleted {
                instance_key: lost.key,
            },
        ];
        // The instance itself is lost too, so nothing else tells of it.
        let end = 3;
        for trace in ["schema rebuild", "live definition", "archived definition"] {
            for floor in [0, 2] {
                let case = format!("{trace}, floor {floor}");
                let dir = temp_dir("4692-lost-cursor");
                fs::create_dir_all(&dir).unwrap();
                let path = dir.join("o.sqlite");
                let archive = dir.join("o.terminal-archive.sqlite");
                let store = ReadStore::open(Some(&path)).unwrap();
                store.export(&journal.iter().collect::<Vec<_>>()).unwrap();
                while store.drain_terminal_captures(16).unwrap() {}
                drop(store);
                let write = |path: &Path, sql: &str| {
                    let conn = rusqlite::Connection::open(path).unwrap();
                    conn.execute_batch(sql).unwrap();
                };
                let unknown = |but: u64| {
                    format!(
                        "UPDATE message_correlation_definitions SET event_position = 0 \
                         WHERE message_key <> {but};"
                    )
                };
                let no_cursor = "UPDATE meta SET v = 0 WHERE k = 'exported_position'; \
                                 DELETE FROM meta WHERE k = 'correlation_replay_end';";
                let (live, archived) = match trace {
                    "schema rebuild" => (0, 0),
                    "live definition" => (3, 0),
                    _ => (0, 3),
                };
                write(&path, &unknown(live));
                write(&archive, &unknown(archived));
                if trace == "schema rebuild" {
                    write(
                        &path,
                        "DROP TABLE jobs; \
                         CREATE TABLE jobs (key INTEGER PRIMARY KEY, job_type TEXT NOT NULL); \
                         INSERT INTO jobs (key, job_type) VALUES (1, 'stale'); \
                         UPDATE meta SET v = 1 WHERE k = 'schema_version';",
                    );
                } else {
                    write(&path, no_cursor);
                }

                let store = ReadStore::open(Some(&path)).unwrap();
                assert_eq!(store.exported_position(), 0, "{case}");
                let state = Engine::replay(journal[..end].iter().cloned());
                let tail: Vec<&Event> = journal[floor..end].iter().collect();
                let state = Some(state.state());
                catch_up_shard(&store, floor as u64, &tail, state, TailRoute::Local).unwrap();
                drop(store);
                assert_eq!(Consumer::recorded(&path), [(1, 21)], "{case}");
                assert_eq!(Consumer::recorded(&archive), [], "{case}");
                let _ = fs::remove_dir_all(&dir);
            }
        }
    }

    /// #4692 review: an owner loses its whole store after its journal was
    /// compacted. What the journal and the engine state still say about a
    /// consumption must be recorded again, whatever the instance runs now, or
    /// its correlation stays unattributed for good. What they do not say must
    /// not be guessed.
    #[test]
    fn a_lost_store_gets_back_the_definitions_the_journal_shows() {
        use nanobpmn_engine_core::compose_key;

        let c = Consumer {
            key: compose_key(1, 100),
        };
        let history = [
            Consumer::deployed(21),
            Consumer::deployed(22),
            Consumer::deployed(23),
            c.created(),
            c.consumed(1),
            c.migrated(22),
            c.consumed(2),
            c.migrated(23),
            c.consumed(3),
        ];
        let completed = Event::ProcessInstanceCompleted {
            instance_key: c.key,
        };
        let deleted = Event::ProcessInstanceHistoryDeleted {
            instance_key: c.key,
        };
        let all = vec![(1, 21), (2, 22), (3, 23)];
        for split in [false, true] {
            for (floor, then, expected) in [
                (3, None, all.clone()),
                (3, Some(&completed), all.clone()),
                // Two migrations follow the first, and the log of the instance
                // may have dropped one of them.
                (4, None, vec![(2, 22), (3, 23)]),
                (6, None, vec![(2, 22), (3, 23)]),
                (8, None, vec![(3, 23)]),
            ] {
                let case = format!("split {split}, floor {floor}, then {then:?}");
                if split && floor == 4 {
                    // A split owner refuses to start over what it cannot prove.
                    continue;
                }
                let dir = temp_dir("4692-lost-store");
                fs::create_dir_all(&dir).unwrap();
                let journal: Vec<Event> = history.iter().chain(then).cloned().collect();
                let recorded = definitions_after_store_loss(&dir, split, &journal, floor);
                assert_eq!(recorded, expected, "{case}");
                let _ = fs::remove_dir_all(&dir);
            }
            // Deleted history stays deleted.
            let dir = temp_dir("4692-lost-store-deleted");
            fs::create_dir_all(&dir).unwrap();
            let journal: Vec<Event> = history
                .iter()
                .chain([&completed, &deleted])
                .cloned()
                .collect();
            let recorded = definitions_after_store_loss(&dir, split, &journal, 3);
            assert_eq!(recorded, [], "split {split}");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4692 review: a journal adopted another voter's state, which holds a
    /// migration no event here shows, and the store is lost. A consumption before
    /// the adoption may have been under another definition, so it gets none; nor
    /// does a later one whose instance only the events before it show.
    #[test]
    fn a_lost_store_concludes_no_definition_across_an_adoption() {
        use nanobpmn_engine_core::{Engine, compose_key};

        use crate::readstore::ReadStore;
        use crate::split_history::{LogRange, SplitConfig};

        let c = Consumer {
            key: compose_key(1, 100),
        };
        let history = [
            Consumer::deployed(21),
            Consumer::deployed(22),
            c.created(),
            c.consumed(1),
        ];
        let adopted = Engine::replay(history.iter().cloned().chain([c.migrated(22)]));
        let after = c.consumed(2);
        let fence = history.len() as u64;
        for split in [false, true] {
            for (floor, pending, engine) in [
                // The creation is in the journal, or compacted.
                (0, true, true),
                (0, false, true),
                (0, false, false),
                (2, true, true),
                (2, false, true),
                (2, false, false),
                (3, true, true),
                (3, false, true),
                (4, false, true),
            ] {
                let case = format!("split {split}, floor {floor}, {pending}, {engine}");
                if split && floor > 0 && !engine {
                    // Refused without an engine state.
                    continue;
                }
                let dir = temp_dir("4692-adopted");
                fs::create_dir_all(&dir).unwrap();
                write_rebase_floor(&dir, None, fence).unwrap();
                if pending {
                    let marker =
                        mark_reseed_pending(&dir, 1, fence, adopted.state(), true).unwrap();
                    confirm_reseed_based(&marker).unwrap();
                }
                let path = dir.join("o.sqlite");
                let tail: Vec<&Event> = history[floor..].iter().chain([&after]).collect();
                let floor = floor as u64;
                let end = fence + 1;
                let store = if split {
                    let config = SplitConfig {
                        partition: 1,
                        accept_loss: true,
                        ..Default::default()
                    };
                    let log = LogRange { floor, end };
                    ReadStore::open_split(&path, config, log, 0, Box::new(|| None)).unwrap()
                } else {
                    ReadStore::open(Some(&path)).unwrap()
                };
                let state = engine.then_some(adopted.state());
                restore_pending_reseeds_before_tail(
                    &store,
                    &dir,
                    1,
                    floor,
                    &tail,
                    TailRoute::Local,
                    state,
                )
                .unwrap();
                if engine || floor == 0 {
                    catch_up_shard(&store, floor, &tail, state, TailRoute::Local).unwrap();
                } else {
                    rebuild_from_surviving_tail(&store, floor, &tail, "lossy").unwrap();
                }
                drop(store);
                let recorded = Consumer::recorded(&path);
                let expected: &[(i64, i64)] = if engine { &[(2, 22)] } else { &[] };
                assert_eq!(recorded, expected, "{case}");
                let _ = fs::remove_dir_all(&dir);
            }
        }
    }

    /// #4692 review: as above, for what a restricted caller then sees. The
    /// instance came back under `p22`, which says nothing about the consumption
    /// before the adoption, so a reader of `p22` sees only the later one.
    #[test]
    fn a_consumption_before_an_adoption_is_not_shown_under_the_adopted_process() {
        use nanobpmn_engine_core::{Engine, MessageSubscriptionKind, compose_key};
        use nanobpmn_read_model::query::resources::message_subscriptions::correlations_visible;

        use crate::readstore::ReadStore;

        let c = Consumer {
            key: compose_key(1, 100),
        };
        let waiting = Event::MessageSubscriptionCreated {
            start_message_key: None,
            subscription_key: 5,
            instance_key: c.key,
            element_instance_key: c.key + 1,
            element_id: "e".to_string(),
            message_name: "m".to_string(),
            correlation_key: "k".to_string(),
            kind: MessageSubscriptionKind::IntermediateCatch,
            process_id: None,
        };
        let history = [
            Consumer::deployed(21),
            Consumer::deployed(22),
            c.created(),
            waiting.clone(),
            c.consumed(1),
        ];
        let adopted = Engine::replay(history.iter().cloned().chain([c.migrated(22)]));
        let later = [waiting, c.consumed(2)];
        let fence = history.len() as u64;
        let dir = temp_dir("4692-adopted-visible");
        fs::create_dir_all(&dir).unwrap();
        write_rebase_floor(&dir, None, fence).unwrap();
        let marker = mark_reseed_pending(&dir, 1, fence, adopted.state(), true).unwrap();
        confirm_reseed_based(&marker).unwrap();
        let store = ReadStore::open(Some(&dir.join("o.sqlite"))).unwrap();
        let tail: Vec<&Event> = history.iter().chain(&later).collect();
        let state = Some(adopted.state());
        restore_pending_reseeds_before_tail(&store, &dir, 1, 0, &tail, TailRoute::Local, state)
            .unwrap();
        catch_up_shard(&store, 0, &tail, state, TailRoute::Local).unwrap();
        let messages = |visible: Option<&[String]>| {
            store
                .with_read_conn(|conn| correlations_visible(conn, vec![], 10, false, visible))
                .unwrap()
                .iter()
                .map(|r| r.message_key)
                .collect::<Vec<_>>()
        };
        assert_eq!(messages(None), [1, 2]);
        assert_eq!(messages(Some(&["p22".to_string()])), [2]);
        assert_eq!(messages(Some(&["p21".to_string()])), [0u64; 0]);
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4692 review: a rebuild keeps the time of a correlation the journal still
    /// has, which a single node cannot date again. A correlation that gets the
    /// keys of a lost one next, for an instance with the same key, has its own
    /// time: a search by time would miss it under the old one.
    #[test]
    fn a_rebuild_keeps_the_time_of_surviving_correlations_only() {
        use nanobpmn_engine_core::{MessageSubscriptionKind, State};

        use crate::readstore::ReadStore;

        let correlated = |message_key: u64| {
            [
                Event::MessageSubscriptionCreated {
                    start_message_key: None,
                    subscription_key: 5,
                    instance_key: 100,
                    element_instance_key: 101,
                    element_id: "e".to_string(),
                    message_name: "m".to_string(),
                    correlation_key: "k".to_string(),
                    kind: MessageSubscriptionKind::IntermediateCatch,
                    process_id: None,
                },
                Event::RemoteMessageCorrelation {
                    subscription_key: 5,
                    message_key,
                    instance_key: 100,
                    element_instance_key: 101,
                    element_id: "e".to_string(),
                    kind: MessageSubscriptionKind::IntermediateCatch,
                    variables: Default::default(),
                    delivery_key: 0,
                    ack_partition: None,
                },
            ]
        };
        // The first is compacted and the last is lost.
        let journal: Vec<Event> = [3, 1, 2].into_iter().flat_map(correlated).collect();
        let surviving: Vec<&Event> = journal[2..4].iter().collect();
        for engine in [false, true] {
            let dir = temp_dir(&format!("4692-times-{engine}"));
            fs::create_dir_all(&dir).unwrap();
            let store = ReadStore::open(Some(&dir.join("m.sqlite"))).unwrap();
            store.export(&journal.iter().collect::<Vec<_>>()).unwrap();
            for file in ["m.sqlite", "m.terminal-archive.sqlite"] {
                let conn = rusqlite::Connection::open(dir.join(file)).unwrap();
                let dated = conn
                    .execute(
                        "UPDATE correlated_message_subscriptions SET correlation_time_ms = 1000",
                        [],
                    )
                    .unwrap();
                assert_eq!(dated, 3, "{engine} {file}");
            }
            if engine {
                reseed_from_engine_state(&store, 4, &State::default(), &surviving).unwrap();
            } else {
                rebuild_from_surviving_tail(&store, 2, &surviving, "times").unwrap();
            }
            store
                .export(&journal[4..].iter().collect::<Vec<_>>())
                .unwrap();
            let time = |message_key: u64| {
                store
                    .correlated_message_subscriptions()
                    .into_iter()
                    .find(|r| r.message_key == message_key)
                    .map(|r| r.correlation_time_ms)
            };
            assert_eq!(time(1), Some(1000), "{engine}: the surviving one");
            assert!(time(2) > Some(1000), "{engine}: the new one");
            drop(store);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4603: a rebuild without the compacted events restores only what the
    /// engine and the archive still hold; the store remembers that, until a
    /// replay of the whole journal.
    #[test]
    fn a_rebuild_below_the_compaction_floor_marks_the_history_incomplete() {
        use crate::readstore::ReadStore;

        let state = nanobpmn_engine_core::State::default();
        let created = created_with_x(1);
        let dir = temp_dir("history-incomplete-4603");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("read-model.sqlite");
        let store = ReadStore::open(Some(&path)).unwrap();
        assert!(!store.history_incomplete().unwrap());
        catch_up_shard(&store, 2, &[&created], Some(&state), TailRoute::Local).unwrap();
        assert!(store.history_incomplete().unwrap(), "reprojected");
        drop(store);

        let store = ReadStore::open(Some(&path)).unwrap();
        assert!(store.history_incomplete().unwrap(), "kept on reopen");
        store.reset().unwrap();
        catch_up_shard(&store, 0, &[&created], None, TailRoute::Local).unwrap();
        assert!(!store.history_incomplete().unwrap(), "the whole journal");

        rebuild_from_surviving_tail(&store, 2, &[&created], "tail only").unwrap();
        assert!(store.history_incomplete().unwrap(), "rebuilt from the tail");
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4603: an adopted snapshot skips entries, so whatever finished in them
    /// is on other voters only. The live exporter and a boot that finds the
    /// adoption unfinished both record that, a reset does not undo it, and a
    /// store an earlier release reconciled is recognized too.
    #[test]
    fn an_adopted_snapshot_marks_the_history_incomplete() {
        use crate::readstore::{ProjectionSink, ReadStore};

        let state = nanobpmn_engine_core::State::default();
        let dir = temp_dir("adopted-incomplete-4603");
        fs::create_dir_all(&dir).unwrap();
        for case in ["live", "boot", "earlier release"] {
            let path = dir.join(format!("{case}.sqlite"));
            let store = ReadStore::open(Some(&path)).unwrap();
            assert!(!store.history_incomplete().unwrap(), "{case}");
            match case {
                "live" => {
                    ProjectionSink::reseed_from_adopted_state(&store, &state, true).unwrap();
                }
                "boot" => {
                    mark_reseed_pending(&dir, 0, 0, &state, true).unwrap();
                    restore_pending_reseeds_before_tail(
                        &store,
                        &dir,
                        0,
                        0,
                        &[],
                        TailRoute::Local,
                        None,
                    )
                    .unwrap();
                }
                _ => {
                    store.disable_correlation_gc().unwrap();
                    store.reconcile_from_engine_state(&state).unwrap();
                }
            }
            assert!(store.history_incomplete().unwrap(), "{case}");
            drop(store);
            let store = ReadStore::open(Some(&path)).unwrap();
            assert!(store.history_incomplete().unwrap(), "{case}: reopened");
            store.reset().unwrap();
            assert!(store.history_incomplete().unwrap(), "{case}: reset");
            // An operator accepts the loss.
            store.set_history_incomplete(false).unwrap();
            assert!(!store.history_incomplete().unwrap(), "{case}: accepted");
        }
        // In memory there is no archive to remember it.
        let store = ReadStore::open(None).unwrap();
        reseed_from_adopted_state(&store, &state, true).unwrap();
        assert!(store.history_incomplete().unwrap());
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4603: a marker of an adoption that skipped nothing still leaves the
    /// store incomplete when boot cannot project what is below its fence, or
    /// cannot date it; and one that does not say counts as skipping.
    #[test]
    fn a_boot_marks_the_history_incomplete_unless_the_adoption_lost_nothing() {
        use crate::readstore::ReadStore;

        let state = nanobpmn_engine_core::State::default();
        let entry = |at_ms| Event::RaftEntryApplied {
            index: 1,
            raft_state: String::new(),
            start_dispatch_rr: 0,
            at_ms,
        };
        let created = created_with_x(1);
        let (dated, undated) = (entry(5), entry(0));
        let tail = vec![&created, &dated];
        for (case, floor, tail, recorded, lost) in [
            ("projected", 0, tail.clone(), true, false),
            ("undated", 0, vec![&created, &undated], true, true),
            ("compacted", 2, vec![], true, true),
            ("cut short", 0, vec![&created], true, true),
            ("not recorded", 0, tail, false, true),
        ] {
            let dir = temp_dir("adoption-lost-nothing-4603");
            fs::create_dir_all(&dir).unwrap();
            let marker = mark_reseed_pending(&dir, 0, 2, &state, false).unwrap();
            if !recorded {
                let json = fs::read_to_string(&marker).unwrap();
                let old = json.replace("\"skipped\":false,", "");
                assert_ne!(old, json);
                fs::write(&marker, old).unwrap();
            }
            let store = ReadStore::open(None).unwrap();
            restore_pending_reseeds_before_tail(
                &store,
                &dir,
                0,
                floor,
                &tail,
                TailRoute::Local,
                None,
            )
            .unwrap();
            assert_eq!(store.history_incomplete().unwrap(), lost, "{case}");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4603: a journal an earlier release wrote does not say when its Raft
    /// entries happened. A replay from its start dates them with the current
    /// clock, so the store no longer agrees with another voter's.
    #[test]
    fn a_replay_that_cannot_date_its_entries_needs_another_voters_store() {
        use crate::readstore::ReadStore;

        let entry = |at_ms| Event::RaftEntryApplied {
            index: 1,
            raft_state: String::new(),
            start_dispatch_rr: 0,
            at_ms,
        };
        let created = created_with_x(1);
        let paused = Event::ExportingPhaseSet {
            phase: nanobpmn_engine_core::ExportingPhase::Paused,
            revision: 7,
        };
        let (dated, undated) = (entry(5), entry(0));
        for (journal, lost) in [
            (vec![&created, &dated], false),
            (vec![&created, &undated], true),
            // Left to the exporter's pause gate instead of projected here.
            (vec![&created, &undated, &paused, &dated], true),
            // Nothing in the entry takes a date.
            (vec![&undated, &created, &dated], false),
        ] {
            let store = ReadStore::open(None).unwrap();
            catch_up_shard(&store, 0, &journal, None, TailRoute::Local).unwrap();
            assert_eq!(store.history_incomplete().unwrap(), lost, "{journal:?}");

            let store = ReadStore::open(None).unwrap();
            rebuild_from_surviving_tail(&store, 0, &journal, "whole journal").unwrap();
            assert_eq!(store.history_incomplete().unwrap(), lost, "{journal:?}");
        }

        // An upgraded store that lost nothing continues where it was.
        let store = ReadStore::open(None).unwrap();
        store.export(&[&created, &undated]).unwrap();
        let journal = [&created, &undated, &created, &undated];
        catch_up_shard(&store, 0, &journal, None, TailRoute::Local).unwrap();
        assert!(!store.history_incomplete().unwrap());
    }

    #[test]
    fn reprojection_restores_terminal_history_from_durable_archive() {
        // Issue #831 end-to-end at the reprojection entrypoint: a terminal instance
        // is archived durably when it completes, and a below-floor reprojection
        // (whose engine snapshot holds only live state) restores that completed
        // history from the archive rather than losing it (the production defect).
        use crate::readstore::ReadStore;

        let dir = temp_dir("readmodel-archive-reproject-831");
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let store_path = dir.join("read-model.sqlite");
        let store = ReadStore::open(Some(&store_path)).expect("file-backed read store");

        // Complete an instance so `export` writes it to the durable archive.
        let created = Event::ProcessInstanceCreated {
            instance_key: 999,
            process_id: "demo".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let done = Event::ProcessInstanceCompleted { instance_key: 999 };
        store
            .export(&[&created, &done])
            .expect("export terminal instance");
        assert_eq!(
            store.process_instance(999).map(|r| r.state),
            Some(nanobpmn_engine_core::ProcessInstanceState::Completed)
        );

        // Wipe the read model (stand-in for the fingerprint/upgrade wipe) so it
        // sits below the compaction floor, exactly the CompactedGap condition.
        store.reset().expect("wipe read model");
        assert!(store.process_instance(999).is_none());
        assert_eq!(store.exported_position(), 0);

        // The engine snapshot for the reprojection holds NO live instances (the
        // terminal one was long evicted), so only the archive can restore it.
        let empty_dir = temp_dir("readmodel-archive-reproject-831-engine");
        let (engine, _recovery) =
            crate::journal::Journal::open_segmented(&empty_dir).expect("open empty engine");
        assert!(engine.engine_state().instances.is_empty());

        // Drive the public reprojection entrypoint with a non-zero floor.
        catch_up_shard(
            &store,
            100,
            &[],
            Some(engine.engine_state()),
            TailRoute::Local,
        )
        .expect("reprojection catch-up succeeds");

        assert_eq!(
            store.process_instance(999).map(|r| r.state),
            Some(nanobpmn_engine_core::ProcessInstanceState::Completed),
            "terminal/completed history must be restored from the durable archive \
             during a below-floor reprojection (issue #831)"
        );

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&empty_dir);
    }

    /// The correlations of `store`, and what their instances ran (#4520 review).
    fn correlation_history(
        store: &crate::readstore::ReadStore,
    ) -> (Vec<String>, impl PartialEq + std::fmt::Debug + use<>) {
        let rows = store.correlated_message_subscriptions().into_iter();
        // The commands carry no instant to date the rows with.
        let rows = rows.map(|mut row| {
            row.correlation_time_ms = 0;
            format!(
                "{} {} {} {} {} {} {} {} {:?} {:?}",
                row.message_key,
                row.subscription_key,
                row.instance_key,
                row.element_instance_key,
                row.element_id,
                row.message_name,
                row.correlation_key,
                row.partition_id,
                row.business_id,
                row.subscription_business_id,
            )
        });
        (rows.collect(), store.message_correlation_definitions())
    }

    /// Deletes the read model at `path`, but not its archive.
    fn lose_read_model(path: &Path) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// #4520 review: when only the read model is lost, the message correlations of
    /// the surviving tail come back, wherever the compaction floor is relative to
    /// the instance and its wait. The archive does not have them.
    #[test]
    fn a_lost_read_model_gets_the_correlations_of_the_surviving_tail_back() {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        use crate::readstore::ReadStore;

        let mut engine = Engine::new();
        let process = ProcessBuilder::new("p")
            .start_event("s")
            .message_intermediate_catch_event("catch", "paid", "=order")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "catch")
            .connect("catch", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let variables = [(
            "order".to_string(),
            nanobpmn_engine_core::Value::Str("o-1".into()),
        )];
        let mut events = Vec::new();
        for command in [
            Command::DeployProcess(process),
            Command::create_instance_full(
                "p",
                variables.into_iter().collect(),
                Vec::new(),
                Some("b-1".into()),
            ),
            Command::correlate_message("paid", "o-1"),
        ] {
            events.extend(engine.apply_command(command).unwrap());
        }
        let correlated = events
            .iter()
            .position(|event| matches!(event, Event::MessageCorrelated { .. }))
            .expect("the message correlates");
        let all: Vec<&Event> = events.iter().collect();
        let exported = ReadStore::open(None).unwrap();
        exported.export(&all).unwrap();
        let expected = correlation_history(&exported);
        assert_eq!(expected.0.len(), 1);

        for floor in 1..=correlated {
            let lost = ReadStore::open(None).unwrap();
            let state = Some(engine.state());
            catch_up_shard(&lost, floor as u64, &all[floor..], state, TailRoute::Local).unwrap();
            assert_eq!(correlation_history(&lost), expected, "floor {floor}");
        }

        // The archive has a correlation the journal lost, whose keys this one got.
        for stale in [
            "instance_key = 99, business_id = 'x'",
            // Its instance and its wait got the lost ones' keys too.
            "element_id = 'x'",
            "element_instance_key = 99",
            "message_name = 'x'",
            "correlation_key = 'x'",
        ] {
            let dir = temp_dir("4520-reused-correlation");
            fs::create_dir_all(&dir).unwrap();
            let path = dir.join("o.sqlite");
            let store = ReadStore::open(Some(&path)).unwrap();
            store.export(&all).unwrap();
            drop(store);
            let archive =
                rusqlite::Connection::open(dir.join("o.terminal-archive.sqlite")).unwrap();
            let update = format!("UPDATE correlated_message_subscriptions SET {stale}");
            assert_eq!(archive.execute(&update, []).unwrap(), 1);
            drop(archive);
            lose_read_model(&path);
            let lost = ReadStore::open(Some(&path)).unwrap();
            let state = Some(engine.state());
            catch_up_shard(&lost, 1, &all[1..], state, TailRoute::Local).unwrap();
            assert_eq!(correlation_history(&lost), expected, "reused keys: {stale}");
            drop(lost);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4520 review: a correlation from before its instance got a business id has
    /// none, also when it is restored from the surviving tail.
    #[test]
    fn a_restored_correlation_does_not_get_a_later_business_id() {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        use crate::readstore::ReadStore;

        let mut engine = Engine::new();
        let process = ProcessBuilder::new("p")
            .start_event("s")
            .message_intermediate_catch_event("catch", "paid", "=order")
            .service_task("t", "work")
            .service_task("u", "more")
            .end_event("e")
            .connect("s", "catch")
            .connect("catch", "t")
            .connect("t", "u")
            .connect("u", "e")
            .build()
            .unwrap();
        let variables = [(
            "order".to_string(),
            nanobpmn_engine_core::Value::Str("o-1".into()),
        )];
        let mut events = Vec::new();
        for command in [
            Command::DeployProcess(process),
            Command::create_instance_with("p", variables.into_iter().collect()),
            Command::correlate_message("paid", "o-1"),
        ] {
            events.extend(engine.apply_command(command).unwrap());
        }
        let job = engine.activate_jobs("work", "w", 1, 60_000, 0)[0].key;
        let assign = Command::complete_job(job).with_business_id(Some("b-1".into()));
        events.extend(engine.apply_command(assign).unwrap());
        let at = |wanted: fn(&Event) -> bool| events.iter().position(wanted).unwrap();
        let correlated = at(|event| matches!(event, Event::MessageCorrelated { .. }));
        let assigned = at(|event| matches!(event, Event::ProcessInstanceBusinessIdAssigned { .. }));
        assert!(correlated < assigned);

        let all: Vec<&Event> = events.iter().collect();
        let exported = ReadStore::open(None).unwrap();
        exported.export(&all).unwrap();
        let expected = correlation_history(&exported);
        assert_eq!(expected.0.len(), 1);
        for floor in 1..=correlated {
            let lost = ReadStore::open(None).unwrap();
            let state = Some(engine.state());
            catch_up_shard(&lost, floor as u64, &all[floor..], state, TailRoute::Local).unwrap();
            assert_eq!(correlation_history(&lost), expected, "floor {floor}");
        }
    }

    /// #4520 review: the correlation that started an instance outlives the loss of
    /// the read model while the instance still runs, when its journal records are
    /// gone. That holds for one that was exported, and for one that an earlier
    /// recovery restored from the surviving tail.
    #[test]
    fn the_correlation_that_started_a_running_instance_is_archived() {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        use crate::readstore::ReadStore;

        let mut engine = Engine::new();
        let process = ProcessBuilder::new("p")
            .message_start_event("s", "begin")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let mut events = Vec::new();
        for command in [
            Command::DeployProcess(process),
            Command::correlate_message("begin", "o-1"),
        ] {
            events.extend(engine.apply_command(command).unwrap());
        }
        let all: Vec<&Event> = events.iter().collect();
        let end = all.len() as u64;
        for restored in [false, true] {
            let dir = temp_dir("4520-start-correlation");
            fs::create_dir_all(&dir).unwrap();
            let path = dir.join("o.sqlite");
            let store = ReadStore::open(Some(&path)).unwrap();
            if restored {
                let state = Some(engine.state());
                catch_up_shard(&store, 1, &all[1..], state, TailRoute::Local).unwrap();
            } else {
                store.export(&all).unwrap();
            }
            let expected = correlation_history(&store).0;
            assert_eq!(expected.len(), 1, "restored={restored}");
            // What a checkpoint does before the journal is compacted.
            store.archive_pending_captures(None).unwrap();
            drop(store);
            lose_read_model(&path);
            let lost = ReadStore::open(Some(&path)).unwrap();
            let state = Some(engine.state());
            catch_up_shard(&lost, end, &[], state, TailRoute::Local).unwrap();
            let history = correlation_history(&lost).0;
            assert_eq!(history, expected, "restored={restored}");
            drop(lost);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #1948 review: a history deletion committed to the journal but never
    /// exported (the node stopped first) sits in the surviving tail. Below-floor
    /// reprojection restores the archive and plants the cursor past that tail
    /// without exporting it — the deletion must still be honoured.
    #[test]
    fn reprojection_honours_unexported_history_deletion_in_surviving_tail() {
        use crate::readstore::ReadStore;

        let dir = temp_dir("readmodel-archive-reproject-1948");
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).expect("read store");
        let created = |k| Event::ProcessInstanceCreated {
            instance_key: k,
            process_id: "demo".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let (c1, d1) = (
            created(999),
            Event::ProcessInstanceCompleted { instance_key: 999 },
        );
        let (c2, d2) = (
            created(1000),
            Event::ProcessInstanceCompleted { instance_key: 1000 },
        );
        store
            .export(&[&c1, &d1, &c2, &d2])
            .expect("export terminal");
        store.reset().expect("wipe read model");

        let empty_dir = temp_dir("readmodel-archive-reproject-1948-engine");
        let (engine, _recovery) =
            crate::journal::Journal::open_segmented(&empty_dir).expect("open empty engine");
        let deleted = Event::ProcessInstanceHistoryDeleted { instance_key: 999 };
        catch_up_shard(
            &store,
            100,
            &[&deleted],
            Some(engine.engine_state()),
            TailRoute::Local,
        )
        .expect("reprojection catch-up succeeds");

        assert!(
            store.process_instance(999).is_none(),
            "unexported deletion in the surviving tail resurrected by archive replay"
        );
        assert!(
            store.process_instance(1000).is_some(),
            "unrelated history kept"
        );
        assert_eq!(store.exported_position(), 101);

        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&empty_dir);
    }

    // ------------------------------------------------------------------------
    // Versioned self-describing snapshot envelope (L2 / #1068).
    // ------------------------------------------------------------------------

    /// Builds a small, deploy-only engine snapshot for envelope tests.
    fn demo_snapshot() -> EngineSnapshot {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(demo()))
            .expect("deploy");
        engine.snapshot()
    }

    fn snap_path(dir: &Path, covered: u64) -> PathBuf {
        dir.join(format!("{SNAP_PREFIX}{covered:020}{SNAP_SUFFIX}"))
    }

    /// Extracts the typed [`SnapshotLoadError`] from a loader's [`io::Error`].
    fn typed_err(e: &io::Error) -> &SnapshotLoadError {
        e.get_ref()
            .and_then(|e| e.downcast_ref::<SnapshotLoadError>())
            .expect("loader error must carry a typed SnapshotLoadError")
    }

    /// #2404 / #2660: once a one-way latch is recorded, local and combined
    /// snapshots are written at the format that latch requires, which a build
    /// predating it refuses as a `FormatMismatch` instead of silently dropping
    /// the latched state: the `start-dispatch-ack-v1` latch selects
    /// `PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION` (unreadable by a
    /// pre-#2404 build), and the fan-out continuation latch selects the
    /// current format (unreadable by a pre-#2578 build, which would drop
    /// `pending_fanouts`). An unlatched snapshot stays at the oldest format
    /// (see `envelope_round_trips_and_stamps_header`), so an old member of a
    /// mixed cluster can still install it mid-roll.
    #[test]
    fn latched_snapshot_is_written_at_the_format_its_latch_requires() {
        const {
            assert!(SNAPSHOT_FORMAT_VERSION > PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION);
            assert!(
                PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION
                    > PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION
            );
            assert!(
                PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION
                    > PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION
            );
            assert!(
                PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION
                    > PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION
            );
            assert!(
                PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION
                    > PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION
            );
            assert!(
                PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION
                    > PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION
            );
            assert!(
                PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION
                    > PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION
            );
            assert!(
                PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION
                    > PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION
            );
            assert!(
                PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION
                    > PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION
            );
            assert!(
                PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION
                    > PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION
            );
            assert!(
                PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION
                    > PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION
            );
        };
        type Latch = fn(&mut EngineSnapshot);
        let cases: [(&str, Latch, u32); 23] = [
            (
                "start-dispatch",
                |s| s.state.start_dispatch_ack_latched = true,
                PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "fanout",
                |s| s.state.fanout_continuations_latched = true,
                PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "both",
                |s| {
                    s.state.start_dispatch_ack_latched = true;
                    s.state.fanout_continuations_latched = true;
                },
                PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION,
            ),
            // #2827 / #3597: the enforcement policy (latched, or merely in
            // force as after a snapshot-only recovery) selects the policy
            // format v0.24.1 (which enforces it) reads, until the downgrade
            // fence, so an enforcing cluster rolls without losing quorum ...
            (
                "policy-latch",
                |s| s.state.enforcement_policy_latched = true,
                PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "policy-in-force",
                |s| s.state.identity.enforcement.multi_tenancy_checks_enabled = true,
                PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION,
            ),
            // ... and the fence (#3455, #3597) selects the pre-#3464 format,
            // which every pre-#3455 build (v0.21 through v0.24.1) refuses.
            (
                "policy-fenced",
                |s| {
                    s.state.enforcement_policy_latched = true;
                    s.state.enforcement_policy_fenced = true;
                },
                PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "policy-and-teardown-unfenced",
                |s| {
                    s.state.fanout_teardown_latched = true;
                    s.state.enforcement_policy_latched = true;
                },
                PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION,
            ),
            // #2803: identity revisions (latched, or merely held as after a
            // snapshot-only recovery once the stamped log was compacted)
            // select the pre-#2906 format, which a pre-#2803 build refuses
            // instead of dropping them.
            (
                "revision-latch",
                |s| s.state.identity_revision_latched = true,
                PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "revision-held",
                |s| s.state.identity.revision = 3,
                PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION,
            ),
            // #2906: a script-task ad-hoc tool definition ever deployed or
            // staged selects the pre-#3455 format, which a pre-#2906 build
            // refuses instead of failing to decode the tool kind.
            (
                "script-tools",
                |s| s.state.adhoc_script_tools_latched = true,
                PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION,
            ),
            // #3558: a forced teardown continuation ever recorded selects
            // the pre-#3455 format, which a pre-#3049 build refuses instead of
            // dropping the `forced` flag.
            (
                "fanout-teardown",
                |s| s.state.fanout_teardown_latched = true,
                PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION,
            ),
            // #3455: the fenced policy dominates every older latch.
            (
                "policy-and-script-tools",
                |s| {
                    s.state.adhoc_script_tools_latched = true;
                    s.state.fanout_teardown_latched = true;
                    s.state.enforcement_policy_latched = true;
                    s.state.enforcement_policy_fenced = true;
                },
                PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION,
            ),
            // #3464: the boundary `canceling`-listener latch selects the
            // pre-#3606 format, which a pre-#3464 build refuses instead of
            // dropping the latch and a task's deferred boundary.
            (
                "boundary-canceling-listeners",
                |s| {
                    s.state.enforcement_policy_latched = true;
                    s.state.boundary_canceling_listeners_latched = true;
                },
                PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION,
            ),
            // #3606: a configuration revision ever assigned selects the
            // pre-#3698 format, which a pre-#3606 build refuses instead of
            // dropping revisions, tombstones and pending distributions.
            (
                "config-distribution",
                |s| s.state.global_task_listeners.revision = 2,
                PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "config-distribution-and-policy",
                |s| {
                    s.state.enforcement_policy_latched = true;
                    s.state.global_task_listeners.revision = 2;
                },
                PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION,
            ),
            // #3698: a staged scope teardown ever recorded selects the
            // pre-#3611 format, which a pre-#3698 build refuses instead of
            // misreading the announcement-stage records.
            (
                "scope-teardown-stages",
                |s| s.state.scope_teardown_staged = true,
                PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "scope-teardown-stages-and-config",
                |s| {
                    s.state.global_task_listeners.revision = 2;
                    s.state.scope_teardown_staged = true;
                },
                PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION,
            ),
            // #4052: a signal recipient output ever staged selects the
            // pre-#4222 format, which a pre-#3611 build refuses instead of
            // dropping the staging buffer.
            (
                "signal-output-staging",
                |s| s.state.signal_output_staging_latched = true,
                PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "signal-output-staging-and-scope",
                |s| {
                    s.state.scope_teardown_staged = true;
                    s.state.signal_output_staging_latched = true;
                },
                PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION,
            ),
            // #4222: the ad-hoc container outputs latch selects the current
            // format, which a pre-#4222 build refuses instead of dropping
            // the latch (and with it the container's output mappings).
            (
                "adhoc-container-outputs",
                |s| s.state.adhoc_container_outputs_latched = true,
                PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "adhoc-container-outputs-and-signal",
                |s| {
                    s.state.signal_output_staging_latched = true;
                    s.state.adhoc_container_outputs_latched = true;
                },
                PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION,
            ),
            // #4237: a capability activated through the generic latch
            // selects the current format, which a pre-#4237 build refuses
            // instead of dropping the activated set.
            (
                "capability-activation",
                |s| {
                    s.state
                        .activated_capabilities
                        .insert("terminal-deadlines-v1".to_string());
                },
                SNAPSHOT_FORMAT_VERSION,
            ),
            (
                "capability-activation-and-adhoc",
                |s| {
                    s.state.adhoc_container_outputs_latched = true;
                    s.state
                        .activated_capabilities
                        .insert("terminal-deadlines-v1".to_string());
                },
                SNAPSHOT_FORMAT_VERSION,
            ),
        ];
        for (name, latch, expected) in cases {
            let dir = temp_dir(&format!("envelope-latched-{name}"));
            fs::create_dir_all(&dir).unwrap();
            let mut latched = demo_snapshot();
            latch(&mut latched);

            write_snapshot(&dir, latched.clone(), 3).expect("write");
            assert_eq!(
                peek_snapshot_format_version(&snap_path(&dir, 3)).unwrap(),
                Some(expected),
                "{name}"
            );
            let (loaded, _) = load_latest_snapshot(&dir).expect("load").expect("present");
            assert_eq!(loaded.state.snapshot_format_version(), expected, "{name}");

            // Combined snapshot: ONE latched partition fences the whole file.
            write_multi_snapshot(&dir, vec![(0, 4, demo_snapshot()), (1, 6, latched)])
                .expect("write multi");
            assert_eq!(
                peek_snapshot_format_version(&dir.join(MULTI_SNAP_NAME)).unwrap(),
                Some(expected),
                "{name}"
            );
            let map = load_multi_snapshot(&dir).expect("load").expect("present");
            assert_eq!(
                map.get(&1).unwrap().1.state.snapshot_format_version(),
                expected,
                "{name}"
            );
            assert_eq!(
                map.get(&0).unwrap().1.state.snapshot_format_version(),
                PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION,
                "{name}"
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// GREEN: a snapshot round-trips through the envelope, and the header stamps
    /// the current format version, a non-zero incarnation, and a build
    /// fingerprint — all readable without touching the payload body.
    #[test]
    fn envelope_round_trips_and_stamps_header() {
        let dir = temp_dir("envelope-roundtrip");
        fs::create_dir_all(&dir).unwrap();
        let covered = 7;
        write_snapshot(&dir, demo_snapshot(), covered).expect("write");

        // The on-disk file is `header-line \n payload`.
        let bytes = fs::read(snap_path(&dir, covered)).unwrap();
        let (header, payload) = parse_envelope(&bytes).expect("parse header");
        // Not latched (#2404): the format an old member still reads.
        assert_eq!(
            header.format_version,
            PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION
        );
        assert_ne!(header.incarnation, 0, "incarnation must be populated");
        assert!(
            header
                .engine_fingerprint
                .starts_with("nanobpmn-engine-core@"),
            "fingerprint = {}",
            header.engine_fingerprint
        );
        // The payload after the header is the v3 chunked stream: a control frame
        // carrying the covered count, then the terminal end frame (a deploy-only
        // snapshot has no instances, so no chunk frames between them).
        let text = String::from_utf8(payload.to_vec()).expect("payload is utf8");
        let mut lines = text.lines();
        let control: serde_json::Value =
            serde_json::from_str(lines.next().expect("control frame")).expect("control parses");
        assert_eq!(
            control["covered_events"].as_u64(),
            Some(covered),
            "the v3 control frame carries the covered count"
        );
        assert!(
            control.get("control").is_some(),
            "the v3 control frame carries the control skeleton"
        );
        assert!(
            text.contains("\"end\":true"),
            "the v3 stream ends with a terminal end frame"
        );

        // The loader returns the engine plus `covered_events` as the 2ND tuple
        // element (caller contract).
        let (loaded, loaded_covered) = load_latest_snapshot(&dir)
            .expect("load ok")
            .expect("snapshot present");
        assert_eq!(loaded_covered, covered);
        assert_eq!(
            loaded.state.processes.len(),
            1,
            "round-tripped snapshot carries the deployed process"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #1476: an inaccessible multi snapshot (a symlink loop -> ELOOP) is an
    /// error, never masked as "no snapshot" (which would send recovery down the
    /// no-snapshot replay path instead of failing closed).
    #[cfg(unix)]
    #[test]
    fn inaccessible_multi_snapshot_is_an_error_not_absent() {
        let dir = temp_dir("multi-snap-eloop");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(MULTI_SNAP_NAME);
        std::os::unix::fs::symlink(&path, &path).unwrap();
        assert!(load_multi_snapshot(&dir).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    /// `Ok(None)` is returned ONLY when no snapshot file exists.
    #[test]
    fn absent_snapshot_is_ok_none() {
        let dir = temp_dir("envelope-absent");
        fs::create_dir_all(&dir).unwrap();
        assert!(load_latest_snapshot(&dir).expect("ok").is_none());
        assert!(load_multi_snapshot(&dir).expect("ok").is_none());
        assert!(
            peek_snapshot_format_version(&snap_path(&dir, 1))
                .expect("ok")
                .is_none()
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// The format version is readable even when the PAYLOAD is corrupt, and a
    /// corrupt payload is a FATAL typed error — never a silent `None`.
    #[test]
    fn version_readable_from_corrupt_payload_and_load_is_fatal() {
        let dir = temp_dir("envelope-corrupt");
        fs::create_dir_all(&dir).unwrap();
        let covered = 3;
        let header = SnapshotHeader {
            format_version: SNAPSHOT_FORMAT_VERSION,
            incarnation: 42,
            engine_fingerprint: "test".into(),
        };
        let mut file = serde_json::to_vec(&header).unwrap();
        file.push(b'\n');
        file.extend_from_slice(b"this is not valid snapshot json }{");
        fs::write(snap_path(&dir, covered), &file).unwrap();

        // Version legible without decoding the (garbage) payload.
        assert_eq!(
            peek_snapshot_format_version(&snap_path(&dir, covered)).unwrap(),
            Some(SNAPSHOT_FORMAT_VERSION)
        );

        // Loading it is a fatal typed Corrupt error, NOT Ok(None).
        let err = load_latest_snapshot(&dir).expect_err("must be fatal, not None");
        assert!(matches!(typed_err(&err), SnapshotLoadError::Corrupt { .. }));

        let _ = fs::remove_dir_all(&dir);
    }

    /// A snapshot written at a version NEWER than this build supports yields the
    /// typed `SnapshotFormatMismatch` (`FormatMismatch`), never a silent rewind.
    #[test]
    fn future_version_yields_format_mismatch() {
        let dir = temp_dir("envelope-future");
        fs::create_dir_all(&dir).unwrap();
        let covered = 5;
        let future = SNAPSHOT_FORMAT_VERSION + 1;
        let header = SnapshotHeader {
            format_version: future,
            incarnation: 1,
            engine_fingerprint: "future-build".into(),
        };
        // A perfectly VALID payload — the mismatch must trip on the header alone.
        let payload = PersistedSnapshot {
            base_id: None,
            covered_events: covered,
            engine: demo_snapshot(),
        };
        let mut file = serde_json::to_vec(&header).unwrap();
        file.push(b'\n');
        file.extend_from_slice(&serde_json::to_vec(&payload).unwrap());
        fs::write(snap_path(&dir, covered), &file).unwrap();

        let err = load_latest_snapshot(&dir).expect_err("mismatch is fatal");
        match typed_err(&err) {
            SnapshotLoadError::FormatMismatch { found, supported } => {
                assert_eq!(*found, future);
                assert_eq!(*supported, SNAPSHOT_FORMAT_VERSION);
            }
            other => panic!("expected FormatMismatch, got {other:?}"),
        }
        // The version is still legible.
        assert_eq!(
            peek_snapshot_format_version(&snap_path(&dir, covered)).unwrap(),
            Some(future)
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// Rewrites the snapshot file at `path` so its envelope header advertises an
    /// INCOMPATIBLE (future) format version, leaving the payload bytes untouched.
    /// The next boot then sees a typed `FormatMismatch` from the loader — the
    /// #1071 migration trigger — without any real corruption.
    pub(crate) fn bump_snapshot_header_to_future(path: &Path) {
        let bytes = fs::read(path).expect("snapshot exists");
        let nl = bytes.iter().position(|&b| b == b'\n').expect("header line");
        let payload = &bytes[nl + 1..];
        let header = SnapshotHeader {
            format_version: SNAPSHOT_FORMAT_VERSION + 1,
            incarnation: 99,
            engine_fingerprint: "future-build".into(),
        };
        let mut out = serde_json::to_vec(&header).unwrap();
        out.push(b'\n');
        out.extend_from_slice(payload);
        fs::write(path, &out).expect("rewrite header");
    }

    /// Rewrites the snapshot envelope header at `path` to advertise
    /// `format_version`, payload bytes untouched (an older-build snapshot).
    fn set_snapshot_header_version(path: &Path, format_version: u32) {
        let bytes = fs::read(path).expect("snapshot exists");
        let nl = bytes.iter().position(|&b| b == b'\n').expect("header line");
        let header = SnapshotHeader {
            format_version,
            incarnation: 1,
            engine_fingerprint: "previous-build".into(),
        };
        let mut out = serde_json::to_vec(&header).unwrap();
        out.push(b'\n');
        out.extend_from_slice(&bytes[nl + 1..]);
        fs::write(path, &out).expect("rewrite header");
    }

    /// start -> event-based gateway -> { M1 | M2 } -> end: creating an instance
    /// leaves the gateway waiting on its owned subscriptions (#2004); a legacy
    /// (#1676) race on it is forged by [`forge_legacy_race`].
    fn event_gateway_race() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("evt")
            .start_event("start")
            .event_based_gateway("gw")
            .message_intermediate_catch_event("onM1", "M1", "=\"k\"")
            .message_intermediate_catch_event("onM2", "M2", "=\"k\"")
            .end_event("end")
            .connect("start", "gw")
            .connect("gw", "onM1")
            .connect("gw", "onM2")
            .connect("onM1", "end")
            .connect("onM2", "end")
            .build()
            .expect("valid event-gateway process")
    }

    /// Rewrites `key`'s `evt` instance as the legacy runtime left it mid-race:
    /// the gateway completed, both catches active with their #1676 `races`
    /// membership. `latched` also records the `event-gateway-runtime-v1`
    /// latch (#2004), which a well-formed log never does with a race left.
    fn forge_legacy_race(snap: &mut EngineSnapshot, key: u64, latched: bool) {
        snap.state.event_gateway_runtime_latched = latched;
        let instance = snap.state.instances.get_mut(&key).expect("evt instance");
        instance.active.clear();
        instance.gateway_subscriptions.clear();
        instance.active.insert(9101, "onM1".to_string());
        instance.active.insert(9102, "onM2".to_string());
        instance.races.insert(9101, 9100);
        instance.races.insert(9102, 9100);
    }

    /// An engine snapshot with one `evt` instance, forged into a legacy race
    /// when `legacy` is `Some(latched)`. Returns it with the instance key.
    fn evt_snapshot(legacy: Option<bool>) -> (EngineSnapshot, u64) {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(event_gateway_race()))
            .unwrap();
        let key = engine
            .apply_command(Command::create_instance("evt"))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let mut snap = engine.snapshot();
        if let Some(latched) = legacy {
            forge_legacy_race(&mut snap, key, latched);
        }
        (snap, key)
    }

    /// Writes a journal (deploy + one `process_id` instance), snapshots it, and
    /// rewrites the snapshot header to `format_version`. Returns the instance
    /// key. An `evt` instance is forged into a legacy race on a LATCHED
    /// partition (refused).
    fn journal_with_snapshot_at(dir: &Path, process_id: &str, format_version: u32) -> u64 {
        journal_with_snapshot_forged(dir, process_id, format_version, Some(true))
    }

    /// [`journal_with_snapshot_at`] with the `evt` forgery chosen by `legacy`
    /// (see [`evt_snapshot`]).
    fn journal_with_snapshot_forged(
        dir: &Path,
        process_id: &str,
        format_version: u32,
        legacy: Option<bool>,
    ) -> u64 {
        let (mut journal, _recovery) =
            crate::journal::Journal::open_segmented(dir).expect("open segmented");
        let _ = journal
            .apply_synced(Command::DeployProcess(event_gateway_race()))
            .unwrap();
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let key = journal
            .apply_synced(Command::create_instance(process_id))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let (mut snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
        if let (Some(latched), "evt") = (legacy, process_id) {
            forge_legacy_race(&mut snap, key, latched);
        }
        write_snapshot(dir, snap, covered).expect("write snapshot");
        set_snapshot_header_version(&snap_path(dir, covered), format_version);
        key
    }

    /// #2004: a v3 snapshot that recorded the runtime latch yet holds an armed
    /// legacy event-gateway race is refused with the typed `LegacyEventGatewayRace` naming the instance —
    /// both by the loader and by recovery, which must NOT route it to the
    /// replay-migrator (fail-closed, never a silent drop/rewind).
    #[test]
    fn v3_snapshot_with_legacy_event_gateway_race_fails_closed() {
        let dir = temp_dir("legacy-evt-race");
        let key = journal_with_snapshot_at(&dir, "evt", 3);

        let err = load_latest_snapshot(&dir).expect_err("legacy race is fatal");
        match typed_err(&err) {
            SnapshotLoadError::LegacyEventGatewayRace { instance_keys } => {
                assert_eq!(instance_keys, &vec![key]);
            }
            other => panic!("expected LegacyEventGatewayRace, got {other:?}"),
        }
        assert!(err.to_string().contains("legacy event-based gateway"));

        let Err(err) = crate::journal::Journal::open_segmented(&dir) else {
            panic!("recovery must fail closed, not migrate by replay");
        };
        assert!(matches!(
            typed_err(&err),
            SnapshotLoadError::LegacyEventGatewayRace { .. }
        ));

        let _ = fs::remove_dir_all(&dir);
    }

    /// #2003: with an adopted Raft rebase floor the snapshot cannot satisfy,
    /// recovery must still surface the typed `LegacyEventGatewayRace` (with
    /// its settle/cancel guidance), not the floor's generic "re-seed" error.
    #[test]
    fn legacy_race_refusal_precedes_rebase_floor() {
        let dir = temp_dir("legacy-evt-race-floor");
        let _ = journal_with_snapshot_at(&dir, "evt", 3);
        write_rebase_floor(&dir, None, u64::MAX / 2).unwrap();
        let Err(err) = crate::journal::Journal::open_segmented(&dir) else {
            panic!("recovery must fail closed");
        };
        assert!(
            matches!(
                typed_err(&err),
                SnapshotLoadError::LegacyEventGatewayRace { .. }
            ),
            "got {err}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2003: a v3 snapshot WITHOUT an in-flight legacy race migrates — it
    /// loads unchanged and recovery succeeds.
    #[test]
    fn v3_snapshot_without_legacy_race_migrates() {
        let dir = temp_dir("v3-no-race");
        let key = journal_with_snapshot_at(&dir, "demo", 3);

        assert!(load_latest_snapshot(&dir).expect("v3 loads").is_some());
        let (reopened, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("v3 recovers");
        assert!(!recovery.fresh);
        assert!(reopened.instance(key).is_some());

        let _ = fs::remove_dir_all(&dir);
    }

    /// #2004 (Option B): before the `event-gateway-runtime-v1` latch the
    /// legacy runtime still owns its races, so a snapshot holding one loads
    /// and recovers at every format version — a mixed-version cluster keeps
    /// the legacy semantics until the latch.
    #[test]
    fn pre_latch_legacy_race_snapshot_loads() {
        for version in [3, SNAPSHOT_FORMAT_VERSION] {
            let dir = temp_dir("legacy-evt-race-pre-latch");
            let key = journal_with_snapshot_forged(&dir, "evt", version, Some(false));
            assert!(load_latest_snapshot(&dir).expect("loads").is_some());
            let (reopened, _) = crate::journal::Journal::open_segmented(&dir).expect("recovers");
            assert!(reopened.instance(key).is_some());
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #2004: the latched refusal is not version-gated.
    #[test]
    fn current_format_snapshot_with_legacy_race_fails_closed() {
        let dir = temp_dir("v4-race");
        let _ = journal_with_snapshot_at(&dir, "evt", SNAPSHOT_FORMAT_VERSION);
        let err = load_latest_snapshot(&dir).expect_err("legacy race is fatal");
        assert!(matches!(
            typed_err(&err),
            SnapshotLoadError::LegacyEventGatewayRace { .. }
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2004: a gateway waiting on its owned subscriptions (this build's
    /// model) is never mistaken for a legacy race, at any format version.
    #[test]
    fn waiting_gateway_snapshot_loads() {
        for version in [3, SNAPSHOT_FORMAT_VERSION] {
            let dir = temp_dir("evt-waiting");
            let key = journal_with_snapshot_forged(&dir, "evt", version, None);
            assert!(load_latest_snapshot(&dir).expect("loads").is_some());
            let (reopened, _) = crate::journal::Journal::open_segmented(&dir).expect("recovers");
            assert!(reopened.instance(key).is_some());
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #2165: a pre-v5 snapshot holding a drained active instance (a
    /// stranded-completion candidate without root-completion evidence) is
    /// refused with the typed, MIGRATABLE `MissingRootCompletionEvidence`, and
    /// recovery rebuilds it by journal replay. The same state at v5 loads.
    #[test]
    fn pre_v5_snapshot_with_drained_instance_routes_to_replay() {
        for version in [3, 4, SNAPSHOT_FORMAT_VERSION] {
            let dir = temp_dir("pre-v5-drained");
            let (mut journal, _) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let key = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap()
                .iter()
                .find_map(|e| e.instance_key())
                .unwrap();
            let (mut snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            drop(journal);
            let inst = snap.state.instances.get_mut(&key).expect("instance");
            inst.active.clear();
            inst.last_root_completed = None;
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            set_snapshot_header_version(&snap_path(&dir, covered), version);

            if version < ROOT_COMPLETION_EVIDENCE_FORMAT_VERSION {
                let err = load_latest_snapshot(&dir).expect_err("pre-v5 candidate refused");
                match typed_err(&err) {
                    SnapshotLoadError::MissingRootCompletionEvidence {
                        found,
                        instance_keys,
                    } => {
                        assert_eq!(*found, version);
                        assert_eq!(instance_keys, &vec![key]);
                    }
                    other => panic!("expected MissingRootCompletionEvidence, got {other:?}"),
                }
                assert!(!is_unmigratable_snapshot_error(&err));
                let (reopened, _) =
                    crate::journal::Journal::open_segmented(&dir).expect("replay recovers");
                // Replay rebuilt the real (undrained) instance from the journal.
                assert!(!reopened.instance(key).expect("instance").active.is_empty());
            } else {
                assert!(load_latest_snapshot(&dir).expect("v5 loads").is_some());
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #2165 multi-partition loader: a pre-v5 combined snapshot holding a
    /// drained instance in ANY entry is refused with the migratable
    /// `MissingRootCompletionEvidence`, on both the streaming (v3/v4) and the
    /// legacy monolithic (v2) framing; the same state at v5 loads.
    #[test]
    fn pre_v5_multi_snapshot_with_drained_instance_is_refused() {
        let dir = temp_dir("pre-v5-drained-multi-src");
        let (mut journal, _) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let key = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let (mut drained, _) = journal.snapshot_and_rotate().expect("snapshot");
        drop(journal);
        let _ = fs::remove_dir_all(&dir);
        let inst = drained.state.instances.get_mut(&key).expect("instance");
        inst.active.clear();
        inst.last_root_completed = None;

        let expect_refused = |err: io::Error, version: u32| {
            match typed_err(&err) {
                SnapshotLoadError::MissingRootCompletionEvidence {
                    found,
                    instance_keys,
                } => {
                    assert_eq!(*found, version);
                    assert_eq!(instance_keys, &vec![key]);
                }
                other => panic!("expected MissingRootCompletionEvidence, got {other:?}"),
            }
            assert!(!is_unmigratable_snapshot_error(&err));
        };

        // Streaming framing (v3, v4 refused; current loads).
        for version in [3, 4, SNAPSHOT_FORMAT_VERSION] {
            let dir = temp_dir("pre-v5-drained-multi");
            fs::create_dir_all(&dir).unwrap();
            write_multi_snapshot(&dir, vec![(0, 4, demo_snapshot()), (1, 6, drained.clone())])
                .expect("write multi");
            set_snapshot_header_version(&dir.join(MULTI_SNAP_NAME), version);
            if version < ROOT_COMPLETION_EVIDENCE_FORMAT_VERSION {
                expect_refused(
                    load_multi_snapshot(&dir).expect_err("pre-v5 candidate refused"),
                    version,
                );
            } else {
                assert!(load_multi_snapshot(&dir).expect("v5 loads").is_some());
            }
            let _ = fs::remove_dir_all(&dir);
        }

        // Legacy monolithic framing (v2).
        let dir = temp_dir("pre-v5-drained-multi-mono");
        fs::create_dir_all(&dir).unwrap();
        let header = SnapshotHeader {
            format_version: 2,
            incarnation: 1,
            engine_fingerprint: "previous-build".into(),
        };
        let payload = MultiPersistedSnapshot {
            entries: vec![
                MultiSnapshotEntry {
                    base_id: None,
                    partition: 0,
                    covered: 4,
                    engine: demo_snapshot(),
                },
                MultiSnapshotEntry {
                    base_id: None,
                    partition: 1,
                    covered: 6,
                    engine: drained,
                },
            ],
        };
        let mut file = serde_json::to_vec(&header).unwrap();
        file.push(b'\n');
        file.extend_from_slice(&serde_json::to_vec(&payload).unwrap());
        fs::write(dir.join(MULTI_SNAP_NAME), &file).unwrap();
        expect_refused(
            load_multi_snapshot(&dir).expect_err("v2 candidate refused"),
            2,
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #2003 multi-partition loader: the same refusal applies to every entry.
    #[test]
    fn legacy_race_refusal_covers_every_multi_partition_entry() {
        let (racing, key) = evt_snapshot(Some(true));
        let (racing_pre_latch, _) = evt_snapshot(Some(false));
        let (waiting, _) = evt_snapshot(None);
        let calm = demo_snapshot();
        assert!(refuse_legacy_event_gateway_races([&calm, &waiting]).is_ok());
        match refuse_legacy_event_gateway_races([&calm, &racing, &waiting]) {
            Err(SnapshotLoadError::LegacyEventGatewayRace { instance_keys }) => {
                assert_eq!(instance_keys, vec![key]);
            }
            other => panic!("expected LegacyEventGatewayRace, got {other:?}"),
        }
        assert!(refuse_legacy_event_gateway_races([&racing_pre_latch]).is_ok());
    }

    /// #2004 deferred item 3: a race armed by replayed journal events (a
    /// legacy tail atop a race-free snapshot, or a journal-only recovery) is
    /// refused by the post-replay check, with the same typed error.
    #[test]
    fn post_replay_check_refuses_a_legacy_race() {
        let (racing, key) = evt_snapshot(Some(true));
        let (waiting, _) = evt_snapshot(None);
        let (pre_latch, _) = evt_snapshot(Some(false));
        assert!(refuse_legacy_races_after_replay([&Engine::from_snapshot(waiting)]).is_ok());
        assert!(refuse_legacy_races_after_replay([&Engine::from_snapshot(pre_latch)]).is_ok());
        let err = refuse_legacy_races_after_replay([&Engine::from_snapshot(racing)])
            .expect_err("legacy race is fatal");
        match typed_err(&err) {
            SnapshotLoadError::LegacyEventGatewayRace { instance_keys } => {
                assert_eq!(instance_keys, &vec![key]);
            }
            other => panic!("expected LegacyEventGatewayRace, got {other:?}"),
        }
        assert!(is_unmigratable_snapshot_error(&err));
    }

    /// [`bump_snapshot_header_to_future`] for the single-partition snapshot
    /// covering `covered`.
    fn bump_snapshot_to_future(dir: &Path, covered: u64) {
        bump_snapshot_header_to_future(&snap_path(dir, covered));
    }

    /// L5: compaction ARCHIVES the covered prefix into the cold store instead of
    /// hard-deleting it, and `prune_cold_archive` keeps only the most-recent
    /// generation — so the cold store stays bounded to ~one snapshot generation
    /// (the journal analog of the read model's durable terminal archive).
    #[test]
    fn compaction_archives_cold_prefix_and_prune_bounds_it() {
        let dir = temp_dir("cold-archive-bounds");

        let (mut journal, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("open segmented");
        let shared = Arc::clone(&recovery.shared);

        // Generation 1: deploy + instance, snapshot, compact -> archived, not gone.
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (snap1, covered1) = journal.snapshot_and_rotate().expect("snapshot 1");
        write_snapshot(&dir, snap1, covered1).expect("write snapshot 1");
        assert_eq!(compact(&shared, covered1), 1, "sealed prefix compacted");
        assert!(list_sealed(&dir).unwrap().is_empty(), "hot segment removed");

        // The covered prefix survives in the cold store, spanning [0, covered1).
        assert_eq!(
            cold_archive_span(&dir).unwrap(),
            Some((0, covered1)),
            "compaction archived the covered prefix instead of deleting it"
        );

        // Generation 2: another instance, snapshot, compact -> a second cold gen.
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (snap2, covered2) = journal.snapshot_and_rotate().expect("snapshot 2");
        write_snapshot(&dir, snap2, covered2).expect("write snapshot 2");
        assert_eq!(compact(&shared, covered2), 1);
        assert!(covered2 > covered1);
        assert_eq!(
            cold_archive_span(&dir).unwrap(),
            Some((0, covered2)),
            "both generations are archived before pruning"
        );

        // After a fresh SAME-format snapshot at covered2, prune one generation
        // back (to covered1): the first generation goes, the latest is retained —
        // a bounded rolling window (~one generation of events).
        let removed = prune_cold_archive(&dir, covered1);
        assert_eq!(removed, 1, "the superseded generation is pruned");
        assert_eq!(
            cold_archive_span(&dir).unwrap(),
            Some((covered1, covered2)),
            "the cold store stays bounded to the latest generation"
        );

        drop(shared);
        // Normal recovery is unaffected (the snapshot is in-format).
        let (reopened, recovery) = crate::journal::Journal::open_segmented(&dir).expect("reopen");
        assert!(!recovery.fresh);
        assert_eq!(reopened.state().processes.len(), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    /// #3597 (and single-node #3569): once the enforcement policy is in
    /// force on a single node, the downgrade fence must survive compaction.
    /// A v0.24.1 node restarting on the compacted directory refuses the
    /// snapshot (format 12 is past the pre-#3558 format it reads), falls back
    /// to the replay migrator, and the replayed journal (cold archive plus
    /// hot tail) still carries `EnforcementPolicyFenced`, a variant it does
    /// not know, so it fails closed instead of replaying
    /// `IdentityChanged{EnforcementPolicySet}` as a policy it never enforced.
    /// Without the inline fence (red) the replay held only records v0.24.1
    /// decodes, and the snapshot kept a format it reads.
    #[test]
    fn a_previous_release_refuses_to_restart_after_compaction() {
        for fence_inline in [false, true] {
            let dir = temp_dir(&format!("policy-fence-compaction-{fence_inline}"));
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            journal.set_enforcement_policy_fence_inline(fence_inline);
            let _ = journal
                .apply_synced(Command::Identity {
                    command: nanobpmn_engine_core::identity::IdentityCommand::SetEnforcementPolicy(
                        nanobpmn_engine_core::identity::authz::AuthorizationPolicy {
                            authorizations_enabled: true,
                            multi_tenancy_checks_enabled: false,
                        },
                    ),
                    local_users_enabled: false,
                    stamp_revisions: false,
                })
                .unwrap();
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            assert_eq!(journal.engine().enforcement_policy_fenced(), fence_inline);
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1, "sealed prefix compacted");
            assert!(list_sealed(&dir).unwrap().is_empty(), "hot segment removed");

            // The snapshot: a v0.24.1 reader supports at most the pre-#3558
            // format; past it, its loader reports a format mismatch and
            // migrates by replay.
            let format = peek_snapshot_format_version(&snap_path(&dir, covered))
                .unwrap()
                .expect("snapshot present");
            assert_eq!(
                format > PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION,
                fence_inline,
                "format {format}"
            );
            // The replay source after compaction: the cold archive.
            let mut archived = String::new();
            for (_, _, path) in list_cold(&dir).unwrap() {
                let plaintext = inflate_all(&fs::read(&path).unwrap()).unwrap();
                archived.push_str(std::str::from_utf8(&plaintext).unwrap());
            }
            assert!(archived.contains("EnforcementPolicySet"), "{archived}");
            assert_eq!(
                archived.contains("\"EnforcementPolicyFenced\""),
                fence_inline,
                "{archived}"
            );
            // A previous release knows no such variant: its decoder rejects
            // the record as unknown (fail closed), never skips it.
            if fence_inline {
                let line = archived
                    .lines()
                    .find(|l| l.contains("\"EnforcementPolicyFenced\""))
                    .unwrap();
                let previous = line.replace("\"EnforcementPolicyFenced\"", "\"UnknownToV0241\"");
                let err = decode_journal_event(&previous).expect_err("previous release refuses");
                assert!(
                    matches!(err, EventDecodeError::UnknownVariant { .. }),
                    "{err:?}"
                );
            }
            drop(shared);
            drop(journal);
            // This build still restarts on it, with the fence intact.
            let (reopened, _) = crate::journal::Journal::open_segmented(&dir).expect("reopen");
            assert_eq!(reopened.engine().enforcement_policy_fenced(), fence_inline);
            assert!(reopened.engine().enforcement_policy_required());
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #1076 regression: the multi-partition maintenance loop's cold-archive prune
    /// floor must derive from the covered watermarks of the partitions THIS node
    /// OWNS, not from a global-width vector padded with 0 for unowned partitions. A
    /// clustered node owns only a subset of partitions, so a global `covered` has
    /// 0-holes; the old `covered.iter().min()` pinned the floor at 0 forever and
    /// `prune_cold_archive` never pruned — an unbounded cold archive.
    #[test]
    fn cold_prune_floor_uses_owned_partitions_only() {
        // Clustered node owns partitions 0 and 2 of a 4-partition cluster and
        // captured covered watermarks 30 and 50 this tick. The floor is 30 (min
        // of OWNED), not 0.
        assert_eq!(cold_prune_floor(&[30, 50]), 30);

        // Regression witness: the OLD global-width form min([30, 0, 50, 0]) == 0,
        // which is exactly the floor that never advanced (bug #1076).
        assert_eq!([30u64, 0, 50, 0].iter().copied().min().unwrap(), 0);

        // Single node owning every partition: identical to the global min.
        assert_eq!(cold_prune_floor(&[42, 42, 42, 42]), 42);

        // A tick that snapshotted nothing yields floor 0 (prune no-op).
        assert_eq!(cold_prune_floor(&[]), 0);
    }

    /// L5 core regression for #1065 (`instance 41` rewind): a snapshot written in
    /// an INCOMPATIBLE format is transparently migrated by REPLAYING the journal
    /// (cold archive prefix + surviving hot tail) under the new code on the next
    /// boot — engine state, definitions, AND the key high-water are preserved, so
    /// a freshly created instance never collides with a pre-migration key.
    #[test]
    fn incompatible_snapshot_migrates_by_replay_preserving_key_high_water() {
        let dir = temp_dir("migrate-replay");

        let (key1, key2) = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);

            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let e1 = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();

            // Snapshot + compact so key1's events live ONLY in the cold archive.
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1);
            assert_eq!(cold_archive_span(&dir).unwrap(), Some((0, covered)));

            // key2 lands in the surviving hot tail (after the cold prefix).
            let (e2, commit) = journal
                .apply_command(Command::create_instance("demo"))
                .unwrap();
            let key2 = e2.iter().find_map(|e| e.instance_key()).unwrap();
            commit.blocking_wait();

            // The persisted snapshot is now unreadable (incompatible version).
            bump_snapshot_to_future(&dir, covered);
            (key1, key2)
        };

        // Boot: the mismatch triggers replay-migration (cold prefix + hot tail).
        let (mut reopened, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("migrating reopen");
        assert!(!recovery.fresh);
        assert!(
            reopened.instance(key1).is_some(),
            "the compacted (cold-archived) instance is rebuilt by replay"
        );
        assert!(
            reopened.instance(key2).is_some(),
            "the hot-tail instance is preserved across migration"
        );
        assert_eq!(reopened.state().processes.len(), 1, "definitions preserved");

        // KEY HIGH-WATER: a new instance must advance PAST every pre-migration
        // key — the exact #1065 `instance 41` rewind guard.
        let e3 = reopened
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let key3 = e3.iter().find_map(|e| e.instance_key()).unwrap();
        use nanobpmn_engine_core::local_of;
        assert!(
            local_of(key3) > local_of(key2) && local_of(key3) > local_of(key1),
            "post-migration key {key3} must not rewind onto a used key ({key1}, {key2})"
        );

        // A fresh in-format snapshot was written and is loadable again.
        assert!(
            load_latest_snapshot(&dir).expect("in-format now").is_some(),
            "migration rewrote a loadable NEW-format snapshot"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #3394: a migration-by-replay over a journal spanning many progress
    /// ticks logs a start line (why + event count), time-based progress lines
    /// (replayed/total, percent, rate, ETA) and a finish line (duration, events
    /// replayed, snapshot written). A zero tick interval makes every event a tick.
    #[test]
    fn migration_by_replay_logs_start_progress_and_finish() {
        let dir = temp_dir("migrate-progress");
        {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            for _ in 0..10 {
                let _ = journal
                    .apply_synced(Command::create_instance("demo"))
                    .unwrap();
            }
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1);
            for _ in 0..10 {
                let _ = journal
                    .apply_synced(Command::create_instance("demo"))
                    .unwrap();
            }
            bump_snapshot_to_future(&dir, covered);
        }

        let (reopened, lines) =
            crate::migration_progress::test_capture::capture(std::time::Duration::ZERO, || {
                crate::journal::Journal::open_segmented(&dir)
            });
        let (_journal, recovery) = reopened.expect("migrating reopen");
        let total = recovery.shared.total_events.load(Ordering::SeqCst);
        assert!(total > 20, "journal spans many ticks: {total}");

        let start = &lines[0];
        assert!(
            start.starts_with("snapshot-format migration starting: snapshot unreadable ("),
            "{start}"
        );
        assert!(
            start.contains(&format!("replaying {total} events")),
            "{start}"
        );
        assert!(
            start.contains(&format!("v{SNAPSHOT_FORMAT_VERSION}")),
            "{start}"
        );

        let progress: Vec<&String> = lines.iter().filter(|l| l.contains(" progress: ")).collect();
        assert_eq!(progress.len() as u64, total, "{lines:#?}");
        assert!(progress[0].starts_with(&format!(
            "snapshot-format migration progress: 1/{total} events ("
        )));
        let last = progress[progress.len() - 1];
        assert!(
            last.contains(&format!("{total}/{total} events (100.0%)")),
            "{last}"
        );
        assert!(last.contains("events/s, ETA "), "{last}");

        let finish = lines.last().unwrap();
        assert!(
            finish.starts_with("snapshot-format migration finished in "),
            "{finish}"
        );
        assert!(
            finish.ends_with(&format!("{total} events replayed, new snapshot written")),
            "{finish}"
        );
        assert_eq!(
            lines.len() as u64,
            total + 2,
            "nothing else logged per event"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #1463 upgrade path: a snapshot written at the PREVIOUS format version (v2,
    /// the monolithic `PersistedSnapshot`) must still load under this build and
    /// recover every instance — the payload *shape* did not change at v3, only
    /// the framing did, so no replay migration is needed for a v2 file. This is
    /// the forward-compat half of the version bump: a node upgrading onto this
    /// build with a durable v2 snapshot boots straight off it.
    #[test]
    fn v2_monolithic_snapshot_still_loads_and_recovers() {
        let dir = temp_dir("v2-snapshot-loads");

        let (key1, key2, covered) = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let e1 = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            // Write the snapshot, then REWRITE it as a v2 monolith: the exact
            // bytes a pre-#1463 build would have sealed.
            write_snapshot(&dir, snap.clone(), covered).expect("write snapshot");
            rewrite_snapshot_as_v2_monolith(&dir, covered, &snap);
            assert_eq!(compact(&shared, covered), 1);
            let (e2, commit) = journal
                .apply_command(Command::create_instance("demo"))
                .unwrap();
            let key2 = e2.iter().find_map(|e| e.instance_key()).unwrap();
            commit.blocking_wait();
            (key1, key2, covered)
        };

        // Boot: the v2 snapshot loads directly (no replay migration), then the
        // hot tail applies on top.
        let (reopened, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("reopen over a v2 snapshot");
        assert!(!recovery.fresh);
        assert!(
            reopened.instance(key1).is_some(),
            "the v2-snapshotted (compacted) instance is restored"
        );
        assert!(
            reopened.instance(key2).is_some(),
            "the hot-tail instance applies on top of the v2 snapshot"
        );
        assert_eq!(reopened.state().processes.len(), 1);
        // The v2 file is still on disk and still readable at v2 (the boot did
        // not need to rewrite it).
        assert_eq!(
            peek_snapshot_format_version(&snap_path(&dir, covered)).unwrap(),
            Some(2),
            "the v2 snapshot loaded in place, unmigrated"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// #1463 replay-migrator validation: a snapshot stamped at a version this
    /// build cannot read (a FUTURE v4, standing in for "v2 payload under a build
    /// that only reads v3") is rebuilt by #1071's replay-migrator from the cold
    /// archive + hot tail, and the migrator rewrites it as a loadable v3 chunked
    /// snapshot — proving the version bump routes through the migrator exactly as
    /// AGENTS.md's breaking-change rule requires.
    #[test]
    fn future_version_snapshot_migrates_by_replay_into_a_v3_stream() {
        let dir = temp_dir("v3-migrate-replay");

        let (key1, key2, _covered) = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let e1 = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1);
            assert_eq!(cold_archive_span(&dir).unwrap(), Some((0, covered)));
            let (e2, commit) = journal
                .apply_command(Command::create_instance("demo"))
                .unwrap();
            let key2 = e2.iter().find_map(|e| e.instance_key()).unwrap();
            commit.blocking_wait();
            // Stamp the snapshot at a version this build cannot read.
            bump_snapshot_to_future(&dir, covered);
            (key1, key2, covered)
        };

        // Boot: FormatMismatch routes to the replay-migrator, which rebuilds and
        // rewrites a fresh v3 snapshot.
        let (reopened, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("migrating reopen");
        assert!(!recovery.fresh);
        assert!(
            reopened.instance(key1).is_some(),
            "cold-archived instance rebuilt"
        );
        assert!(
            reopened.instance(key2).is_some(),
            "hot-tail instance preserved"
        );

        // The rewritten snapshot is a loadable v3 chunked stream.
        let path = snap_path(&dir, recovery.total_events);
        assert_eq!(
            peek_snapshot_format_version(&path).unwrap(),
            Some(PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION),
            "the migrator rewrote a v3 snapshot"
        );
        let text = fs::read_to_string(&path).unwrap();
        assert!(
            text.contains("\"end\":true"),
            "the rewritten snapshot is the chunked stream framing"
        );
        let (loaded, _) = load_latest_snapshot(&dir)
            .expect("v3 loads")
            .expect("present");
        assert!(loaded.state.instances.contains_key(&key1));
        assert!(loaded.state.instances.contains_key(&key2));

        let _ = fs::remove_dir_all(&dir);
    }

    /// Rewrites the single-partition snapshot covering `covered` as a v2
    /// monolithic `PersistedSnapshot` (header `format_version: 2` + one JSON
    /// value) — the exact on-disk bytes a pre-#1463 build sealed.
    fn rewrite_snapshot_as_v2_monolith(dir: &Path, covered: u64, snap: &EngineSnapshot) {
        let header = SnapshotHeader {
            format_version: 2,
            incarnation: read_or_init_incarnation(dir).unwrap(),
            engine_fingerprint: engine_fingerprint(),
        };
        let payload = PersistedSnapshot {
            covered_events: covered,
            engine: snap.clone(),
            base_id: None,
        };
        let mut out = serde_json::to_vec(&header).unwrap();
        out.push(b'\n');
        out.extend_from_slice(&serde_json::to_vec(&payload).unwrap());
        fs::write(snap_path(dir, covered), out).expect("rewrite as v2 monolith");
    }

    /// #1065 guard (no-snapshot variant): when the snapshot file is ABSENT but
    /// compaction advanced the journal past 0, boot must reconstruct the full
    /// history from the cold archive + surviving tail — NOT replay only the tail
    /// and silently rewind everything below `first_index`.
    #[test]
    fn no_snapshot_over_compacted_journal_reconstructs_from_cold() {
        let dir = temp_dir("no-snap-reconstruct");

        let (key1, key2, covered) = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);

            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let e1 = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();

            // Snapshot + compact so key1 lives ONLY in the cold archive.
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1);
            assert_eq!(cold_archive_span(&dir).unwrap(), Some((0, covered)));

            // key2 lands in the surviving hot tail (first_index == covered > 0).
            let (e2, commit) = journal
                .apply_command(Command::create_instance("demo"))
                .unwrap();
            let key2 = e2.iter().find_map(|e| e.instance_key()).unwrap();
            commit.blocking_wait();

            // The snapshot is GONE (lost/never-flushed) while the journal stayed
            // compacted — the exact partial-loss shape that must not rewind.
            fs::remove_file(snap_path(&dir, covered)).expect("remove snapshot");
            assert!(load_latest_snapshot(&dir).expect("ok").is_none());
            (key1, key2, covered)
        };

        let (mut reopened, recovery) =
            crate::journal::Journal::open_segmented(&dir).expect("reconstructing reopen");
        assert!(!recovery.fresh);
        assert!(
            reopened.instance(key1).is_some(),
            "the compacted (cold-archived) instance is rebuilt, not rewound"
        );
        assert!(
            reopened.instance(key2).is_some(),
            "the hot-tail instance is preserved"
        );

        // No key rewind: a fresh instance advances past every prior key.
        let e3 = reopened
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let key3 = e3.iter().find_map(|e| e.instance_key()).unwrap();
        use nanobpmn_engine_core::local_of;
        assert!(
            local_of(key3) > local_of(key2) && local_of(key3) > local_of(key1),
            "post-reconstruction key {key3} must not rewind onto ({key1}, {key2})"
        );

        // Reconstruction rewrote a fresh loadable snapshot covering the history.
        assert!(
            load_latest_snapshot(&dir).expect("in-format now").is_some(),
            "reconstruction rewrote a loadable snapshot"
        );
        let _ = covered;
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1066 fail-closed (no-snapshot variant): snapshot ABSENT, the cold prefix
    /// pruned away, and the journal compacted past 0 — the history cannot be
    /// reconstructed, so boot must FAIL rather than replay only the tail and
    /// rewind.
    #[test]
    fn no_snapshot_over_pruned_journal_fails_closed() {
        let dir = temp_dir("no-snap-gap");

        {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);

            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1);

            let (_e, commit) = journal
                .apply_command(Command::create_instance("demo"))
                .unwrap();
            commit.blocking_wait();

            // Prune the cold prefix AND drop the snapshot: [0, covered) is gone.
            assert_eq!(prune_cold_archive(&dir, covered), 1);
            assert_eq!(cold_archive_span(&dir).unwrap(), None);
            fs::remove_file(snap_path(&dir, covered)).expect("remove snapshot");
        }

        match recover(&dir) {
            Err(e) => assert_eq!(e.kind(), io::ErrorKind::InvalidData),
            Ok(_) => panic!("must fail closed, never rewind"),
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// L5 fail-closed guard: when the migration cannot reconstruct the full
    /// history (the cold archive's covered prefix was pruned away, so it survives
    /// only inside the unreadable snapshot), boot fails LOUD rather than replaying
    /// a partial history and rewinding.
    #[test]
    fn migration_fails_closed_on_pruned_gap() {
        let dir = temp_dir("migrate-gap");

        let covered = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);

            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1);

            // A surviving hot-tail event so the tail starts ABOVE 0.
            let (_e, commit) = journal
                .apply_command(Command::create_instance("demo"))
                .unwrap();
            commit.blocking_wait();

            // Prune the cold prefix away: [0, covered) now lives only in the
            // (about-to-be-unreadable) snapshot — a genuine gap.
            assert_eq!(prune_cold_archive(&dir, covered), 1);
            assert_eq!(cold_archive_span(&dir).unwrap(), None);

            bump_snapshot_to_future(&dir, covered);
            covered
        };

        // Boot must FAIL (typed mismatch) rather than replay [covered, total) and
        // rewind everything below `covered`.
        let err = match recover(&dir) {
            Err(e) => e,
            Ok(_) => panic!("must fail closed, never rewind"),
        };
        assert!(
            matches!(typed_err(&err), SnapshotLoadError::FormatMismatch { .. }),
            "a pruned-gap migration fails closed with the typed snapshot error"
        );
        let _ = covered;

        let _ = fs::remove_dir_all(&dir);
    }

    /// L5 fail-closed guard: when the event journal itself is unreadable (an
    /// unknown-variant frame — the #1070 discipline was violated) the migration
    /// replay surfaces the typed decode error as a hard failure. Both snapshot AND
    /// journal are unreadable, so boot fails loud rather than corrupting.
    #[test]
    fn migration_fails_closed_on_unreadable_event_frame() {
        let dir = temp_dir("migrate-badframe");

        let covered = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);

            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1);
            assert_eq!(cold_archive_span(&dir).unwrap(), Some((0, covered)));
            covered
        };

        // Corrupt the cold archive's contents to an unknown event variant while
        // keeping its [0, covered) range name (so the contiguity check passes and
        // the replay is attempted, then hits the undecodable frame).
        let (_, _, cold_path) = list_cold(&dir).unwrap().into_iter().next().unwrap();
        let bad = deflate_all(b"{\"NosuchEvent\":{}}\n").unwrap();
        fs::write(&cold_path, &bad).unwrap();

        bump_snapshot_to_future(&dir, covered);

        // Migration replay hits the unknown-variant frame -> hard error (never a
        // silent partial rebuild).
        let err = match recover(&dir) {
            Err(e) => e,
            Ok(_) => panic!("unreadable frame must fail closed"),
        };
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidData,
            "the undecodable event frame surfaces as a fatal error"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// L5 fail-closed guard: a cold-archive file whose decoded record count does
    /// not match its named `[start, end)` range (a truncated / mis-sized frame) is
    /// a hard failure — `cold_archive_span` alone could not distinguish it from a
    /// sound prefix, so the migrator's per-file count validation is what refuses
    /// to reconstruct from a silently-short history.
    #[test]
    fn migration_fails_closed_on_mis_sized_cold_file() {
        let dir = temp_dir("migrate-shortcold");

        let covered = {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            let shared = Arc::clone(&recovery.shared);

            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            assert_eq!(compact(&shared, covered), 1);
            // A real, multi-record archived prefix.
            assert!(
                covered > 1,
                "need >1 event to drop some and still stay valid"
            );
            covered
        };

        // Rewrite the cold file with only its FIRST (valid) record while keeping
        // its [0, covered) name: every line still DECODES, but the count is short.
        let (_, _, cold_path) = list_cold(&dir).unwrap().into_iter().next().unwrap();
        let full = inflate_all(&fs::read(&cold_path).unwrap()).unwrap();
        let first_line_end = full.iter().position(|&b| b == b'\n').unwrap() + 1;
        let short = deflate_all(&full[..first_line_end]).unwrap();
        fs::write(&cold_path, &short).unwrap();

        bump_snapshot_to_future(&dir, covered);

        // The count mismatch is fatal — never a silent short replay / rewind.
        let err = match recover(&dir) {
            Err(e) => e,
            Ok(_) => panic!("mis-sized cold file must fail closed"),
        };
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let _ = fs::remove_dir_all(&dir);
    }

    /// L5 multi-partition path: an incompatible COMBINED snapshot is migrated by
    /// replaying every owned partition's full tagged history (cold archive +
    /// surviving tail), demuxed by write tag — engine state and per-partition key
    /// high-water preserved across `compact_multi` + `recover_multi`.
    #[test]
    fn incompatible_multi_snapshot_migrates_by_replay() {
        let dir = temp_dir("migrate-multi");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();

        let (key0, key1, covered0, covered1) = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let seg = Arc::clone(&recovery.shared);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));

            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();

            let e0 = j0.apply_synced(Command::create_instance("demo")).unwrap();
            let key0 = e0.iter().find_map(|e| e.instance_key()).unwrap();
            let (e1, c1) = j1.apply_command(Command::create_instance("demo")).unwrap();
            let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();
            c1.blocking_wait();

            let (snap0, covered0) = j0.snapshot_and_rotate().expect("snapshot p0");
            let (snap1, covered1) = j1.snapshot_and_rotate().expect("snapshot p1");
            write_multi_snapshot(&dir, vec![(0, covered0, snap0), (1, covered1, snap1)])
                .expect("write combined snapshot");

            // Compact: the sealed prefix is archived (not deleted) for every
            // partition, then removed from hot storage.
            let covered = [covered0, covered1];
            assert_eq!(compact_multi(&seg, &covered, &[u64::MAX; 2]), 1);
            assert!(seg.sealed.lock().unwrap().is_empty());
            assert!(
                cold_archive_span(&dir).unwrap().is_some(),
                "compact_multi archived the covered prefix"
            );

            // The combined snapshot is now unreadable at its format version.
            bump_snapshot_header_to_future(&dir.join(MULTI_SNAP_NAME));
            (key0, key1, covered0, covered1)
        };
        let _ = (covered0, covered1);

        // Boot: replay-migrate every owned partition from the cold archive.
        // #3394: every partition logs start / per-tick progress / finish.
        let (recovery, lines) =
            crate::migration_progress::test_capture::capture(std::time::Duration::ZERO, || {
                recover_multi(&dir, &[0, 1], 2, None)
            });
        let recovery = recovery.expect("migrating reopen multi");
        // Review #3420: the migration is announced before the cold archive is
        // read, so the preparation phase is never silent.
        assert!(
            lines
                .first()
                .is_some_and(|l| l.starts_with("snapshot-format migration preparing:")),
            "{lines:#?}"
        );
        for p in [0, 1] {
            let tag = format!("snapshot-format migration (partition {p})");
            assert!(
                lines
                    .iter()
                    .any(|l| l.starts_with(&format!("{tag} starting: multi snapshot unreadable"))),
                "{lines:#?}"
            );
            assert!(
                lines
                    .iter()
                    .any(|l| l.starts_with(&format!("{tag} progress: 1/"))),
                "{lines:#?}"
            );
            assert!(
                lines
                    .iter()
                    .any(|l| l.starts_with(&tag) && l.ends_with("new snapshot written")),
                "{lines:#?}"
            );
        }
        assert!(!recovery.fresh);
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        assert!(
            engines[&0].instance(key0).is_some(),
            "partition 0 rebuilt by replay across migration"
        );
        assert!(
            engines[&1].instance(key1).is_some(),
            "partition 1 rebuilt by replay across migration"
        );
        assert_eq!(engines[&0].state().processes.len(), 1, "definitions kept");

        let _ = fs::remove_dir_all(&dir);
    }

    /// #1065 guard (multi, no-snapshot variant): the combined snapshot is ABSENT
    /// but compaction advanced the journal past 0 — `recover_multi` must rebuild
    /// every owned partition from the cold archive + surviving tail rather than
    /// replaying only each tail and silently rewinding.
    #[test]
    fn no_multi_snapshot_over_compacted_journal_reconstructs_from_cold() {
        let dir = temp_dir("no-msnap-reconstruct");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();

        let (key0, key1) = {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let seg = Arc::clone(&recovery.shared);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            let mut j1 = crate::journal::Journal::from_engine_shared(
                1,
                engines.remove(&1).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));

            let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            j1.install_deployment(&deploy_events).unwrap();

            let e0 = j0.apply_synced(Command::create_instance("demo")).unwrap();
            let key0 = e0.iter().find_map(|e| e.instance_key()).unwrap();
            let (e1, c1) = j1.apply_command(Command::create_instance("demo")).unwrap();
            let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();
            c1.blocking_wait();

            let (snap0, covered0) = j0.snapshot_and_rotate().expect("snapshot p0");
            let (snap1, covered1) = j1.snapshot_and_rotate().expect("snapshot p1");
            write_multi_snapshot(&dir, vec![(0, covered0, snap0), (1, covered1, snap1)])
                .expect("write combined snapshot");

            let covered = [covered0, covered1];
            assert_eq!(compact_multi(&seg, &covered, &[u64::MAX; 2]), 1);
            assert!(
                cold_archive_span(&dir).unwrap().is_some(),
                "compact_multi archived the covered prefix"
            );

            // The combined snapshot is GONE while the journal stayed compacted.
            fs::remove_file(dir.join(MULTI_SNAP_NAME)).expect("remove combined snapshot");
            assert!(load_multi_snapshot(&dir).expect("ok").is_none());
            (key0, key1)
        };

        let recovery = recover_multi(&dir, &[0, 1], 2, None).expect("reconstructing reopen multi");
        assert!(!recovery.fresh);
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        assert!(
            engines[&0].instance(key0).is_some(),
            "partition 0 rebuilt from the cold archive, not rewound"
        );
        assert!(
            engines[&1].instance(key1).is_some(),
            "partition 1 rebuilt from the cold archive, not rewound"
        );
        assert_eq!(engines[&0].state().processes.len(), 1, "definitions kept");

        let _ = fs::remove_dir_all(&dir);
    }

    /// The tagged cold reader fails closed on a corrupt (non-numeric) write tag
    /// rather than silently treating the line as untagged and misrouting the
    /// event to its key partition — the cold archive is authoritative and never
    /// torn, so a malformed tag is fatal, not a fallback.
    #[test]
    fn parse_cold_file_tagged_rejects_non_numeric_tag() {
        let dir = temp_dir("cold-bad-tag");
        fs::create_dir_all(&dir).unwrap();
        let path = cold_name(&dir, 0, 1);
        let plaintext = b"xx\t{\"DeploymentCreated\":{\"deployment_key\":1}}\n".to_vec();
        fs::write(&path, deflate_all(&plaintext).unwrap()).unwrap();

        let err = parse_cold_file_tagged(&path, 2)
            .expect_err("a non-numeric write tag must be rejected, not defaulted");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Legacy headerless snapshots (bare `serde_json`, no envelope) still load,
    /// are treated as `format_version = 0`, and keep `covered_events` as the 2nd
    /// tuple element.
    #[test]
    fn legacy_headerless_snapshot_still_loads() {
        let dir = temp_dir("envelope-legacy");
        fs::create_dir_all(&dir).unwrap();
        let covered = 9;
        // Exactly the OLD on-disk format: bare compact JSON, no header line.
        let payload = PersistedSnapshot {
            base_id: None,
            covered_events: covered,
            engine: demo_snapshot(),
        };
        fs::write(
            snap_path(&dir, covered),
            serde_json::to_vec(&payload).unwrap(),
        )
        .unwrap();

        assert_eq!(
            peek_snapshot_format_version(&snap_path(&dir, covered)).unwrap(),
            Some(0),
            "headerless legacy file reads as format_version 0"
        );
        let (loaded, loaded_covered) = load_latest_snapshot(&dir)
            .expect("legacy load ok")
            .expect("present");
        assert_eq!(loaded_covered, covered);
        assert_eq!(loaded.state.processes.len(), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    /// The incarnation id is generated once per data dir and stays stable across
    /// successive snapshot writes (so a consumer can detect a reset/restore by a
    /// CHANGE in it).
    #[test]
    fn incarnation_is_stable_across_writes() {
        let dir = temp_dir("envelope-incarnation");
        fs::create_dir_all(&dir).unwrap();
        write_snapshot(&dir, demo_snapshot(), 1).unwrap();
        let first = parse_envelope(&fs::read(snap_path(&dir, 1)).unwrap())
            .unwrap()
            .0
            .incarnation;
        write_snapshot(&dir, demo_snapshot(), 2).unwrap();
        let second = parse_envelope(&fs::read(snap_path(&dir, 2)).unwrap())
            .unwrap()
            .0
            .incarnation;
        assert_eq!(first, second, "incarnation is stable for one data dir");
        assert_ne!(first, 0);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A corrupt/zero incarnation file must NOT be silently regenerated (which
    /// would spuriously mutate the durable identity and surface a false
    /// reset/restore to nano-workforce#622). It fails closed as `InvalidData`,
    /// leaving the on-disk file untouched. Only a genuinely *missing* file seeds
    /// a fresh incarnation.
    #[test]
    fn corrupt_incarnation_file_is_rejected_not_regenerated() {
        let dir = temp_dir("incarnation-corrupt");
        fs::create_dir_all(&dir).unwrap();

        // Non-numeric contents -> InvalidData, file left untouched.
        fs::write(dir.join(INCARNATION_NAME), b"not-a-number").unwrap();
        let err = read_or_init_incarnation(&dir).expect_err("non-numeric rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            fs::read_to_string(dir.join(INCARNATION_NAME)).unwrap(),
            "not-a-number",
            "corrupt file must not be overwritten"
        );

        // Reserved zero -> InvalidData.
        fs::write(dir.join(INCARNATION_NAME), b"0").unwrap();
        let err = read_or_init_incarnation(&dir).expect_err("zero rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // Genuinely missing -> seeds a fresh non-zero incarnation.
        fs::remove_file(dir.join(INCARNATION_NAME)).unwrap();
        let v = read_or_init_incarnation(&dir).expect("missing file seeds fresh id");
        assert_ne!(v, 0);
        // And is now stable.
        assert_eq!(read_or_init_incarnation(&dir).unwrap(), v);

        let _ = fs::remove_dir_all(&dir);
    }

    /// The multi-partition combined snapshot round-trips through the same
    /// envelope, and a future header version is likewise a fatal mismatch.
    #[test]
    fn multi_envelope_round_trips_and_rejects_future_version() {
        let dir = temp_dir("envelope-multi");
        fs::create_dir_all(&dir).unwrap();
        write_multi_snapshot(&dir, vec![(0, 4, demo_snapshot()), (1, 6, demo_snapshot())])
            .expect("write multi");

        let map = load_multi_snapshot(&dir)
            .expect("load ok")
            .expect("present");
        assert_eq!(map.len(), 2);
        assert_eq!(map.get(&0).unwrap().0, 4);
        assert_eq!(map.get(&1).unwrap().0, 6);
        assert_eq!(
            peek_snapshot_format_version(&dir.join(MULTI_SNAP_NAME)).unwrap(),
            Some(PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION)
        );

        // Overwrite with a future-version header + valid payload.
        let header = SnapshotHeader {
            format_version: SNAPSHOT_FORMAT_VERSION + 1,
            incarnation: 1,
            engine_fingerprint: "future".into(),
        };
        let payload = MultiPersistedSnapshot {
            entries: vec![MultiSnapshotEntry {
                base_id: None,
                partition: 0,
                covered: 4,
                engine: demo_snapshot(),
            }],
        };
        let mut file = serde_json::to_vec(&header).unwrap();
        file.push(b'\n');
        file.extend_from_slice(&serde_json::to_vec(&payload).unwrap());
        fs::write(dir.join(MULTI_SNAP_NAME), &file).unwrap();

        let err = load_multi_snapshot(&dir).expect_err("mismatch is fatal");
        assert!(matches!(
            typed_err(&err),
            SnapshotLoadError::FormatMismatch { .. }
        ));

        let _ = fs::remove_dir_all(&dir);
    }

    /// A legacy headerless combined snapshot still loads as `format_version = 0`.
    #[test]
    fn legacy_headerless_multi_snapshot_still_loads() {
        let dir = temp_dir("envelope-multi-legacy");
        fs::create_dir_all(&dir).unwrap();
        let payload = MultiPersistedSnapshot {
            entries: vec![MultiSnapshotEntry {
                base_id: None,
                partition: 2,
                covered: 8,
                engine: demo_snapshot(),
            }],
        };
        fs::write(
            dir.join(MULTI_SNAP_NAME),
            serde_json::to_vec(&payload).unwrap(),
        )
        .unwrap();

        let map = load_multi_snapshot(&dir)
            .expect("legacy multi load ok")
            .expect("present");
        assert_eq!(map.get(&2).unwrap().0, 8);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A journal whose records all name known variants replays cleanly through
    /// the typed decode path (regression floor for the tests below).
    #[test]
    fn read_segment_events_decodes_a_valid_plaintext_journal() {
        let dir = temp_dir("valid-journal");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("seg.jsonl");
        fs::write(
            &path,
            "{\"DeploymentCreated\":{\"deployment_key\":1}}\n\
             {\"ProcessInstanceCompleted\":{\"instance_key\":2}}\n",
        )
        .unwrap();

        let events = read_segment_events(&path).expect("valid journal reads");
        assert_eq!(events.len(), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    /// An unknown/removed event variant in a journal must surface as the typed,
    /// downcastable [`EventDecodeError::UnknownVariant`] on read — NOT a silent
    /// skip and NOT an anonymous error — so #1071's replay-migrator (or the
    /// fail-closed path, #1066) can branch on it. This is the storage-boundary
    /// half of L4 (#1070); the engine-core `golden_replay` tests cover the
    /// decoder itself.
    ///
    /// Critically, the unknown record is placed as the **last** content line to
    /// prove it is fatal even where a genuinely torn (truncated) tail would be
    /// tolerated: a complete, well-formed unknown frame is never a torn write.
    #[test]
    fn read_segment_events_rejects_unknown_variant_as_typed_error() {
        let dir = temp_dir("unknown-variant");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("seg.jsonl");
        fs::write(
            &path,
            "{\"DeploymentCreated\":{\"deployment_key\":1}}\n\
             {\"NoSuchEventFromTheFuture\":{\"instance_key\":9}}\n",
        )
        .unwrap();

        let err = read_segment_events(&path).expect_err("unknown variant must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let decode_err = err
            .get_ref()
            .and_then(|e| e.downcast_ref::<EventDecodeError>())
            .expect("error downcasts to the typed EventDecodeError");
        match decode_err {
            EventDecodeError::UnknownVariant { variant, .. } => {
                assert_eq!(variant, "NoSuchEventFromTheFuture")
            }
            other => panic!("expected UnknownVariant, got {other:?}"),
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// Regression (review finding): an unknown-variant record wrapped in the
    /// #1556 envelope AND carrying invalid envelope metadata (an unrecognised
    /// extra field) must still fail closed as the typed
    /// [`EventDecodeError::UnknownVariant`] — NOT surface as `Malformed`, which
    /// the active-tail reader would tolerate as a torn write and DROP (#1065
    /// class). The decoder decodes the inner event before validating the
    /// envelope metadata precisely so this combination cannot be misclassified.
    /// The unknown record is the LAST line, where a genuinely torn tail would
    /// be dropped — proving the fail-closed rejection is not torn-tail luck.
    #[test]
    fn read_segment_events_rejects_unknown_variant_envelope_with_extra_field() {
        let dir = temp_dir("unknown-variant-envelope-extra");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("seg.jsonl");
        fs::write(
            &path,
            "{\"DeploymentCreated\":{\"deployment_key\":1}}\n\
             {\"event\":{\"NoSuchEventFromTheFuture\":{\"instance_key\":9}},\"operation_reference\":9,\"extra\":1}\n",
        )
        .unwrap();

        let err = read_segment_events(&path)
            .expect_err("an unknown variant must fail closed even with invalid envelope metadata");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let decode_err = err
            .get_ref()
            .and_then(|e| e.downcast_ref::<EventDecodeError>())
            .expect("error downcasts to the typed EventDecodeError");
        match decode_err {
            EventDecodeError::UnknownVariant { variant, .. } => {
                assert_eq!(variant, "NoSuchEventFromTheFuture")
            }
            other => panic!("expected UnknownVariant (not Malformed/torn-drop), got {other:?}"),
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// The tagged multi-partition reader applies the same discipline: an unknown
    /// variant (here on a `<partition>\t<json>` line) is a typed rejection, not a
    /// dropped record.
    fn cluster_var_created_json(name: &str) -> String {
        serde_json::to_string(&Event::ClusterVariableCreated {
            tenant_id: None,
            name: name.to_string(),
            value: nanobpmn_engine_core::Value::Int(1),
            kind: Default::default(),
            metadata: Default::default(),
            distributed: false,
            revision: 0,
        })
        .unwrap()
    }

    fn is_unattributed_cluster_variable(err: &io::Error) -> bool {
        err.get_ref()
            .and_then(|e| e.downcast_ref::<UnattributedClusterVariableError>())
            .is_some()
    }

    /// PR #1670 review (#1657, ADR 0066): an UNTAGGED cluster-variable record
    /// in a multi-partition journal has no producing partition, so segmented
    /// recovery must fail closed with the typed error — never broadcast it into
    /// partitions whose fan-out copy may never have committed.
    #[test]
    fn segmented_recovery_fails_closed_on_untagged_cluster_variable() {
        let dir = temp_dir("untagged-cluster-vars");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join(ACTIVE_NAME),
            format!("{}\n", cluster_var_created_json("legacy")),
        )
        .unwrap();
        let err = recover_multi(&dir, &[0, 1, 2], 3, None)
            .err()
            .expect("an unattributable cluster-variable record must fail closed");
        assert!(is_unattributed_cluster_variable(&err), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }

    /// The same guard covers the cold archive reader.
    #[test]
    fn parse_cold_file_tagged_fails_closed_on_untagged_cluster_variable() {
        let dir = temp_dir("cold-untagged-cluster-var");
        fs::create_dir_all(&dir).unwrap();
        let path = cold_name(&dir, 0, 1);
        let plaintext = format!("{}\n", cluster_var_created_json("legacy"));
        fs::write(&path, deflate_all(plaintext.as_bytes()).unwrap()).unwrap();
        let err = parse_cold_file_tagged(&path, 2).expect_err("must fail closed");
        assert!(is_unattributed_cluster_variable(&err), "{err}");
        // Single-partition: every record is attributable to partition 0.
        let ok = parse_cold_file_tagged(&path, 1).expect("single-partition is attributable");
        assert_eq!(ok.len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Unaffected paths: a TAGGED cluster-variable record stays routed by its
    /// write tag, and a single-partition journal recovers untagged records.
    #[test]
    fn tagged_and_single_partition_cluster_variables_still_recover() {
        let dir = temp_dir("tagged-cluster-vars");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join(ACTIVE_NAME),
            format!(
                "0\t{}\n2\t{}\n",
                cluster_var_created_json("a"),
                cluster_var_created_json("a")
            ),
        )
        .unwrap();
        let recovery = recover_multi(&dir, &[0, 1, 2], 3, None).expect("recover");
        for (p, engine) in &recovery.engines {
            assert_eq!(
                engine.cluster_variables().get(None, "a").is_some(),
                *p != 1,
                "tagged record routed by its write tag (p={p})"
            );
        }
        let _ = fs::remove_dir_all(&dir);

        let dir = temp_dir("single-untagged-cluster-var");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join(ACTIVE_NAME),
            format!("{}\n", cluster_var_created_json("solo")),
        )
        .unwrap();
        let recovery = recover_multi(&dir, &[0], 1, None).expect("single-partition recovers");
        for (_, engine) in &recovery.engines {
            assert!(engine.cluster_variables().get(None, "solo").is_some());
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_segment_events_tagged_rejects_unknown_variant() {
        let dir = temp_dir("unknown-variant-tagged");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("seg.jsonl");
        fs::write(
            &path,
            "0\t{\"DeploymentCreated\":{\"deployment_key\":1}}\n\
             0\t{\"RetiredLegacyEvent\":{\"instance_key\":9}}\n",
        )
        .unwrap();

        let err =
            read_segment_events_tagged(&path, 1).expect_err("unknown variant must be rejected");
        let decode_err = err
            .get_ref()
            .and_then(|e| e.downcast_ref::<EventDecodeError>())
            .expect("error downcasts to EventDecodeError");
        assert!(matches!(
            decode_err,
            EventDecodeError::UnknownVariant { .. }
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    // ------------------------------------------------------------------------
    // Formal-spec conformance anchor (#1229).
    //
    // These tests anchor the TLA+ model `formal/tla/snapshot/SnapshotReplay.tla`
    // to the real recovery+migration path in THIS module, so the spec cannot
    // silently drift from the implementation it claims to model. The spec models
    // recovery as a pure function `RecoverOutcome` of the durable on-disk world
    // and model-checks two safety invariants:
    //
    //   * NoSilentRewind (#1065) — whenever recovery SUCCEEDS it reconstructs the
    //     FULL `[0, total_events)` history; it never silently rebuilds a
    //     strictly-older (shorter) prefix (here: never loses a prior instance and
    //     never rewinds the key generator).
    //   * FailClosed (#1066) — when the full history genuinely cannot be
    //     reconstructed (a pruned gap, or an unreadable / `UnknownVariant` frame
    //     in a source it must read), recovery REJECTS with a typed error rather
    //     than silently proceeding on a partial history.
    //
    // Every scenario below is one durable-world class the spec's `RecoverOutcome`
    // maps to either `Rebuilt(total)` (Expect::ReconstructsFull) or `Reject`
    // (Expect::Rejects). The `assert_recovery` helper enforces exactly the two
    // invariants above against the real `Journal::open_segmented` → `recover`
    // path. This mirrors the engine-core trace-validation pattern (#1226) for the
    // storage subsystem, which that pattern does not cover.
    mod snapshot_replay_conformance {
        use std::{fs, io, path::Path};

        use nanobpmn_engine_core::{Command, local_of};

        use super::super::{cold_archive_span, deflate_all, list_cold, prune_cold_archive};
        use super::{bump_snapshot_to_future, compacted_dir_with_two_instances, snapshot_file};
        use crate::journal::Journal;

        /// The terminal outcome the spec's `RecoverOutcome` predicts for a world.
        enum Expect {
            /// `Rebuilt(total)` — the full history is reconstructed (NoSilentRewind).
            ReconstructsFull,
            /// `Reject` — recovery fails closed with a typed error (FailClosed).
            Rejects,
        }

        /// Runs the REAL recovery path over `dir` and asserts the SnapshotReplay
        /// spec's two safety invariants for the declared expected outcome.
        fn assert_recovery(dir: &Path, priors: &[u64], expect: Expect) {
            match Journal::open_segmented(dir) {
                Ok((mut journal, recovery)) => {
                    assert!(
                        matches!(expect, Expect::ReconstructsFull),
                        "FailClosed violated: recovery silently proceeded on a world the spec \
                         rejects (dir {})",
                        dir.display()
                    );
                    assert!(
                        !recovery.fresh,
                        "recovered durable state must not read as fresh"
                    );
                    // NoSilentRewind: every prior instance survives (no strictly-older history).
                    for &key in priors {
                        assert!(
                            journal.instance(key).is_some(),
                            "NoSilentRewind violated: recovery lost prior instance {key}"
                        );
                    }
                    // NoSilentRewind covers non-instance durable state too: the
                    // deployed process definition (a `DeploymentCreated`/process
                    // record, not an instance row) must survive recovery, so a
                    // regression that drops non-instance history is caught here and
                    // not only by the instance checks above.
                    assert!(
                        !journal.state().processes.is_empty(),
                        "NoSilentRewind violated: recovery lost the deployed process \
                         definition (dir {})",
                        dir.display()
                    );
                    // NoSilentRewind: the key generator is not rewound — a fresh instance
                    // advances strictly past every prior key.
                    let events = journal
                        .apply_synced(Command::create_instance("demo"))
                        .expect("post-recovery instance creation");
                    let fresh = events
                        .iter()
                        .find_map(|e| e.instance_key())
                        .expect("a created instance has a key");
                    let max_prior = priors.iter().map(|&k| local_of(k)).max().unwrap_or(0);
                    assert!(
                        local_of(fresh) > max_prior,
                        "NoSilentRewind violated: key generator rewound (fresh {} <= max prior {})",
                        local_of(fresh),
                        max_prior
                    );
                }
                Err(e) => {
                    assert!(
                        matches!(expect, Expect::Rejects),
                        "recovery rejected a world the spec reconstructs (dir {}): {e}",
                        dir.display()
                    );
                    // FailClosed is a typed, loud reject — never a silent success/rewind.
                    assert_eq!(
                        e.kind(),
                        io::ErrorKind::InvalidData,
                        "fail-closed recovery must surface a typed InvalidData reject: {e}"
                    );
                }
            }
        }

        /// The cold-archive end (== compaction floor == snapshot `covered`) of a
        /// `compacted_dir_with_two_instances` world.
        fn covered(dir: &Path) -> u64 {
            cold_archive_span(dir)
                .expect("list cold archive")
                .expect("a compacted world has a cold archive")
                .1
        }

        /// Spec world: readable, non-stale snapshot present (`SnapReadable`).
        /// `RecoverOutcome = Rebuilt(total)` via snapshot base + hot tail.
        #[test]
        fn readable_snapshot_reconstructs_full() {
            let (dir, key1, key2) = compacted_dir_with_two_instances("conf-readable");
            assert_recovery(&dir, &[key1, key2], Expect::ReconstructsFull);
            let _ = fs::remove_dir_all(&dir);
        }

        /// Spec world: snapshot present but unreadable (a newer/incompatible
        /// `format_version`), cold prefix meets the floor and decodes. The
        /// migrator replays cold + hot: `RecoverOutcome = Rebuilt(total)` (#1071).
        #[test]
        fn unreadable_snapshot_migrates_from_cold() {
            let (dir, key1, key2) = compacted_dir_with_two_instances("conf-migrate");
            bump_snapshot_to_future(&dir, covered(&dir));
            assert_recovery(&dir, &[key1, key2], Expect::ReconstructsFull);
            let _ = fs::remove_dir_all(&dir);
        }

        /// Spec world: no snapshot (`~snapPresent`), floor > 0, cold prefix meets
        /// the floor. The migrator reconstructs from cold + hot:
        /// `RecoverOutcome = Rebuilt(total)`.
        #[test]
        fn lost_snapshot_reconstructs_from_cold() {
            let (dir, key1, key2) = compacted_dir_with_two_instances("conf-lost-snap");
            fs::remove_file(snapshot_file(&dir)).expect("drop the snapshot");
            assert_recovery(&dir, &[key1, key2], Expect::ReconstructsFull);
            let _ = fs::remove_dir_all(&dir);
        }

        /// Spec world: no snapshot AND the cold prefix pruned below the floor
        /// (`coldEnd < firstIndex`) — a genuine gap in `[0, total)`.
        /// `RecoverOutcome = Reject` (FailClosed, #1066).
        #[test]
        fn pruned_gap_no_snapshot_rejects() {
            let (dir, _key1, _key2) = compacted_dir_with_two_instances("conf-gap-nosnap");
            let c = covered(&dir);
            fs::remove_file(snapshot_file(&dir)).expect("drop the snapshot");
            assert_eq!(
                prune_cold_archive(&dir, c),
                1,
                "the cold prefix is pruned away"
            );
            assert!(
                cold_archive_span(&dir).unwrap().is_none(),
                "the gap is real"
            );
            assert_recovery(&dir, &[], Expect::Rejects);
            let _ = fs::remove_dir_all(&dir);
        }

        /// Spec world: snapshot unreadable AND the cold prefix pruned below the
        /// floor — the compacted prefix survives only inside the unreadable
        /// snapshot. `RecoverOutcome = Reject` (FailClosed, #1066).
        #[test]
        fn pruned_gap_unreadable_snapshot_rejects() {
            let (dir, _key1, _key2) = compacted_dir_with_two_instances("conf-gap-badsnap");
            let c = covered(&dir);
            assert_eq!(
                prune_cold_archive(&dir, c),
                1,
                "the cold prefix is pruned away"
            );
            bump_snapshot_to_future(&dir, c);
            assert_recovery(&dir, &[], Expect::Rejects);
            let _ = fs::remove_dir_all(&dir);
        }

        /// Spec world: snapshot unreadable, cold prefix meets the floor but no
        /// longer decodes (an `UnknownVariant` frame — the #1070 discipline was
        /// violated). The migrator replay hits the undecodable frame:
        /// `RecoverOutcome = Reject` (FailClosed, #1066/#1070).
        #[test]
        fn unreadable_cold_frame_rejects() {
            let (dir, _key1, _key2) = compacted_dir_with_two_instances("conf-badframe");
            let c = covered(&dir);
            // Corrupt the cold contents to an unknown event variant while keeping
            // the file's [0, covered) range name (so the contiguity check passes
            // and the replay is attempted, then hits the undecodable frame).
            let (_, _, cold_path) = list_cold(&dir).unwrap().into_iter().next().unwrap();
            let bad = deflate_all(b"{\"NosuchEvent\":{}}\n").unwrap();
            fs::write(&cold_path, &bad).unwrap();
            bump_snapshot_to_future(&dir, c);
            assert_recovery(&dir, &[], Expect::Rejects);
            let _ = fs::remove_dir_all(&dir);
        }

        /// Spec world: a readable snapshot that sits BELOW the compaction floor
        /// (`SnapStale` — `snapCovered < firstIndex`). Trusting it would drop the
        /// compacted window and rewind the key generator, so recovery rejects
        /// loud: `RecoverOutcome = Reject` (FailClosed, #1065).
        #[test]
        fn stale_snapshot_below_floor_rejects() {
            let (dir, _key1, _key2) = compacted_dir_with_two_instances("conf-stale");
            // Rewrite the surviving snapshot so it still deserializes but reports a
            // `covered_events` below the compaction floor (0 < first_index). At v3
            // the covered count lives in the streaming control frame — the
            // stale-floor guard, not a decode failure, is what rejects it.
            let path = snapshot_file(&dir);
            super::super::rewrite_streaming_covered_events(&path, 0);
            assert_recovery(&dir, &[], Expect::Rejects);
            let _ = fs::remove_dir_all(&dir);
        }

        /// Spec world: the snapshot + cold prefix are intact, but the SURVIVING
        /// ACTIVE (hot-tail) segment carries a complete, well-formed frame naming
        /// an event this build cannot decode (`DamageHotFrame` → `HotReadable` is
        /// false). A complete unknown frame is never a torn write, so the hot tail
        /// cannot be replayed and recovery must fail closed rather than silently
        /// dropping it: `RecoverOutcome = Reject` (FailClosed, #1066/#1070/#1065).
        /// This is the hot-segment analogue of `unreadable_cold_frame_rejects`.
        #[test]
        fn damaged_hot_segment_rejects() {
            use super::super::ACTIVE_NAME;
            let (dir, _key1, _key2) = compacted_dir_with_two_instances("conf-hotdamage");
            // Overwrite the surviving active segment (the hot tail past the
            // snapshot) with a complete unknown-variant frame.
            fs::write(dir.join(ACTIVE_NAME), "{\"NosuchHotEvent\":{}}\n").unwrap();
            assert_recovery(&dir, &[], Expect::Rejects);
            let _ = fs::remove_dir_all(&dir);
        }

        /// Builds a compacted TWO-partition world for the `recover_multi` path:
        /// two partitions share one segmented WAL, each owns one instance, a
        /// combined snapshot subsumes the sealed prefix, and that prefix is
        /// compacted off disk. Returns the dir + each partition's instance key.
        /// The multi-partition mirror of `compacted_dir_with_two_instances`.
        fn compacted_multi_dir(tag: &str) -> (std::path::PathBuf, u64, u64) {
            use std::sync::{Arc, atomic::AtomicU64};

            use nanobpmn_engine_core::{Engine, partition_of};

            use super::super::{compact_multi, write_multi_snapshot};
            use super::{demo, temp_dir};
            use crate::journal::{ExportBatch, Journal, SharedWriter};

            let dir = temp_dir(tag);
            // Keep the exporter receiver alive so shared writes have a wired cell.
            let (tx, _rx) = std::sync::mpsc::channel::<ExportBatch>();
            let (key0, key1) = {
                let (writer, recovery) =
                    SharedWriter::open_segmented(&dir, &[0, 1], 2, None).expect("open multi");
                let seg = Arc::clone(&recovery.shared);
                let mut engines: std::collections::BTreeMap<u64, Engine> =
                    recovery.engines.into_iter().collect();
                let mut j0 =
                    Journal::from_engine_shared(0, engines.remove(&0).unwrap(), true, &writer);
                let mut j1 =
                    Journal::from_engine_shared(1, engines.remove(&1).unwrap(), true, &writer);
                j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
                j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));

                let deploy_events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
                j1.install_deployment(&deploy_events).unwrap();
                let e0 = j0.apply_synced(Command::create_instance("demo")).unwrap();
                let key0 = e0.iter().find_map(|e| e.instance_key()).unwrap();
                let e1 = j1.apply_synced(Command::create_instance("demo")).unwrap();
                let key1 = e1.iter().find_map(|e| e.instance_key()).unwrap();
                assert_eq!(partition_of(key1), 1);

                let (snap0, covered0) = j0.snapshot_and_rotate().expect("snapshot p0");
                let (snap1, covered1) = j1.snapshot_and_rotate().expect("snapshot p1");
                write_multi_snapshot(&dir, vec![(0, covered0, snap0), (1, covered1, snap1)])
                    .expect("write combined snapshot");
                assert_eq!(
                    compact_multi(&seg, &[covered0, covered1], &[u64::MAX; 2]),
                    1,
                    "the sealed prefix is compacted for both partitions"
                );
                (key0, key1)
            };
            (dir, key0, key1)
        }

        /// Multi-partition NoSilentRewind: two partitions share one segmented WAL,
        /// the combined snapshot subsumes the compacted sealed prefix, and
        /// `recover_multi` reconstructs EVERY owned partition's full state
        /// (instance rows + the deployed definition) — never a strictly-older
        /// per-partition history. This anchors the spec's NoSilentRewind invariant
        /// to the `recover_multi` migration path, which the single-partition
        /// scenarios above do not exercise.
        #[test]
        fn multi_partition_reconstructs_full() {
            use nanobpmn_engine_core::Engine;

            use super::super::recover_multi;

            let (dir, key0, key1) = compacted_multi_dir("conf-multi-full");
            let recovery = recover_multi(&dir, &[0, 1], 2, None).expect("recover multi");
            assert!(
                !recovery.fresh,
                "recovered multi state must not read as fresh"
            );
            let engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            assert!(
                engines[&0].instance(key0).is_some(),
                "NoSilentRewind violated: partition 0 lost its instance {key0}"
            );
            assert!(
                engines[&1].instance(key1).is_some(),
                "NoSilentRewind violated: partition 1 lost its instance {key1}"
            );
            assert!(
                !engines[&0].state().processes.is_empty(),
                "NoSilentRewind violated: partition 0 lost the deployed definition"
            );
            let _ = fs::remove_dir_all(&dir);
        }

        /// Multi-partition FailClosed: the combined snapshot loads but is stale for
        /// one owned partition (`covered < pp_base[p]`), so trusting it would
        /// replay only that shard's surviving tail across the compacted gap and
        /// rewind its key generator (#1065). `recover_multi` must reject loud:
        /// `RecoverOutcome = Reject` (FailClosed). Anchors FailClosed to the
        /// multi-partition path.
        #[test]
        fn multi_partition_stale_partition_snapshot_rejects() {
            use super::super::{MULTI_SNAP_NAME, recover_multi};

            let (dir, _key0, _key1) = compacted_multi_dir("conf-multi-stale");
            // Rewrite partition 1's control frame so its `covered` sits below the
            // compaction floor while the snapshot still parses — the per-partition
            // stale-floor guard (not a decode failure) must reject.
            super::super::rewrite_multi_streaming_covered(&dir.join(MULTI_SNAP_NAME), 1, 0);

            let err = recover_multi(&dir, &[0, 1], 2, None)
                .err()
                .expect("recovery must refuse a stale partition snapshot, not rewind");
            assert_eq!(
                err.kind(),
                io::ErrorKind::InvalidData,
                "fail-closed multi recovery must surface a typed InvalidData reject: {err}"
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// Epic #1357 failure-injection guard: a poisoned `sealed` mutex must be
    /// RECOVERED (the guard is taken from the poison) on the compaction paths —
    /// never a panic. The list is only mutated under the lock, so a poisoned
    /// guard still observes a consistent list.
    #[test]
    fn poisoned_sealed_lock_is_recovered_not_panicked() {
        let dir = temp_dir("sealed-poison");
        let shared = SegShared::legacy(dir.join(ACTIVE_NAME));

        // Poison the mutex: panic while holding the guard.
        let sealed = &shared.sealed;
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = sealed.lock().unwrap();
            panic!("deliberate poison for the recovery test");
        }));
        std::panic::set_hook(prev);
        assert!(poisoned.is_err(), "the poisoning panic must propagate");
        assert!(
            shared.sealed.lock().is_err(),
            "the mutex is now poisoned (test precondition)"
        );

        // Both compaction entry points must still work (empty list → no-op).
        assert_eq!(compact(&shared, u64::MAX), 0);
        assert_eq!(compact_multi(&shared, &[u64::MAX], &[u64::MAX]), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: an INCOMPLETE physical record (torn frame header, checksum,
    /// body, or an unterminated plaintext line) at the end of a SEALED segment
    /// is lost fsynced history. Every strict reader — single-partition
    /// recovery, the tagged multi-partition layout, and cold-archive decoding
    /// — must reject it, while the ACTIVE-segment readers keep dropping it as
    /// a crash mid-append.
    #[test]
    fn sealed_segment_readers_reject_every_incomplete_record_shape() {
        let dir = temp_dir("sealed-incomplete");
        fs::create_dir_all(&dir).unwrap();
        let durable = b"0\t{}\n".to_vec();
        let frame = frame_atomic(b"0\t{}\n", 1, false).unwrap();
        let header_len = FRAME_HEADER_LEN;
        let shapes: Vec<(&str, Vec<u8>)> = vec![
            ("torn frame header", frame[..header_len - 1].to_vec()),
            ("torn frame checksum", frame[..header_len + 2].to_vec()),
            ("torn frame body", frame[..frame.len() - 1].to_vec()),
            ("unterminated line", b"0\t{\"x\"".to_vec()),
        ];
        for (name, tail) in shapes {
            let mut file = durable.clone();
            file.extend_from_slice(&tail);
            let path = dir.join("seg.jsonl");
            fs::write(&path, &file).unwrap();
            assert!(
                decode_segment_bytes(&path, TailPolicy::Strict).is_err(),
                "archive decode must reject a sealed {name}"
            );
            assert_eq!(
                decode_segment_bytes(&path, TailPolicy::DropTorn).unwrap(),
                durable,
                "active decode drops a torn {name}"
            );
            let strict = read_segment_with(&path, TailPolicy::Strict, |_| Ok(()));
            assert!(
                strict.is_err(),
                "strict recovery must reject a sealed {name}"
            );
            assert!(
                read_segment_events_tagged_with(&path, 1, TailPolicy::Strict).is_err(),
                "tagged strict recovery must reject a sealed {name}"
            );
            let (_, end) = read_segment_with(&path, TailPolicy::DropTorn, |_| Ok(())).unwrap();
            assert_eq!(
                end,
                durable.len() as u64,
                "active recovery keeps the prefix ({name})"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: an atomic Raft-entry frame round-trips, is dropped WHOLE when
    /// torn at any byte, and an oversized entry is refused (never split).
    #[test]
    fn atomic_frame_round_trips_drops_whole_when_torn_and_is_capped() {
        let dir = temp_dir("atomic-frame");
        fs::create_dir_all(&dir).unwrap();
        let durable = b"{\"a\":1}\n".to_vec();
        let entry = b"{\"b\":2}\n{\"c\":3}\n".to_vec();
        let frame = frame_atomic(&entry, 2, false).unwrap();
        assert_eq!(frame[0], FRAME_MAGIC);
        assert_eq!(frame[1], CODEC_RAW_CRC);
        let path = dir.join("j.jsonl");
        let mut file = durable.clone();
        file.extend_from_slice(&frame);
        fs::write(&path, &file).unwrap();
        let mut whole = durable.clone();
        whole.extend_from_slice(&entry);
        assert_eq!(
            decode_segment_bytes(&path, TailPolicy::DropTorn).unwrap(),
            whole
        );
        for cut in 1..frame.len() {
            fs::write(&path, &file[..file.len() - cut]).unwrap();
            assert_eq!(
                decode_segment_bytes(&path, TailPolicy::DropTorn).unwrap(),
                durable,
                "a frame torn {cut} byte(s) short is dropped whole"
            );
        }
        let err = frame_atomic_capped(&entry, 2, false, entry.len() - 1).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(frame_atomic_capped(&entry, 2, false, entry.len()).is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    /// Journals one digest-bearing Raft entry (#1664) the way the state
    /// machine does: the command events, then the entry's chain digest in the
    /// `RaftEntryApplied` record of the same frame.
    fn digest_entry(journal: &mut crate::journal::Journal, index: u64, cmd: Command) {
        journal.begin_raft_entry();
        // Not `apply_synced`: it writes past the entry's buffer, so the digest
        // would cover no event.
        let (events, commit) = journal.apply_command_at(cmd, 0).unwrap();
        commit.blocking_wait();
        let digest = journal.raft_entry_digest(index, false);
        assert_eq!(digest.events, events.len() as u64);
        assert_ne!(
            digest.events, 0,
            "the digest must cover the command's events"
        );
        let state = serde_json::json!({ "digest": digest }).to_string();
        let (_, commit) = journal.commit_raft_entry(index, state).unwrap();
        commit.blocking_wait();
    }

    /// ADR 0066 slice 5 (#1664): replaying a journal re-derives the chain
    /// digests it recorded — a faithful journal recovers (from scratch and
    /// from a snapshot + tail), while a journal whose events no longer
    /// reproduce a recorded digest fails CLOSED (typed `InvalidData`) instead
    /// of booting a replica on state that disagrees with its own record.
    #[test]
    fn replay_verifies_recorded_chain_digests_and_a_tampered_journal_fails_closed() {
        // Faithful: three entries, recover from scratch.
        let dir = temp_dir("digest-ok");
        {
            let (mut journal, _r) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            digest_entry(&mut journal, 1, Command::DeployProcess(demo()));
            digest_entry(&mut journal, 2, Command::create_instance("demo"));
            digest_entry(&mut journal, 3, Command::create_instance("demo"));
        }
        recover(&dir).expect("a faithful journal replays and verifies");
        // Snapshot + tail: the tail continues from the snapshot base's chain.
        {
            let (mut journal, _r) = crate::journal::Journal::open_segmented(&dir).expect("reopen");
            let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
            write_snapshot(&dir, snap, covered).expect("write snapshot");
            digest_entry(&mut journal, 4, Command::create_instance("demo"));
        }
        recover(&dir).expect("snapshot + tail verifies against the base's chain");
        let _ = fs::remove_dir_all(&dir);

        // Tampered: the journal records a chain its events do not reproduce
        // (the replica's live chain was perturbed between entries — the
        // test-only stand-in for altered journal bytes or a changed fold).
        let dir = temp_dir("digest-tampered");
        {
            let (mut journal, _r) =
                crate::journal::Journal::open_segmented(&dir).expect("open segmented");
            digest_entry(&mut journal, 1, Command::DeployProcess(demo()));
            journal.perturb_chain_for_test();
            digest_entry(&mut journal, 2, Command::create_instance("demo"));
        }
        match recover(&dir) {
            Err(e) => {
                assert_eq!(e.kind(), io::ErrorKind::InvalidData);
                assert!(e.to_string().contains("index 2"), "names the entry: {e}");
            }
            Ok(_) => panic!("a tampered journal must fail closed"),
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// A process whose ad-hoc sub-process holds a compensable tool.
    fn adhoc_compensation() -> nanobpmn_engine_core::ProcessDefinition {
        let def = nanobpmn_engine_core::bpmn::parse_bpmn(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
              <bpmn:process id="comp">
                <bpmn:startEvent id="s" />
                <bpmn:adHocSubProcess id="host">
                  <bpmn:extensionElements><zeebe:adHoc activeElementsCollection='=["a"]' /></bpmn:extensionElements>
                  <bpmn:serviceTask id="a"><bpmn:extensionElements><zeebe:taskDefinition type="a" /></bpmn:extensionElements></bpmn:serviceTask>
                  <bpmn:boundaryEvent id="a-comp" attachedToRef="a"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
                  <bpmn:serviceTask id="undo" isForCompensation="true"><bpmn:extensionElements><zeebe:taskDefinition type="undo" /></bpmn:extensionElements></bpmn:serviceTask>
                  <bpmn:association id="assoc" sourceRef="a-comp" targetRef="undo" />
                </bpmn:adHocSubProcess>
                <bpmn:endEvent id="e" />
                <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="host" />
                <bpmn:sequenceFlow id="f2" sourceRef="host" targetRef="e" />
              </bpmn:process>
            </bpmn:definitions>"#,
        )
        .unwrap()
        .remove(0);
        assert!(def.adhoc[0].compensation);
        def
    }

    /// Rewrites a stored `ProcessDeployed` line of [`adhoc_compensation`] to
    /// the plain form `main` builds wrote between
    /// <https://github.com/nanobpm/nano-bpm/pull/4731> and
    /// <https://github.com/nanobpm/nano-bpm/pull/4813>: no fence around
    /// `impl_type`, and `compensation` as the container's last field.
    fn plain_compensation_form(line: &str) -> String {
        let mut plain = line.to_owned();
        for (fenced, unfenced) in [
            (
                r#""impl_type":{"Compensating":"BpmnTask"}"#,
                r#""impl_type":"BpmnTask""#,
            ),
            (
                r#""inner_flows":[]"#,
                r#""inner_flows":[],"compensation":true"#,
            ),
        ] {
            assert_eq!(plain.matches(fenced).count(), 1, "{fenced} in {plain}");
            plain = plain.replace(fenced, unfenced);
        }
        plain
    }

    /// Rewrites the active segment of `dir` as a build that stored each
    /// `ProcessDeployed` line as `form(line)` would have written it: every
    /// entry's digest covers those bytes, continuing from `chain`. Returns the
    /// chain recorded for each entry before and after the rewrite.
    fn rewrite_deployments(
        dir: &Path,
        mut chain: Option<crate::digest::ChainDigest>,
        form: impl Fn(&str) -> String,
    ) -> Vec<(crate::digest::ChainDigest, crate::digest::ChainDigest)> {
        let path = dir.join(ACTIVE_NAME);
        let stored = decode_segment_bytes(&path, TailPolicy::Strict).unwrap();
        let (mut file, mut chains, mut lines) = (Vec::new(), Vec::new(), Vec::new());
        for line in std::str::from_utf8(&stored).unwrap().lines() {
            let Event::RaftEntryApplied {
                index,
                raft_state,
                start_dispatch_rr,
                at_ms,
            } = nanobpmn_engine_core::decode_event_json(line).unwrap()
            else {
                lines.push(if line.starts_with(r#"{"ProcessDeployed":"#) {
                    form(line)
                } else {
                    line.to_owned()
                });
                continue;
            };
            let mut digest = crate::digest::entry_digest_of(&raft_state).unwrap();
            assert_eq!(digest.events, lines.len() as u64);
            let before = digest.chain;
            digest.chain = chain
                .unwrap_or_else(|| crate::digest::ChainDigest::genesis(index))
                .fold_lines(index, start_dispatch_rr, &lines);
            chain = Some(digest.chain);
            chains.push((before, digest.chain));
            let record = Event::RaftEntryApplied {
                index,
                raft_state: serde_json::json!({ "digest": digest }).to_string(),
                start_dispatch_rr,
                at_ms,
            };
            lines.push(serde_json::to_string(&record).unwrap());
            let payload = lines.join("\n") + "\n";
            file.extend(frame_atomic(payload.as_bytes(), lines.len() as u64, false).unwrap());
            lines.clear();
        }
        assert!(lines.is_empty(), "every event belongs to an entry");
        fs::write(&path, file).unwrap();
        chains
    }

    /// #4822: the chain digest covers the STORED form of an event. A journal
    /// that deploys an ad-hoc compensation definition recovers in the current
    /// form. The plain form still decodes to the same definition, but is
    /// written back fenced, so a digest recorded over it does not re-derive
    /// and recovery is refused, as `docs/upgrading/cluster-version-24.md` says.
    #[test]
    fn replay_refuses_a_digest_over_the_unfenced_adhoc_compensation_form() {
        // The deployment is replayed from scratch (entry 1), or from the tail
        // after a snapshot (entry 2).
        for (case, deploy_index) in [("scratch", 1), ("tail", 2)] {
            let dir = temp_dir(&format!("digest-adhoc-{case}"));
            let (seed, live) = {
                let (mut journal, _r) =
                    crate::journal::Journal::open_segmented(&dir).expect("open segmented");
                let mut seed = None;
                if case == "tail" {
                    digest_entry(&mut journal, 1, Command::DeployProcess(demo()));
                    let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot");
                    write_snapshot(&dir, snap, covered).expect("write snapshot");
                    seed = journal
                        .engine()
                        .raft_applied()
                        .and_then(|(_, state)| crate::digest::chain_of_raft_state(state));
                    assert!(seed.is_some(), "the snapshot base carries a chain");
                }
                digest_entry(
                    &mut journal,
                    deploy_index,
                    Command::DeployProcess(adhoc_compensation()),
                );
                digest_entry(
                    &mut journal,
                    deploy_index + 1,
                    Command::create_instance("comp"),
                );
                (
                    seed,
                    serde_json::to_value(journal.engine().state()).unwrap(),
                )
            };
            let assert_recovers = |what: &str| {
                let (engine, _) = recover(&dir).unwrap_or_else(|e| panic!("{case}, {what}: {e}"));
                assert_eq!(
                    serde_json::to_value(engine.state()).unwrap(),
                    live,
                    "{case}, {what}"
                );
            };
            assert_recovers("as journaled");

            // Control: the rewrite itself keeps the chain and the journal valid.
            for (before, after) in rewrite_deployments(&dir, seed, str::to_owned) {
                assert_eq!(before, after, "{case}");
            }
            assert_recovers("rewritten in the current form");

            let chains = rewrite_deployments(&dir, seed, plain_compensation_form);
            let (fenced, plain) = chains[0];
            assert_ne!(fenced, plain);
            let Err(err) = recover(&dir) else {
                panic!("{case}: a digest over the plain form must be refused");
            };
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{case}: {err}");
            // Refused at the deployment, and only for its stored form: replay
            // derives exactly the digest of the current form.
            assert_eq!(
                err.get_ref()
                    .and_then(|e| e.downcast_ref::<crate::digest::ChainVerifyError>()),
                Some(&crate::digest::ChainVerifyError {
                    index: deploy_index,
                    recorded: plain.to_string(),
                    derived: fenced.to_string(),
                }),
                "{case}"
            );
            assert!(
                err.to_string()
                    .contains(&format!("raft index {deploy_index}:")),
                "{case} names the entry: {err}"
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #1664 review: LEGACY (non-segmented) recovery verifies the recorded
    /// chain too — `Journal::open_partition` and the canonical
    /// `Journal::replay_verified` (used by `from_events_shared` and the
    /// server's legacy rebuild) accept a faithful journal and fail CLOSED on a
    /// tampered one, never silently replaying it unverified.
    #[test]
    fn legacy_recovery_verifies_recorded_chain_digests() {
        let dir = temp_dir("digest-legacy");
        fs::create_dir_all(&dir).unwrap();
        let ok = dir.join("ok.jsonl");
        {
            let mut journal = crate::journal::Journal::open_partition(&ok, 0).expect("open legacy");
            digest_entry(&mut journal, 1, Command::DeployProcess(demo()));
            digest_entry(&mut journal, 2, Command::create_instance("demo"));
        }
        crate::journal::Journal::open_partition(&ok, 0)
            .expect("a faithful legacy journal verifies");
        let events = crate::journal::Journal::read_events(&ok).expect("read");
        crate::journal::Journal::replay_verified(0, events).expect("verified replay");

        let bad = dir.join("bad.jsonl");
        {
            let mut journal =
                crate::journal::Journal::open_partition(&bad, 0).expect("open legacy");
            digest_entry(&mut journal, 1, Command::DeployProcess(demo()));
            journal.perturb_chain_for_test();
            digest_entry(&mut journal, 2, Command::create_instance("demo"));
        }
        match crate::journal::Journal::open_partition(&bad, 0) {
            Err(e) => assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}"),
            Ok(_) => panic!("a tampered legacy journal must fail closed"),
        }
        let events = crate::journal::Journal::read_events(&bad).expect("read");
        match crate::journal::Journal::replay_verified(0, events) {
            Err(e) => assert!(e.to_string().contains("index 2"), "names the entry: {e}"),
            Ok(_) => panic!("a tampered legacy stream must fail closed"),
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1664 review: multi-partition recovery with NO snapshot replays each
    /// partition's COMPLETE history (`base_p == 0`), so it verifies with
    /// `Coverage::Complete` — a first digest-bearing entry whose chain does not
    /// derive from genesis (e.g. a lost prefix event) fails CLOSED instead of
    /// being adopted as an unchecked anchor.
    #[test]
    fn multi_partition_full_replay_rejects_an_unanchored_first_entry() {
        let dir = temp_dir("multi-digest-prefix");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            // The first digest-bearing entry claims a chain that does not
            // start at genesis (based below its own index): the shape a lost
            // prefix leaves behind. A window would adopt it as its anchor.
            let mut forged = crate::digest::next_entry_digest(None, 1, 0, &[]);
            forged.chain.base = 0;
            j0.begin_raft_entry();
            let state = serde_json::json!({ "digest": forged }).to_string();
            let (_, commit) = j0.commit_raft_entry(1, state).unwrap();
            commit.blocking_wait();
            digest_entry(&mut j0, 2, Command::DeployProcess(demo()));
        }
        match recover_multi(&dir, &[0, 1], 2, None) {
            Err(e) => assert_eq!(e.kind(), io::ErrorKind::InvalidData, "{e}"),
            Ok(_) => panic!("an unanchored complete history must fail closed"),
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// Serialized event lines for the #1405 frame-integrity tests: a real
    /// command event followed by its entry's applied-entry marker.
    fn entry_lines(index: u64) -> (Vec<u8>, Vec<u8>) {
        let ev = serde_json::to_string(&Event::RaftEntryApplied {
            index: index * 1000,
            raft_state: "cmd".into(),
            start_dispatch_rr: 0,
            at_ms: 0,
        })
        .unwrap();
        let marker = serde_json::to_string(&Event::RaftEntryApplied {
            index,
            raft_state: "{}".into(),
            start_dispatch_rr: 0,
            at_ms: 0,
        })
        .unwrap();
        (
            format!("{ev}\n").into_bytes(),
            format!("{marker}\n").into_bytes(),
        )
    }

    /// #1405: a FULL-LENGTH frame whose trailing applied-entry marker line is
    /// garbled (reused-block torn tail) is dropped WHOLE — its command events
    /// are never exposed without the marker — by BOTH the bare and the tagged
    /// readers; the same frame mid-file is fatal corruption.
    #[test]
    fn garbled_marker_line_drops_the_entire_frame() {
        let dir = temp_dir("garbled-marker");
        fs::create_dir_all(&dir).unwrap();
        let (durable_ev, durable_marker) = entry_lines(1);
        let mut durable = durable_ev.clone();
        durable.extend_from_slice(&durable_marker);
        let durable_frame = frame_atomic(&durable, 2, false).unwrap();
        let (ev, marker) = entry_lines(2);
        let mut payload = ev.clone();
        // Same length as the real marker, but garbled.
        payload.extend(std::iter::repeat_n(b'#', marker.len() - 1));
        payload.push(b'\n');
        let bad = frame_atomic(&payload, 2, false).unwrap();
        let path = dir.join("j.jsonl");
        let mut file = durable_frame.clone();
        file.extend_from_slice(&bad);
        fs::write(&path, &file).unwrap();
        assert_eq!(
            read_segment_events(&path).unwrap().len(),
            2,
            "only the durable entry"
        );
        assert_eq!(read_segment_events_tagged(&path, 1).unwrap().len(), 2);
        assert_eq!(
            valid_segment_len(&path).unwrap(),
            durable_frame.len() as u64
        );
        // Mid-file, the garbled frame is genuine corruption: fatal, never skipped.
        let mut mid = bad.clone();
        mid.extend_from_slice(&durable_frame);
        fs::write(&path, &mid).unwrap();
        assert!(read_segment_events(&path).is_err());
        assert!(read_segment_events_tagged(&path, 1).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: a full-length RAW frame whose trailing applied-entry marker was
    /// replaced ON DISK by same-length whitespace (a reused-block torn tail that
    /// still parses — the blank line is skipped, the events decode) is dropped
    /// WHOLE by its checksum: the command events are never exposed without the
    /// marker. Mid-file the same damage is fatal corruption.
    #[test]
    fn whitespace_overwritten_marker_drops_the_entire_frame() {
        let dir = temp_dir("ws-marker");
        fs::create_dir_all(&dir).unwrap();
        let (durable_ev, durable_marker) = entry_lines(1);
        let mut durable = durable_ev;
        durable.extend_from_slice(&durable_marker);
        let durable_frame = frame_atomic(&durable, 2, false).unwrap();
        let (ev, marker) = entry_lines(2);
        let mut payload = ev;
        payload.extend_from_slice(&marker);
        let mut torn = frame_atomic(&payload, 2, false).unwrap();
        // Overwrite the marker bytes in place (header + checksum untouched).
        let (marker_start, marker_end) = (torn.len() - marker.len(), torn.len() - 1);
        for b in &mut torn[marker_start..marker_end] {
            *b = b' ';
        }
        let path = dir.join("j.jsonl");
        let mut file = durable_frame.clone();
        file.extend_from_slice(&torn);
        fs::write(&path, &file).unwrap();
        assert_eq!(
            read_segment_events(&path).unwrap().len(),
            2,
            "only the durable entry"
        );
        assert_eq!(read_segment_events_tagged(&path, 1).unwrap().len(), 2);
        assert_eq!(
            valid_segment_len(&path).unwrap(),
            durable_frame.len() as u64
        );
        // An all-whitespace payload is still a damaged record, never padding.
        let mut blank = frame_atomic(&payload, 2, false).unwrap();
        let body = blank.len() - payload.len();
        for b in &mut blank[body..] {
            *b = b' ';
        }
        let mut file = durable_frame.clone();
        file.extend_from_slice(&blank);
        fs::write(&path, &file).unwrap();
        assert_eq!(read_segment_events(&path).unwrap().len(), 2);
        assert_eq!(
            valid_segment_len(&path).unwrap(),
            durable_frame.len() as u64
        );
        // Mid-file: fatal, never skipped; and a sealed-segment decode refuses it.
        let mut mid = torn.clone();
        mid.extend_from_slice(&durable_frame);
        fs::write(&path, &mid).unwrap();
        assert!(read_segment_events(&path).is_err());
        assert!(read_segment_events_tagged(&path, 1).is_err());
        assert!(decode_segment_bytes(&path, TailPolicy::DropTorn).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: torn-tail tolerance is for the ACTIVE segment only. A sealed
    /// segment was fully fsynced before its seal, so a damaged final record is
    /// lost durable history — dropping it would let a later applied marker in
    /// the active segment skip its effects forever. Both layouts fail closed.
    #[test]
    fn damaged_sealed_tail_fails_closed_in_both_layouts() {
        let frame = |i: u64| {
            let (mut ev, marker) = entry_lines(i);
            ev.extend_from_slice(&marker);
            frame_atomic(&ev, 2, false).unwrap()
        };
        let write_dir = |tag: &str, damage: bool| {
            let dir = temp_dir(tag);
            fs::create_dir_all(&dir).unwrap();
            let mut tail = frame(2);
            if damage {
                let n = tail.len();
                tail[n - 3] ^= 0x01;
            }
            let mut sealed = frame(1);
            sealed.extend_from_slice(&tail);
            fs::write(
                dir.join(format!("{SEG_PREFIX}{:020}{SEG_SUFFIX}", 0)),
                sealed,
            )
            .unwrap();
            fs::write(dir.join(ACTIVE_NAME), frame(3)).unwrap();
            dir
        };
        // Control: an intact sealed tail recovers in both layouts.
        let ok = write_dir("sealed-tail-ok", false);
        assert!(recover(&ok).is_ok(), "intact single-partition recovery");
        let _ = fs::remove_dir_all(&ok);
        let ok = write_dir("sealed-tail-ok-multi", false);
        assert!(
            recover_multi(&ok, &[0], 1, None).is_ok(),
            "intact multi recovery"
        );
        let _ = fs::remove_dir_all(&ok);
        // Damaged sealed tail: fatal, never a silent drop.
        let bad = write_dir("sealed-tail-bad", true);
        assert!(recover(&bad).is_err(), "single-partition must fail closed");
        let _ = fs::remove_dir_all(&bad);
        let bad = write_dir("sealed-tail-bad-multi", true);
        assert!(
            recover_multi(&bad, &[0], 1, None).is_err(),
            "multi must fail closed"
        );
        let _ = fs::remove_dir_all(&bad);
    }

    /// #1405: the same in-place damage inside a checksummed DEFLATE frame is a
    /// torn tail too — dropped whole at the tail, fatal mid-file.
    #[test]
    fn damaged_deflate_frame_is_a_torn_tail() {
        let dir = temp_dir("bad-deflate");
        fs::create_dir_all(&dir).unwrap();
        let (ev, marker) = entry_lines(1);
        let mut durable = ev;
        durable.extend_from_slice(&marker);
        let durable_frame = frame_atomic(&durable, 2, false).unwrap();
        let big: Vec<u8> = (0..64)
            .flat_map(|i| format!("{{\"pad\":\"{}\"}}\n", "x".repeat(2000 + i)).into_bytes())
            .collect();
        let mut frame = frame_compress(&big, 64).expect("deflated");
        assert_eq!(frame[1], CODEC_DEFLATE_CRC);
        let mid_byte = FRAME_HEADER_LEN + FRAME_CRC_LEN + (frame.len() - FRAME_HEADER_LEN) / 2;
        frame[mid_byte] ^= 0xFF;
        let path = dir.join("j.jsonl");
        let mut file = durable_frame.clone();
        file.extend_from_slice(&frame);
        fs::write(&path, &file).unwrap();
        assert_eq!(
            valid_segment_len(&path).unwrap(),
            durable_frame.len() as u64
        );
        let mut mid = frame;
        mid.extend_from_slice(&durable_frame);
        fs::write(&path, &mid).unwrap();
        assert!(valid_segment_len(&path).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: pre-checksum journals stay readable — legacy [`CODEC_RAW`] and
    /// [`CODEC_DEFLATE`] frames (written by older builds) decode verbatim.
    #[test]
    fn legacy_unchecksummed_frames_still_decode() {
        use flate2::{Compression, write::DeflateEncoder};
        let dir = temp_dir("legacy-frames");
        fs::create_dir_all(&dir).unwrap();
        let (ev, marker) = entry_lines(1);
        let mut payload = ev;
        payload.extend_from_slice(&marker);
        let len = u32::try_from(payload.len()).unwrap().to_le_bytes();
        let mut file = vec![FRAME_MAGIC, CODEC_RAW];
        file.extend_from_slice(&len);
        file.extend_from_slice(&len);
        file.extend_from_slice(&payload);
        let mut enc = DeflateEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(&payload).unwrap();
        let comp = enc.finish().unwrap();
        file.extend_from_slice(&[FRAME_MAGIC, CODEC_DEFLATE]);
        file.extend_from_slice(&len);
        file.extend_from_slice(&u32::try_from(comp.len()).unwrap().to_le_bytes());
        file.extend_from_slice(&comp);
        let path = dir.join("j.jsonl");
        fs::write(&path, &file).unwrap();
        let mut both = payload.clone();
        both.extend_from_slice(&payload);
        assert_eq!(
            decode_segment_bytes(&path, TailPolicy::DropTorn).unwrap(),
            both
        );
        assert_eq!(read_segment_events(&path).unwrap().len(), 4);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: a RAW frame whose header `comp_len` was shortened (so the frame
    /// would end after its events, splitting the marker off as a "legacy tail")
    /// is rejected: RAW header lengths must agree.
    #[test]
    fn shortened_raw_frame_header_is_rejected() {
        let dir = temp_dir("short-raw");
        fs::create_dir_all(&dir).unwrap();
        let (ev, marker) = entry_lines(1);
        let mut payload = ev.clone();
        payload.extend_from_slice(&marker);
        let mut frame = frame_atomic(&payload, 2, false).unwrap();
        let short = u32::try_from(ev.len()).unwrap().to_le_bytes();
        frame[6..10].copy_from_slice(&short);
        let path = dir.join("j.jsonl");
        fs::write(&path, &frame).unwrap();
        assert!(read_segment_events(&path).is_err());
        assert!(read_segment_events_tagged(&path, 1).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: a torn frame is TRUNCATED when the active segment reopens, so a
    /// retried append never splices into the torn frame's advertised length:
    /// the retried entry survives two consecutive recoveries.
    #[test]
    fn retried_append_after_a_torn_frame_survives_two_recoveries() {
        let dir = temp_dir("torn-retry");
        fs::create_dir_all(&dir).unwrap();
        let active_path = dir.join(ACTIVE_NAME);
        let shared = Arc::new(SegShared {
            dir: dir.clone(),
            active_path: active_path.clone(),
            total_events: AtomicU64::new(0),
            active_start: AtomicU64::new(0),
            sealed: Mutex::new(Vec::new()),
            segment_bytes: u64::MAX,
            per_partition_total: Vec::new(),
            per_partition_active_start: Vec::new(),
            compress: false,
            checkpoint_gate: Arc::default(),
            chunk_cursor: Mutex::default(),
            write_gate: WriteGate::default(),
        });
        let entry = |i: u64| {
            let (ev, marker) = entry_lines(i);
            let mut buf = ev;
            buf.extend_from_slice(&marker);
            frame_atomic(&buf, 2, false).unwrap()
        };
        let durable = entry(1);
        let retried = entry(2);
        let mut file = durable.clone();
        file.extend_from_slice(&retried[..retried.len() - 3]); // torn
        fs::write(&active_path, &file).unwrap();
        assert_eq!(read_segment_events(&active_path).unwrap().len(), 2);
        // Recovery 1 → reopen → the retried entry is appended again.
        {
            let mut seg = ActiveSegment::open(Arc::clone(&shared)).unwrap();
            seg.write_all(&retried, 2).unwrap();
            seg.fsync().unwrap();
        }
        for round in 1..=2 {
            let events = read_segment_events(&active_path).unwrap();
            assert_eq!(events.len(), 4, "recovery {round}: both entries intact");
            assert_eq!(
                events.last(),
                Some(&Event::RaftEntryApplied {
                    index: 2,
                    raft_state: "{}".into(),
                    start_dispatch_rr: 0,
                    at_ms: 0,
                })
            );
            drop(ActiveSegment::open(Arc::clone(&shared)).unwrap());
        }
        let mut expected = durable;
        expected.extend_from_slice(&retried);
        assert_eq!(fs::read(&active_path).unwrap(), expected);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: a compressing writer must NOT re-frame a batch that already holds
    /// an atomic frame (a nested frame would not decode); a compressible
    /// atomic frame is itself deflated when compression is on.
    #[test]
    fn compressing_writer_never_nests_an_atomic_frame() {
        let dir = temp_dir("atomic-nest");
        fs::create_dir_all(&dir).unwrap();
        let mut entry = Vec::new();
        for i in 0..64 {
            entry.extend_from_slice(
                format!("{{\"seq\":{i},\"p\":\"{}\"}}\n", "abcdefgh".repeat(256)).as_bytes(),
            );
        }
        let frame = frame_atomic(&entry, 64, true).unwrap();
        assert_eq!(frame[1], CODEC_DEFLATE_CRC, "big entry frame is deflated");
        let mut batch = entry.clone();
        batch.extend_from_slice(&frame);
        let active_path = dir.join(ACTIVE_NAME);
        let shared = Arc::new(SegShared {
            dir: dir.clone(),
            active_path: active_path.clone(),
            total_events: AtomicU64::new(0),
            active_start: AtomicU64::new(0),
            sealed: Mutex::new(Vec::new()),
            segment_bytes: u64::MAX,
            per_partition_total: Vec::new(),
            per_partition_active_start: Vec::new(),
            compress: true,
            checkpoint_gate: Arc::default(),
            chunk_cursor: Mutex::default(),
            write_gate: WriteGate::default(),
        });
        {
            let mut seg = ActiveSegment::open(Arc::clone(&shared)).unwrap();
            seg.write_all(&batch, 128).unwrap();
            seg.fsync().unwrap();
        }
        let mut expected = entry.clone();
        expected.extend_from_slice(&entry);
        assert_eq!(
            decode_segment_bytes(&active_path, TailPolicy::DropTorn).unwrap(),
            expected
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// Epic #1357 failure-injection guard: a failing read-model export during
    /// catch-up must surface as a typed `Err` (rusqlite), never a panic — the
    /// replay-migrator path (#1071) changes error handling only, never silently
    /// drops or rewinds. The failure is injected deterministically by dropping
    /// the `process_instances` table (via a second connection to the same
    /// file-backed store) that the projection writes, so `export` fails with a
    /// typed SQLite error.
    /// Regression (#1540 review): a warm v13→v14 upgrade on the LEGACY
    /// single-file journal must backfill already-deployed message start
    /// subscriptions from the engine state. With an up-to-date export cursor
    /// the tail replays no creation events, so without the backfill the starts
    /// stay absent from search across restarts.
    #[test]
    fn catch_up_shard_legacy_backfills_message_starts_after_a_warm_upgrade() {
        use nanobpmn_engine_core::{MessageStartSubscription, State};

        use crate::readstore::ReadStore;

        let dir = temp_dir("legacy-backfill");
        fs::create_dir_all(&dir).unwrap();
        let store_path = dir.join("read-model.sqlite");
        drop(ReadStore::open(Some(&store_path)).expect("open file-backed read store"));
        // Wind the store back to v13 (no `message_start_subscriptions`).
        {
            let conn = rusqlite::Connection::open(&store_path).expect("second connection");
            conn.execute_batch(
                "DROP TABLE message_start_subscriptions; \
                 UPDATE meta SET v = 13 WHERE k = 'schema_version';",
            )
            .expect("wind back to v13");
        }
        let store = ReadStore::open(Some(&store_path)).expect("reopen migrated store");
        assert!(store.message_start_subscriptions().is_empty());

        let mut state = State::default();
        state.message_start_subscriptions.insert(
            "go".into(),
            MessageStartSubscription {
                process_definition_key: 5,
                process_id: "p".into(),
                message_name: "go".into(),
                start_element_id: "s".into(),
                tool_name: Some("tool".into()),
                tool_properties: std::collections::BTreeMap::new(),
            },
        );
        // Up-to-date cursor: no tail to replay.
        let backfilled = catch_up_shard_legacy(&store, &[], &state, TailRoute::Local)
            .expect("catch up")
            .backfilled;
        let rows = store.message_start_subscriptions();
        let _ = fs::remove_dir_all(&dir);
        assert!(backfilled);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tool_name.as_deref(), Some("tool"));
    }

    #[test]
    fn catch_up_shard_propagates_export_failure_as_typed_error() {
        use crate::readstore::ReadStore;

        let dir = temp_dir("catchup-err");
        fs::create_dir_all(&dir).unwrap();
        let store_path = dir.join("read-model.sqlite");
        let store = ReadStore::open(Some(&store_path)).expect("open file-backed read store");

        let event = Event::ProcessInstanceCreated {
            instance_key: 1,
            process_id: "p".into(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let surviving: Vec<&Event> = vec![&event];

        // Break the projection's target table via a second connection to the same
        // file, so the export's INSERT fails with a typed rusqlite error.
        {
            let conn = rusqlite::Connection::open(&store_path).expect("second connection");
            conn.execute_batch("DROP TABLE process_instances;")
                .expect("drop the projection target table");
        }

        let result = catch_up_shard(&store, 0, &surviving, None, TailRoute::Local);
        let _ = fs::remove_dir_all(&dir);
        assert!(
            result.is_err(),
            "a failing export must surface as a typed error, not a panic"
        );
    }

    fn pi_created(instance_key: u64) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p".into(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    /// #2634: in remote exporter mode the unacknowledged tail above the
    /// watermark must be handed back for redelivery through the sink, NOT
    /// projected into the local (watermark-only) shard — and the watermark must
    /// not move until the remote target acknowledges it.
    #[test]
    fn catch_up_shard_redeliver_returns_the_unacked_tail_without_projecting() {
        use crate::readstore::ReadStore;

        let store = ReadStore::open(None).expect("read store");
        let (a, b, c) = (pi_created(1), pi_created(2), pi_created(3));
        // `a` was acknowledged (watermark 1); `b`, `c` are the unacked tail.
        store.advance_exported(1).expect("advance");
        let surviving: Vec<&Event> = vec![&a, &b, &c];
        let tail =
            catch_up_shard(&store, 0, &surviving, None, TailRoute::Redeliver).expect("catch up");
        assert_eq!(tail, vec![b.clone(), c.clone()]);
        assert_eq!(store.exported_position(), 1, "watermark waits for the ack");
        assert!(
            store.process_instances().is_empty(),
            "the tail is not projected locally"
        );

        // Local route (sqlite/tee) keeps projecting into the shard.
        let local = ReadStore::open(None).expect("read store");
        local.advance_exported(1).expect("advance");
        let none = catch_up_shard(&local, 0, &surviving, None, TailRoute::Local).expect("catch up");
        assert!(none.is_empty());
        assert_eq!(local.exported_position(), 3);
    }

    /// #3448: a boot tail handed to the exporting-phase gate (it crosses a
    /// hard pause) has not replayed when catch-up returns, so the engine
    /// deletion reconcile (#2278) must wait for the sink's
    /// `boot_redelivered`, not install final deletions ahead of the held
    /// deploy/migrate/delete suffix.
    #[test]
    fn catch_up_shard_defers_deletion_reconcile_behind_a_phase_gated_tail() {
        use crate::readstore::{ProjectionSink, ReadStore};

        let dir = temp_dir("deferred-deletions-3448");
        fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("read-model.sqlite");
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        let deploy = Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: 42,
            version: 1,
            process: def,
        };
        {
            let store = ReadStore::open(Some(&path)).expect("read store");
            store.export(&[&deploy]).expect("project the deploy");
        }
        // A pre-tombstone store (#2278): reopening it flags a pending
        // deletion reconcile.
        {
            let conn = rusqlite::Connection::open(&path).expect("connection");
            conn.execute("UPDATE meta SET v = 29 WHERE k = 'schema_version'", [])
                .expect("downgrade the schema version");
        }
        let store = ReadStore::open(Some(&path)).expect("reopen");
        let mut state = nanobpmn_engine_core::State::default();
        state
            .deleted_resources
            .insert(42, nanobpmn_engine_core::DeletedResourceKind::Process);
        let pause = Event::ExportingPhaseSet {
            phase: nanobpmn_engine_core::ExportingPhase::Paused,
            revision: 1,
        };
        let tail_event = pi_created(7);
        let surviving: Vec<&Event> = vec![&deploy, &pause, &tail_event];
        let tail = catch_up_shard(&store, 0, &surviving, Some(&state), TailRoute::Local)
            .expect("catch up");
        assert_eq!(tail.len(), 2, "the gated tail goes to the exporter");
        assert!(
            store.process_definition_by_key(42).is_some(),
            "the deletion reconcile waits for the gated tail"
        );
        ProjectionSink::boot_redelivered(&store);
        assert!(
            store.process_definition_by_key(42).is_none(),
            "the deferred reconcile runs once the whole boot tail was delivered"
        );
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    /// The rebuild of a split read model goes through the same gate: what
    /// follows a hard pause is delivered by the exporter, and only then does
    /// the rebuild end.
    #[test]
    fn a_split_rebuild_leaves_a_phase_gated_tail_to_the_exporter() {
        use crate::readstore::{ProjectionSink, ReadStore};

        let dir = temp_dir("split-rebuild-gated");
        fs::create_dir_all(&dir).expect("temp dir");
        let pause = Event::ExportingPhaseSet {
            phase: nanobpmn_engine_core::ExportingPhase::Paused,
            revision: 1,
        };
        let events = [pi_created(7), pause, pi_created(8)];
        let surviving: Vec<&Event> = events.iter().collect();
        let store = ReadStore::open_split(
            &dir.join("read-model.sqlite"),
            crate::split_history::SplitConfig::default(),
            crate::split_history::LogRange {
                floor: 0,
                end: events.len() as u64,
            },
            0,
            Box::new(|| None),
        )
        .expect("open");
        // The hot store ran ahead of the journal: it must be rebuilt.
        store.advance_exported(9).expect("advance");
        let tail = catch_up_shard(&store, 0, &surviving, None, TailRoute::Local).expect("catch up");
        assert_eq!(tail.len(), 3, "the gated tail goes to the exporter");
        assert_eq!(store.exported_position(), 0);
        assert!(store.split_rebuilding().expect("state"));
        store
            .export(&tail.iter().collect::<Vec<_>>())
            .expect("deliver");
        assert!(store.split_rebuilding().expect("state"));
        ProjectionSink::boot_redelivered(&store);
        assert!(!store.split_rebuilding().expect("state"));
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A tail that migrates an instance to a definition deployed below the
    /// floor, live or deleted since, replays: the definition comes first.
    #[test]
    fn a_split_rebuild_restores_definitions_before_the_tail() {
        use crate::readstore::ReadStore;

        for delete in [false, true] {
            let dir = temp_dir("split-rebuild-definitions");
            fs::create_dir_all(&dir).expect("temp dir");
            let process = ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap();
            let deploy = Event::ProcessDeployed {
                deployment_key: 1,
                process_definition_key: 42,
                version: 3,
                process,
            };
            let mut tail = vec![
                pi_created(7),
                Event::ProcessInstanceMigrated {
                    instance_key: 7,
                    target_process_id: "p".to_string(),
                    target_process_definition_key: 42,
                    element_mappings: Vec::new(),
                    migrated_flow_scopes: Vec::new(),
                    subscriptions: Vec::new(),
                    child_instances: Vec::new(),
                    join_scoped: true,
                    compensation_subscriptions: Vec::new(),
                    compensation_migrated: true,
                },
                Event::ProcessInstanceCompleted { instance_key: 7 },
            ];
            if delete {
                tail.push(Event::ResourceDeleted {
                    resource_key: 42,
                    kind: nanobpmn_engine_core::DeletedResourceKind::Process,
                    delete_history: false,
                });
            }
            let engine =
                Engine::replay(std::iter::once(deploy.clone()).chain(tail.iter().cloned()));
            let surviving: Vec<&Event> = tail.iter().collect();
            let path = dir.join("read-model.sqlite");
            let open = |floor: u64, end: u64| {
                ReadStore::open_split(
                    &path,
                    crate::split_history::SplitConfig::default(),
                    crate::split_history::LogRange { floor, end },
                    0,
                    Box::new(|| None),
                )
                .expect("open")
            };
            // The deployment is compacted, then the hot store is lost.
            let store = open(0, 1);
            catch_up_shard(&store, 0, &[&deploy], None, TailRoute::Local).expect("first boot");
            store.refresh_split_log_bound().expect("mirror");
            drop(store);
            for suffix in ["", "-wal", "-shm"] {
                let _ = fs::remove_file(dir.join(format!("read-model.sqlite{suffix}")));
            }
            let store = open(1, 1 + tail.len() as u64);
            catch_up_shard(
                &store,
                1,
                &surviving,
                Some(engine.state()),
                TailRoute::Local,
            )
            .expect("catch up");
            assert!(!store.split_rebuilding().expect("state"));
            assert_eq!(store.process_definition_by_key(42).is_none(), delete);
            drop(store);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #2634: the legacy-journal boot path routes the tail identically.
    #[test]
    fn catch_up_shard_legacy_redeliver_returns_the_unacked_tail() {
        use crate::readstore::ReadStore;

        let store = ReadStore::open(None).expect("read store");
        let events = vec![pi_created(1), pi_created(2)];
        let engine = nanobpmn_engine_core::Engine::new();
        let state = engine.state();
        let out =
            catch_up_shard_legacy(&store, &events, state, TailRoute::Redeliver).expect("catch up");
        assert_eq!(out.redeliver, events);
        assert_eq!(store.exported_position(), 0);
    }

    /// A donor journal's engine snapshot: deploy + three instances, returning
    /// the snapshot and the third instance's key (one the adopting journal never
    /// creates itself), standing in for a newer Raft snapshot (#1405).
    fn donor_snapshot(tag: &str) -> (nanobpmn_engine_core::EngineSnapshot, u64) {
        let dir = temp_dir(tag);
        let (mut donor, _) = crate::journal::Journal::open_segmented(&dir).expect("donor");
        let _ = donor.apply_synced(Command::DeployProcess(demo())).unwrap();
        let mut last = 0;
        for _ in 0..3 {
            let ev = donor
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            last = ev.iter().find_map(|e| e.instance_key()).unwrap();
        }
        let snap = donor.engine_snapshot();
        drop(donor);
        let _ = fs::remove_dir_all(&dir);
        (snap, last)
    }

    /// [`donor_snapshot`] whose returned instance holds a variable, with that
    /// instance's variables.
    fn donor_snapshot_with_vars(
        tag: &str,
    ) -> (
        nanobpmn_engine_core::EngineSnapshot,
        u64,
        Arc<std::collections::BTreeMap<String, nanobpmn_engine_core::Value>>,
    ) {
        let (mut snap, key) = donor_snapshot(tag);
        let vars = &mut snap.state.instances.get_mut(&key).unwrap().variables;
        let adopted = nanobpmn_engine_core::Value::Str("adopted".into());
        Arc::make_mut(vars).insert("origin".into(), adopted);
        let vars = Arc::clone(vars);
        (snap, key, vars)
    }

    /// The on-disk var store of the journal at `dir`.
    fn open_var_store(dir: &Path) -> Arc<crate::varstore::VarStore> {
        fs::create_dir_all(dir).unwrap();
        let path = dir.join("var-store.sqlite");
        Arc::new(crate::varstore::VarStore::open(Some(&path)).expect("open var store"))
    }

    /// Closes `store`, as the end of its process does. Panics if something still
    /// holds it, so a test cannot reuse a live store across boots by accident.
    fn close_var_store(store: Option<Arc<crate::varstore::VarStore>>) {
        if let Some(store) = store {
            drop(Arc::into_inner(store).expect("the var store is still in use"));
        }
    }

    /// Adopts `donor` as `dir`'s journal base (as the Raft bootstrap does), then
    /// journals one more instance on top. Returns the donor-only key.
    fn adopt_base(dir: &Path, tag: &str) -> u64 {
        let (snap, donor_key) = donor_snapshot(tag);
        let (mut journal, _) = crate::journal::Journal::open_segmented(dir).expect("open");
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        journal.restore_engine_from_snapshot(snap).expect("restore");
        // The permit is mandatory on a segmented journal.
        assert!(journal.checkpoint_base(None).is_err());
        let seg = journal.seg_shared().expect("segmented");
        let permit = seg.try_checkpoint_permit().expect("gate free");
        journal
            .checkpoint_base(Some(&permit))
            .expect("checkpoint base");
        drop(permit);
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        donor_key
    }

    fn snap_files(dir: &Path) -> Vec<PathBuf> {
        fs::read_dir(dir)
            .unwrap()
            .flatten()
            .filter(|e| is_snap_file(&e.file_name().to_string_lossy()).is_some())
            .map(|e| e.path())
            .collect()
    }

    /// #1405: an adopted Raft base lives ONLY in the journal snapshot. When that
    /// snapshot is later missing, recovery must fail closed — never replay the
    /// journal's own history (which lacks the adopted state) as if complete.
    #[test]
    fn adopted_base_fails_closed_when_its_snapshot_is_missing() {
        let dir = temp_dir("rebase-missing");
        let donor_key = adopt_base(&dir, "rebase-missing-donor");
        let (reopened, _) = crate::journal::Journal::open_segmented(&dir).expect("reopen");
        assert!(
            reopened.instance(donor_key).is_some(),
            "adopted state survives"
        );
        drop(reopened);

        let snaps = snap_files(&dir);
        assert!(!snaps.is_empty());
        for p in snaps {
            fs::remove_file(p).unwrap();
        }
        let err = crate::journal::Journal::open_segmented(&dir)
            .err()
            .expect("missing adopted base must fail closed");
        assert!(
            err.to_string()
                .contains("rebased onto an adopted Raft snapshot"),
            "{err}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: an unreadable adopted base must not route to replay-migration
    /// (which would rebuild from a history lacking the adopted state).
    #[test]
    fn adopted_base_fails_closed_when_its_snapshot_is_corrupt() {
        let dir = temp_dir("rebase-corrupt");
        let _ = adopt_base(&dir, "rebase-corrupt-donor");
        for p in snap_files(&dir) {
            fs::write(p, b"{not a snapshot").unwrap();
        }
        let err = crate::journal::Journal::open_segmented(&dir)
            .err()
            .expect("corrupt adopted base must fail closed");
        assert!(
            err.to_string()
                .contains("rebased onto an adopted Raft snapshot"),
            "{err}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: same guard on the multi-partition layout — a combined snapshot
    /// whose entry for the rebased partition is missing fails closed.
    #[test]
    fn multi_adopted_base_fails_closed_when_its_entry_is_missing() {
        let dir = temp_dir("rebase-multi-missing");
        let (snap, _) = donor_snapshot("rebase-multi-missing-donor");
        {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let seg = Arc::clone(&recovery.shared);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            j0.restore_engine_from_snapshot(snap).expect("restore");
            let permit = seg.try_checkpoint_permit().expect("gate free");
            j0.checkpoint_base(Some(&permit)).expect("checkpoint base");
        }
        recover_multi(&dir, &[0, 1], 2, None).expect("intact base recovers");
        fs::remove_file(dir.join(MULTI_SNAP_NAME)).unwrap();
        let err = recover_multi(&dir, &[0, 1], 2, None)
            .err()
            .expect("missing adopted base must fail closed");
        assert!(err.to_string().contains("partition 0 was rebased"), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: a crash AFTER the rebase floor is published but BEFORE the adopted
    /// base snapshot is: an OLDER checkpoint at the very same boundary (adoption
    /// appends no events) must not satisfy the floor — it lacks the floor's
    /// identity — in BOTH layouts. A later checkpoint at that boundary, written
    /// once the floor exists, is stamped with the identity and does satisfy it.
    #[test]
    fn floor_rejects_a_pre_adoption_checkpoint_at_the_same_boundary() {
        let (old, _) = donor_snapshot("floor-identity-donor");
        // Single-partition layout.
        let dir = temp_dir("floor-identity-single");
        fs::create_dir_all(&dir).unwrap();
        write_snapshot(&dir, old.clone(), 0).unwrap();
        write_rebase_floor(&dir, None, 0).unwrap();
        let err = recover(&dir)
            .err()
            .expect("pre-adoption checkpoint must fail closed");
        assert!(
            err.to_string()
                .contains("rebased onto an adopted Raft snapshot"),
            "{err}"
        );
        // The base published under the floor carries its identity: recovers.
        write_snapshot(&dir, old.clone(), 0).unwrap();
        recover(&dir).expect("stamped base recovers");
        // A NEW adoption at the same boundary invalidates the earlier stamp.
        write_rebase_floor(&dir, None, 0).unwrap();
        assert!(recover(&dir).is_err(), "stale identity must fail closed");
        let _ = fs::remove_dir_all(&dir);

        // Multi-partition layout.
        let dir = temp_dir("floor-identity-multi");
        fs::create_dir_all(&dir).unwrap();
        drop(recover_multi(&dir, &[0, 1], 2, None).expect("init multi"));
        write_multi_snapshot(&dir, vec![(0, 0, old.clone())]).unwrap();
        write_rebase_floor(&dir, Some(0), 0).unwrap();
        let err = recover_multi(&dir, &[0, 1], 2, None)
            .err()
            .expect("pre-adoption checkpoint must fail closed");
        assert!(err.to_string().contains("partition 0 was rebased"), "{err}");
        upsert_multi_snapshot_entry(&dir, 0, 0, old, false).unwrap();
        recover_multi(&dir, &[0, 1], 2, None).expect("stamped base recovers");
        let _ = fs::remove_dir_all(&dir);
    }

    /// How the current checkpoint is lost in the fallback tests.
    fn damage(path: &Path, missing: bool) {
        if missing {
            fs::remove_file(path).unwrap();
        } else {
            fs::write(path, b"{not a snapshot").unwrap();
        }
    }

    /// #4610: the post-rename directory sync of a checkpoint fails, and the
    /// restart finds that checkpoint unusable. Recovery starts from the one
    /// before it. The history the older one covers is pruned, so nothing else
    /// can rebuild it.
    #[test]
    fn recovery_falls_back_to_the_older_single_checkpoint() {
        for missing in [false, true] {
            let dir = temp_dir(&format!("fallback-single-{missing}"));
            let mut keys = Vec::new();
            {
                let (mut journal, recovery) =
                    crate::journal::Journal::open_segmented(&dir).expect("open");
                let _ = journal
                    .apply_synced(Command::DeployProcess(demo()))
                    .unwrap();
                let mut create = |j: &mut crate::journal::Journal| {
                    let ev = j.apply_synced(Command::create_instance("demo")).unwrap();
                    keys.push(ev.iter().find_map(|e| e.instance_key()).unwrap());
                };
                create(&mut journal);
                let (snap, old) = journal.snapshot_and_rotate().unwrap();
                write_snapshot(&dir, snap, old).unwrap();
                assert_eq!(compact(&recovery.shared, old), 1);
                assert_eq!(prune_cold_archive(&dir, old), 1);
                create(&mut journal);
                let (snap, new) = journal.snapshot_and_rotate().unwrap();
                {
                    let _fault = crate::durable_fs::sync_fault::arm(&dir);
                    write_snapshot(&dir, snap, new).expect_err("the barrier fails");
                }
                create(&mut journal);
                assert_eq!(snap_files(&dir).len(), 2);
                damage(
                    &dir.join(format!("{SNAP_PREFIX}{new:020}{SNAP_SUFFIX}")),
                    missing,
                );
            }
            for boot in ["fallback", "next"] {
                let (journal, _) = crate::journal::Journal::open_segmented(&dir)
                    .unwrap_or_else(|e| panic!("missing={missing}, {boot} boot: {e}"));
                for key in &keys {
                    assert!(journal.instance(*key).is_some(), "{boot} boot lost {key}");
                }
            }
            assert_eq!(snap_files(&dir).len(), 1, "the damaged file is gone");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4610, #4065: the same for the shared journal, whose one checkpoint file
    /// is overwritten in place: recovery starts from the preserved `.prev`,
    /// which becomes the current file, so the next promotion cannot preserve the
    /// damaged one over it. A `.prev` that does not hold the published rebase
    /// floor is refused, and stays on disk.
    #[test]
    fn recovery_falls_back_to_the_preserved_multi_checkpoint_unless_the_floor_forbids_it() {
        for (missing, floor) in [(false, false), (true, false), (false, true), (true, true)] {
            let case = format!("missing={missing} floor={floor}");
            let dir = temp_dir(&format!("fallback-multi-{missing}-{floor}"));
            let current = dir.join(MULTI_SNAP_NAME);
            let previous = crate::snapstream::previous_checkpoint_path(&current);
            let mut keys = Vec::new();
            let old_bytes = {
                let (writer, recovery) =
                    crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                        .expect("open multi");
                let mut journals: Vec<_> = recovery
                    .engines
                    .into_iter()
                    .map(|(p, e)| crate::journal::Journal::from_engine_shared(p, e, true, &writer))
                    .collect();
                let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
                for j in &mut journals {
                    j.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
                }
                let deploy = journals[0]
                    .apply_synced(Command::DeployProcess(demo()))
                    .unwrap();
                journals[1].install_deployment(&deploy).unwrap();
                let mut create = |journals: &mut Vec<crate::journal::Journal>| {
                    for (p, j) in journals.iter_mut().enumerate() {
                        let ev = j.apply_synced(Command::create_instance("demo")).unwrap();
                        keys.push((p as u64, ev.iter().find_map(|e| e.instance_key()).unwrap()));
                    }
                };
                let capture = |journals: &mut Vec<crate::journal::Journal>| {
                    let mut entries = Vec::new();
                    for (p, j) in journals.iter_mut().enumerate() {
                        let (snap, covered) = j.snapshot_and_rotate().unwrap();
                        entries.push((p as u64, covered, snap));
                    }
                    entries
                };
                create(&mut journals);
                let entries = capture(&mut journals);
                let covered = [entries[0].1, entries[1].1];
                write_multi_snapshot(&dir, entries).unwrap();
                let _ = compact_multi(&recovery.shared, &covered, &[u64::MAX; 2]);
                let _ = prune_cold_archive(&dir, u64::MAX);
                assert_eq!(cold_archive_span(&dir).unwrap(), None);
                let old_bytes = fs::read(&current).unwrap();

                create(&mut journals);
                let entries = capture(&mut journals);
                if floor {
                    // Published before the checkpoint that carries its base.
                    write_rebase_floor(&dir, Some(0), entries[0].1).unwrap();
                }
                write_multi_snapshot_with_barrier(&dir, entries, |path| {
                    if fs::read(path)? == old_bytes {
                        return Ok(());
                    }
                    Err(io::Error::other("injected"))
                })
                .expect_err("the barrier fails");
                create(&mut journals);
                old_bytes
            };
            damage(&current, missing);

            let recovered = recover_multi(&dir, &[0, 1], 2, None);
            if floor {
                let err = recovered.err().expect("the floor forbids the fallback");
                assert!(
                    err.to_string().contains("partition 0 was rebased"),
                    "{case}: {err}"
                );
                assert_eq!(fs::read(&previous).unwrap(), old_bytes, "{case}");
            } else {
                let engines: std::collections::BTreeMap<u64, Engine> = recovered
                    .unwrap_or_else(|e| panic!("{case}: {e}"))
                    .engines
                    .into_iter()
                    .collect();
                for (p, key) in &keys {
                    assert!(engines[p].instance(*key).is_some(), "{case}: lost {key}");
                }
                assert_eq!(fs::read(&current).unwrap(), old_bytes, "{case}");
                assert!(!previous.exists(), "{case}");
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// Every file in `dir` with its contents.
    fn dir_contents(dir: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .map(|p| (p.clone(), fs::read(&p).unwrap()))
            .collect()
    }

    /// #4610: a checkpoint, current or fallback, that the OS fails to open or
    /// to read to its end is not an unusable one: it may be intact. Recovery
    /// reports the OS error and changes nothing, even with a staged base ready
    /// to be published. Once the file can be read again, recovery succeeds.
    #[test]
    fn a_failed_checkpoint_read_is_reported_and_changes_nothing() {
        use crate::snapstream::read_fault;

        /// What happens to the current file; the fallback fails when it does not.
        #[derive(Debug, Clone, Copy, PartialEq)]
        enum Current {
            Missing,
            Corrupt,
            FailsToRead,
        }
        let boot = |dir: &Path, multi: bool| {
            if multi {
                recover_multi(dir, &[0, 1], 2, None).map(drop)
            } else {
                recover(dir).map(drop)
            }
        };
        for (multi, current, opens) in [
            (false, Current::Missing, false),
            (false, Current::Missing, true),
            (false, Current::Corrupt, false),
            (false, Current::Corrupt, true),
            (false, Current::FailsToRead, true),
            (true, Current::Missing, false),
            (true, Current::Missing, true),
            (true, Current::Corrupt, false),
            (true, Current::Corrupt, true),
            (true, Current::FailsToRead, true),
        ] {
            let case = format!("multi={multi} current={current:?} opens={opens}");
            let dir = temp_dir("checkpoint-read-fails");
            boot(&dir, multi).expect("init");
            let path = if multi {
                write_multi_snapshot(&dir, vec![(0, 0, demo_snapshot()), (1, 0, demo_snapshot())])
                    .unwrap();
                dir.join(MULTI_SNAP_NAME)
            } else {
                write_snapshot(&dir, demo_snapshot(), 0).unwrap();
                snap_path(&dir, 0)
            };
            let previous = crate::snapstream::previous_checkpoint_path(&path);
            fs::copy(&path, &previous).unwrap();
            // An adoption that was interrupted before its base was published.
            let partition = multi.then_some(0);
            let base = StagedBase::new(0, false, demo_snapshot(), None);
            stage_base(&dir, partition, &base).unwrap();
            publish_rebase_floor(&dir, partition, 0, base.id).unwrap();
            let failing = match current {
                Current::FailsToRead => &path,
                Current::Missing | Current::Corrupt => {
                    damage(&path, current == Current::Missing);
                    &previous
                }
            };
            let before = dir_contents(&dir);

            let unreadable = (!opens).then(|| Unreadable::new(failing));
            read_fault::arm(opens.then_some(failing.as_path()));
            let booted = boot(&dir, multi);
            read_fault::arm(None);
            drop(unreadable);
            let expected = if opens {
                read_fault::OS_ERROR
            } else {
                Unreadable::OS_ERROR
            };
            let err = booted.expect_err(&case);
            assert_eq!(err.raw_os_error(), Some(expected), "{case}: {err}");
            assert!(dir_contents(&dir) == before, "{case}: files changed");

            boot(&dir, multi).unwrap_or_else(|e| panic!("{case}: next boot: {e}"));
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4610: a fallback holding a legacy event-gateway race is refused with
    /// its own guidance, as a current file is, not skipped for a full replay.
    #[test]
    fn a_fallback_with_a_legacy_race_is_refused_like_a_current_file() {
        for missing in [false, true] {
            let dir = temp_dir("fallback-legacy-race");
            let _ = journal_with_snapshot_at(&dir, "evt", SNAPSHOT_FORMAT_VERSION);
            let path = snapshot_file(&dir);
            fs::copy(&path, crate::snapstream::previous_checkpoint_path(&path)).unwrap();
            damage(&path, missing);
            let err = recover(&dir).err().expect("the race is fatal");
            assert!(
                matches!(
                    typed_err(&err),
                    SnapshotLoadError::LegacyEventGatewayRace { .. }
                ),
                "missing={missing}: {err}"
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4610: a boundary file the OS fails to read is not a missing one, which
    /// would make recovery number the events after it from the wrong one.
    #[test]
    fn a_failed_boundary_read_is_reported() {
        for (multi, name) in [
            (false, HEAD_NAME.to_string()),
            (true, HEAD_NAME.to_string()),
            (true, PPHEAD_NAME.to_string()),
            (true, pp_meta_name(0)),
        ] {
            let dir = temp_dir("boundary-read-fails");
            fs::create_dir_all(&dir).unwrap();
            if name == pp_meta_name(0) {
                fs::write(dir.join(format!("{SEG_PREFIX}{:020}{SEG_SUFFIX}", 0)), b"").unwrap();
            }
            let path = dir.join(&name);
            fs::write(&path, if name == HEAD_NAME { "0" } else { "0,0" }).unwrap();
            let boot = || {
                if multi {
                    recover_multi(&dir, &[0, 1], 2, None).map(drop)
                } else {
                    recover(&dir).map(drop)
                }
            };
            boot().unwrap_or_else(|e| panic!("{name}: readable: {e}"));
            let unreadable = Unreadable::new(&path);
            let err = boot().expect_err(&name);
            assert_eq!(
                err.raw_os_error(),
                Some(Unreadable::OS_ERROR),
                "{name}: {err}"
            );
            drop(unreadable);
            boot().unwrap_or_else(|e| panic!("{name}: next boot: {e}"));
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4610: a fallback checkpoint from before a compaction is refused: the
    /// journal no longer has the events after it.
    #[test]
    fn a_fallback_below_the_compacted_journal_is_refused() {
        let dir = temp_dir("fallback-compacted");
        {
            let (mut journal, recovery) =
                crate::journal::Journal::open_segmented(&dir).expect("open");
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let (snap, old) = journal.snapshot_and_rotate().unwrap();
            write_snapshot(&dir, snap, old).unwrap();
            let stale = snapshot_file(&dir);
            let stale_bytes = fs::read(&stale).unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let (snap, new) = journal.snapshot_and_rotate().unwrap();
            write_snapshot(&dir, snap, new).unwrap();
            compact(&recovery.shared, new);
            prune_cold_archive(&dir, new);
            damage(&snapshot_file(&dir), false);
            fs::write(&stale, stale_bytes).unwrap();
        }
        assert!(recover(&dir).is_err(), "must not rewind to the stale file");
        assert_eq!(snap_files(&dir).len(), 2, "nothing is removed");
        let _ = fs::remove_dir_all(&dir);
    }

    /// The sealed segment files in `dir`, in order.
    fn sealed_paths(dir: &Path) -> Vec<PathBuf> {
        list_sealed(dir).unwrap().into_iter().map(|s| s.1).collect()
    }

    /// #4610: segments are missing from the middle of the journal, or just
    /// before the active one. A fallback checkpoint below the hole is refused,
    /// an intact checkpoint above it still recovers every event, and the cold
    /// archive fills the hole when it can.
    #[test]
    fn a_hole_in_the_single_journal_is_never_skipped() {
        for lost in [1..2, 1..3] {
            let dir = temp_dir(&format!("hole-single-{}", lost.end));
            let mut keys = Vec::new();
            {
                let (mut journal, _) = crate::journal::Journal::open_segmented(&dir).expect("open");
                let _ = journal
                    .apply_synced(Command::DeployProcess(demo()))
                    .unwrap();
                for round in 0..4 {
                    let ev = journal
                        .apply_synced(Command::create_instance("demo"))
                        .unwrap();
                    keys.push(ev.iter().find_map(|e| e.instance_key()).unwrap());
                    if round == 3 {
                        break; // stays in the active segment
                    }
                    let (snap, covered) = journal.snapshot_and_rotate().unwrap();
                    if round == 0 {
                        write_snapshot(&dir, snap, covered).unwrap();
                    } else if round == 2 {
                        let _fault = crate::durable_fs::sync_fault::arm(&dir);
                        write_snapshot(&dir, snap, covered).expect_err("the barrier fails");
                    }
                }
            }
            let sealed = list_sealed(&dir).unwrap();
            assert_eq!(sealed.len(), 3);
            assert_eq!(snap_files(&dir).len(), 2);
            let head = read_head(&dir.join(HEAD_NAME)).unwrap().unwrap();
            let ends: Vec<u64> = sealed[1..].iter().map(|s| s.0).chain([head]).collect();
            let newest = dir.join(format!("{SNAP_PREFIX}{head:020}{SNAP_SUFFIX}"));
            let good = fs::read(&newest).unwrap();
            let bytes: Vec<_> = sealed.iter().map(|s| fs::read(&s.1).unwrap()).collect();
            for i in lost.clone() {
                fs::remove_file(&sealed[i].1).unwrap();
            }

            damage(&newest, false);
            assert!(recover(&dir).is_err(), "{lost:?}: the hole was skipped");
            assert_eq!(snap_files(&dir).len(), 2, "{lost:?}: nothing is removed");

            fs::write(&newest, &good).unwrap();
            let (engine, _) = recover(&dir).expect("a checkpoint above the hole");
            for key in &keys {
                assert!(engine.instance(*key).is_some(), "{lost:?}: lost {key}");
            }

            // Compaction archives a segment before it removes it.
            for i in 0..lost.end {
                let source = dir.join("source");
                fs::write(&source, &bytes[i]).unwrap();
                archive_cold_segment(&dir, &source, sealed[i].0, ends[i]).unwrap();
            }
            damage(&newest, false);
            let (engine, _) = recover(&dir).expect("the cold archive fills the hole");
            for key in &keys {
                assert!(engine.instance(*key).is_some(), "{lost:?}: lost {key}");
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// The shared-journal twin of
    /// [`a_hole_in_the_single_journal_is_never_skipped`].
    #[test]
    fn a_hole_in_the_shared_journal_is_never_skipped() {
        for lost in [1..2, 1..3] {
            let dir = temp_dir(&format!("hole-multi-{}", lost.end));
            let current = dir.join(MULTI_SNAP_NAME);
            let mut keys = Vec::new();
            {
                let (writer, recovery) =
                    crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                        .expect("open multi");
                let mut journals: Vec<_> = recovery
                    .engines
                    .into_iter()
                    .map(|(p, e)| crate::journal::Journal::from_engine_shared(p, e, true, &writer))
                    .collect();
                let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
                for j in &mut journals {
                    j.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
                }
                let deploy = journals[0]
                    .apply_synced(Command::DeployProcess(demo()))
                    .unwrap();
                journals[1].install_deployment(&deploy).unwrap();
                for round in 0..4 {
                    for (p, j) in journals.iter_mut().enumerate() {
                        let ev = j.apply_synced(Command::create_instance("demo")).unwrap();
                        keys.push((p as u64, ev.iter().find_map(|e| e.instance_key()).unwrap()));
                    }
                    if round == 3 {
                        break; // stays in the active segment
                    }
                    let mut entries = Vec::new();
                    for (p, j) in journals.iter_mut().enumerate() {
                        let (snap, covered) = j.snapshot_and_rotate().unwrap();
                        entries.push((p as u64, covered, snap));
                    }
                    if round == 0 {
                        write_multi_snapshot(&dir, entries).unwrap();
                    } else if round == 2 {
                        let old = fs::read(&current).unwrap();
                        write_multi_snapshot_with_barrier(&dir, entries, |path| {
                            if fs::read(path)? == old {
                                return Ok(());
                            }
                            Err(io::Error::other("injected"))
                        })
                        .expect_err("the barrier fails");
                    }
                }
            }
            let sealed = sealed_paths(&dir);
            assert_eq!(sealed.len(), 3);
            let head = read_head(&dir.join(HEAD_NAME)).unwrap().unwrap();
            let starts: Vec<u64> = list_sealed(&dir).unwrap().iter().map(|s| s.0).collect();
            let ends: Vec<u64> = starts[1..].iter().copied().chain([head]).collect();
            let bytes: Vec<_> = sealed.iter().map(|p| fs::read(p).unwrap()).collect();
            for path in &sealed[lost.clone()] {
                fs::remove_file(path).unwrap();
            }
            let good = fs::read(&current).unwrap();

            damage(&current, false);
            assert!(
                recover_multi(&dir, &[0, 1], 2, None).is_err(),
                "{lost:?}: the hole was skipped"
            );

            let recovers_all = |case: &str| {
                let engines: std::collections::BTreeMap<u64, Engine> =
                    recover_multi(&dir, &[0, 1], 2, None)
                        .unwrap_or_else(|e| panic!("{lost:?}: {case}: {e}"))
                        .engines
                        .into_iter()
                        .collect();
                for (p, key) in &keys {
                    assert!(
                        engines[p].instance(*key).is_some(),
                        "{lost:?}: {case}: lost {key} of partition {p}"
                    );
                }
            };
            fs::write(&current, &good).unwrap();
            recovers_all("a checkpoint above the hole");

            // Without the right counts at the hole's end nothing can be placed:
            // they are those of the seal before, or missing.
            let meta = |path: &PathBuf| {
                let mut meta = path.clone().into_os_string();
                meta.push(PP_META_SUFFIX);
                PathBuf::from(meta)
            };
            let counts = sealed
                .get(lost.end)
                .map_or_else(|| dir.join(PPHEAD_NAME), meta);
            let good_counts = fs::read(&counts).unwrap();
            fs::copy(meta(&sealed[lost.end - 1]), &counts).unwrap();
            for case in ["stale", "missing"] {
                if case == "missing" {
                    fs::remove_file(&counts).unwrap();
                }
                let err = recover_multi(&dir, &[0, 1], 2, None)
                    .err()
                    .unwrap_or_else(|| panic!("{lost:?}: {case} counts are refused"));
                assert!(err.to_string().contains("missing or wrong"), "{err}");
            }
            fs::write(&counts, good_counts).unwrap();

            // Compaction archives a segment before it removes it. An archive
            // that ends inside the hole does not fill it.
            damage(&current, false);
            for i in 0..lost.end {
                assert!(
                    recover_multi(&dir, &[0, 1], 2, None).is_err(),
                    "{lost:?}: {i} archived segments do not fill the hole"
                );
                let source = dir.join("source");
                fs::write(&source, &bytes[i]).unwrap();
                archive_cold_segment(&dir, &source, starts[i], ends[i]).unwrap();
            }
            recovers_all("the cold archive fills the hole");
            // The rebuilt state was checkpointed: it no longer needs the archive.
            for (_, _, path) in list_cold(&dir).unwrap() {
                fs::remove_file(path).unwrap();
            }
            recovers_all("the boot after");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4610: a seal's saved counts can be stale after a crash or a failed write.
    /// Compaction repairs them before it removes the segment they could be
    /// counted from, or keeps the segment. Recovery refuses stale ones.
    #[test]
    fn stale_saved_counts_never_place_the_events_after_a_compacted_prefix() {
        for successor_sealed in [false, true] {
            let dir = temp_dir(&format!("stale-counts-{successor_sealed}"));
            let mut keys = Vec::new();
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let seg = Arc::clone(&recovery.shared);
            let mut journals: Vec<_> = recovery
                .engines
                .into_iter()
                .map(|(p, e)| crate::journal::Journal::from_engine_shared(p, e, true, &writer))
                .collect();
            let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
            for j in &mut journals {
                j.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
            }
            let deploy = journals[0]
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            journals[1].install_deployment(&deploy).unwrap();
            let mut covered = Vec::new();
            for round in 0..2 {
                for (p, j) in journals.iter_mut().enumerate() {
                    let ev = j.apply_synced(Command::create_instance("demo")).unwrap();
                    keys.push((p, ev.iter().find_map(|e| e.instance_key()).unwrap()));
                }
                if round == 0 {
                    let mut entries = Vec::new();
                    for (p, j) in journals.iter_mut().enumerate() {
                        let (snap, c) = j.snapshot_and_rotate().unwrap();
                        covered.push(c);
                        entries.push((p as u64, c, snap));
                    }
                    write_multi_snapshot(&dir, entries).unwrap();
                } else if successor_sealed {
                    let _ = journals[0].snapshot_and_rotate().unwrap();
                }
            }
            let boundary = seg.sealed.lock().unwrap()[0].end;
            let counts = if successor_sealed {
                seg.pp_meta_path(boundary)
            } else {
                seg.pphead_path()
            };
            let right = fs::read(&counts).unwrap();
            let stale = || {
                fs::write(&counts, "0,0").unwrap();
                if !successor_sealed {
                    fs::write(seg.head_path(), "0").unwrap();
                }
            };

            // The counts cannot be written: the segment stays.
            stale();
            fs::remove_file(&counts).unwrap();
            fs::create_dir(&counts).unwrap();
            assert_eq!(compact_multi(&seg, &covered, &[u64::MAX; 2]), 0);
            fs::remove_dir(&counts).unwrap();

            stale();
            assert_eq!(compact_multi(&seg, &covered, &[u64::MAX; 2]), 1);
            assert_eq!(fs::read(&counts).unwrap(), right);
            drop(journals);
            drop(writer);

            let engines: std::collections::BTreeMap<u64, Engine> =
                recover_multi(&dir, &[0, 1], 2, None)
                    .expect("the repaired counts")
                    .engines
                    .into_iter()
                    .collect();
            for (p, key) in &keys {
                assert!(
                    engines[&(*p as u64)].instance(*key).is_some(),
                    "lost {key} of partition {p}"
                );
            }

            fs::write(&counts, "0,0").unwrap();
            let err = recover_multi(&dir, &[0, 1], 2, None)
                .err()
                .expect("stale counts are refused");
            assert!(err.to_string().contains("missing or wrong"), "{err}");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// A shared journal in `dir` of `rounds` sealed segments, each with an
    /// instance per partition, a checkpoint covering them, and one more round in
    /// the active segment. Returns the instances and the checkpoint's coverage.
    fn sealed_rounds(dir: &Path, rounds: usize) -> (Vec<(u64, u64)>, Vec<u64>) {
        let (writer, recovery) =
            crate::journal::SharedWriter::open_segmented(dir, &[0, 1], 2, None)
                .expect("open multi");
        let mut journals: Vec<_> = recovery
            .engines
            .into_iter()
            .map(|(p, e)| crate::journal::Journal::from_engine_shared(p, e, true, &writer))
            .collect();
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        for j in &mut journals {
            j.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
        }
        let deploy = journals[0]
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        journals[1].install_deployment(&deploy).unwrap();
        let (mut keys, mut covered) = (Vec::new(), Vec::new());
        for round in 0..=rounds {
            for (p, j) in journals.iter_mut().enumerate() {
                let ev = j.apply_synced(Command::create_instance("demo")).unwrap();
                keys.push((p as u64, ev.iter().find_map(|e| e.instance_key()).unwrap()));
            }
            if round < rounds {
                let mut entries = Vec::new();
                for (p, j) in journals.iter_mut().enumerate() {
                    let (snap, c) = j.snapshot_and_rotate().unwrap();
                    entries.push((p as u64, c, snap));
                }
                covered = entries.iter().map(|(_, c, _)| *c).collect();
                write_multi_snapshot(dir, entries).unwrap();
            }
        }
        assert_eq!(list_sealed(dir).unwrap().len(), rounds);
        (keys, covered)
    }

    /// Recovers the shared journal in `dir`, which must hold every key.
    fn recover_all(dir: &Path, keys: &[(u64, u64)], case: &str) -> MultiSegRecovery {
        let recovery =
            recover_multi(dir, &[0, 1], 2, None).unwrap_or_else(|e| panic!("{case}: {e}"));
        for (p, key) in keys {
            let engine = recovery.engines.iter().find(|(q, _)| q == p);
            assert!(
                engine.is_some_and(|(_, e)| e.instance(*key).is_some()),
                "{case}: lost {key} of partition {p}"
            );
        }
        recovery
    }

    /// #4610: a power loss undid some of a compaction's removals. The segment
    /// that came back has no counts, and a hole follows it. Recovery needs only
    /// the counts after the hole; the old segment serves no reads and goes with
    /// the next compaction.
    #[test]
    fn a_segment_below_a_hole_needs_no_saved_counts() {
        for lost_after in [2..3, 2..4] {
            let dir = temp_dir(&format!("hole-uncounted-{}", lost_after.end));
            let (keys, covered) = sealed_rounds(&dir, 4);
            let sealed = list_sealed(&dir).unwrap();
            let meta = |i: usize| {
                let mut path = sealed[i].1.clone().into_os_string();
                path.push(PP_META_SUFFIX);
                PathBuf::from(path)
            };
            for i in [0].into_iter().chain(lost_after.clone()) {
                fs::remove_file(&sealed[i].1).unwrap();
                fs::remove_file(meta(i)).unwrap();
            }
            fs::remove_file(meta(1)).unwrap();

            let case = format!("{lost_after:?}");
            let recovery = recover_all(&dir, &keys, &case);
            let expected = sealed.get(lost_after.end).map_or_else(
                || read_head(&dir.join(HEAD_NAME)).unwrap().unwrap(),
                |s| s.0,
            );
            assert_eq!(recovery.first_index, expected, "{case}");
            assert_eq!(recovery.pp_base.iter().sum::<u64>(), expected, "{case}");
            for from in 0..recovery.pp_base[0] {
                assert!(
                    read_partition_chunk(&recovery.shared, 0, from, from + 1).is_err(),
                    "{case}: served position {from} from below the hole"
                );
            }
            let left = sealed.len() - lost_after.end;
            assert_eq!(
                compact_multi(&recovery.shared, &covered, &[u64::MAX; 2]),
                1 + left
            );
            drop(recovery);
            assert!(list_sealed(&dir).unwrap().is_empty(), "{case}");
            recover_all(&dir, &keys, &case);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4610: compaction removes a segment only when the counts after it are
    /// durable, contents and name, whether they were stale or right but never
    /// synced. A power loss at any point, after any failed directory sync, leaves
    /// a journal that recovers everything.
    #[cfg(unix)]
    #[test]
    fn a_power_loss_during_compaction_never_loses_the_saved_counts() {
        let origin = temp_dir("power-compact-origin");
        let (keys, covered) = sealed_rounds(&origin, 3);
        let after = temp_dir("power-compact-after");
        let mut kept_by_a_failed_sync = false;
        for successor_sealed in [false, true] {
            for stale in [false, true] {
                // The counts read right or stale, and nobody synced them.
                for passes in 0..12 {
                    let case = format!("sealed={successor_sealed} stale={stale} {passes}");
                    let dir = temp_dir("power-compact");
                    fs::create_dir_all(&dir).unwrap();
                    for entry in fs::read_dir(&origin).unwrap().flatten() {
                        fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
                    }
                    let shared = recover_all(&dir, &keys, &case).shared;
                    let mut upto = covered.clone();
                    let mut counts = vec![shared.pphead_path(), shared.head_path()];
                    let sealed = shared.sealed.lock().unwrap().clone();
                    if successor_sealed {
                        upto.clone_from(&sealed[1].per_partition_end);
                    }
                    counts.extend(sealed[1..].iter().map(|s| shared.pp_meta_path(s.start)));
                    let recorder = crate::powerloss::Recorder::start(&dir);
                    for path in &counts {
                        let right = fs::read(path).unwrap();
                        fs::remove_file(path).unwrap();
                        let zero = if *path == shared.head_path() {
                            "0"
                        } else {
                            "0,0"
                        };
                        let bytes = if stale { zero.as_bytes() } else { &right };
                        fs::write(path, bytes).unwrap();
                    }
                    let fault = crate::durable_fs::sync_fault::arm_after(&dir, passes);
                    let removed = compact_multi(&shared, &upto, &[u64::MAX; 2]);
                    drop(fault);
                    kept_by_a_failed_sync |= removed == 0 && passes > 0;
                    let whole = if successor_sealed { 2 } else { 3 };
                    assert!(passes < 11 || removed == whole, "{case}: {removed}");
                    for image in recorder.take_images() {
                        image.restore(&after);
                        recover_all(&after, &keys, &format!("{case} {:?}", image.loss));
                    }
                    drop(recorder);
                    let _ = fs::remove_dir_all(&dir);
                }
            }
        }
        assert!(kept_by_a_failed_sync);
        let _ = fs::remove_dir_all(&origin);
        let _ = fs::remove_dir_all(&after);
    }

    /// #4610: a failed recovery directory sync stops the boot even when a staged
    /// base is waiting and every later sync would succeed.
    #[test]
    fn a_failed_recovery_sync_does_not_finish_a_staged_base() {
        let (snap, donor_key) = donor_snapshot("sync-staged-donor");
        for partition in [None, Some(0)] {
            let dir = temp_dir(&format!("sync-staged-{}", partition.is_some()));
            fs::create_dir_all(&dir).unwrap();
            let boot = || -> io::Result<bool> {
                Ok(match partition {
                    None => recover(&dir)?.0.instance(donor_key).is_some(),
                    Some(_) => recover_multi(&dir, &[0, 1], 2, None)?
                        .engines
                        .iter()
                        .any(|(p, e)| *p == 0 && e.instance(donor_key).is_some()),
                })
            };
            boot().unwrap();
            match partition {
                None => write_snapshot(&dir, snap.clone(), 0).unwrap(),
                Some(p) => write_multi_snapshot(&dir, vec![(p, 0, snap.clone())]).unwrap(),
            }
            let base = StagedBase::new(0, false, snap.clone(), None);
            stage_base(&dir, partition, &base).unwrap();
            publish_rebase_floor(&dir, partition, 0, base.id()).unwrap();
            let staged = dir.join(format!("{}{}", staged_base_prefix(partition), base.id()));
            {
                let _fault = crate::durable_fs::sync_fault::arm_once(&dir);
                let err = boot().expect_err("the sync failure is reported");
                assert!(err.to_string().contains("injected"), "{err}");
            }
            assert!(staged.exists(), "{partition:?}: the base was published");
            assert!(boot().unwrap(), "{partition:?}: the next boot finishes it");
            assert!(!staged.exists());
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4610, #4065: a rebase publishes its floor, then the barrier of the base
    /// snapshot fails, at a new name and over an older checkpoint. The base stays
    /// and matches the floor; recovery syncs the directory before it uses it.
    #[test]
    fn recovery_syncs_a_floor_matching_checkpoint_before_it_uses_it() {
        let (snap, _) = donor_snapshot("floor-sync-donor");
        for overwrite in [false, true] {
            let dir = temp_dir(&format!("floor-sync-{overwrite}"));
            fs::create_dir_all(&dir).unwrap();
            if overwrite {
                write_snapshot(&dir, snap.clone(), 0).unwrap();
            }
            write_rebase_floor(&dir, None, 0).unwrap();
            {
                // One sync precedes the rename: overwriting syncs the preserved
                // copy, and a first checkpoint the new incarnation file.
                let _fault = crate::durable_fs::sync_fault::arm_after(&dir, 1);
                write_snapshot(&dir, snap.clone(), 0).expect_err("the barrier fails");
                assert_eq!(snap_files(&dir).len(), 1, "the base stays");
                let err = recover(&dir).err().expect("recovery takes the barrier");
                assert!(err.to_string().contains("injected"), "{err}");
            }
            recover(&dir).expect("the base matches the floor");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4610: while the directory sync keeps failing, checkpoints under
    /// advancing names do not pile up, and the last durable one stays. The first
    /// success removes everything older.
    #[test]
    fn repeated_dir_sync_failures_do_not_accumulate_checkpoints() {
        let (snap, _) = donor_snapshot("accumulate-donor");
        let dir = temp_dir("accumulate");
        fs::create_dir_all(&dir).unwrap();
        // Every snapshot file, staging files and preserved copies included.
        let snapshots = || -> Vec<String> {
            fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with(SNAP_PREFIX))
                .collect()
        };
        write_snapshot(&dir, snap.clone(), 1).unwrap();
        let durable = snapshot_file(&dir);
        {
            let _fault = crate::durable_fs::sync_fault::arm(&dir);
            for covered in 2..8 {
                write_snapshot(&dir, snap.clone(), covered).expect_err("the barrier fails");
                assert!(durable.exists(), "the durable checkpoint is kept");
                let files = snapshots();
                assert!(files.len() <= 2, "{files:?} after checkpoint {covered}");
            }
        }
        write_snapshot(&dir, snap, 8).unwrap();
        assert_eq!(
            snapshots(),
            [format!("{SNAP_PREFIX}{:020}{SNAP_SUFFIX}", 8)]
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4610: the preserved copy of an overwritten checkpoint counts too. After an
    /// overwrite whose post-rename barrier failed, a checkpoint at a new name is
    /// refused until a barrier succeeds.
    #[test]
    fn an_overwrite_then_an_advance_keep_at_most_two_checkpoints() {
        let (snap, _) = donor_snapshot("overwrite-advance-donor");
        let dir = temp_dir("overwrite-advance");
        fs::create_dir_all(&dir).unwrap();
        write_snapshot(&dir, snap.clone(), 1).unwrap();
        {
            // The barrier of the preserved copy succeeds, the one after the
            // rename fails.
            let _fault = crate::durable_fs::sync_fault::arm_after(&dir, 1);
            write_snapshot(&dir, snap.clone(), 1).expect_err("the barrier fails");
            assert_eq!(list_checkpoints(&dir).unwrap().len(), 2);
            for covered in 2..4 {
                write_snapshot(&dir, snap.clone(), covered).expect_err("the barrier fails");
                assert_eq!(list_checkpoints(&dir).unwrap().len(), 2, "{covered}");
            }
        }
        // Once confirmed, the copy goes before the next body is written, so a
        // new failure leaves two again.
        {
            let _fault = crate::durable_fs::sync_fault::arm_after(&dir, 1);
            write_snapshot(&dir, snap.clone(), 4).expect_err("the barrier fails");
            let files = list_checkpoints(&dir).unwrap();
            let kept: Vec<_> = files.iter().map(|c| (c.covered, c.preserved)).collect();
            assert_eq!(kept, [(4, false), (1, false)]);
        }
        write_snapshot(&dir, snap, 5).unwrap();
        assert_eq!(list_checkpoints(&dir).unwrap().len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4610: a superseded checkpoint that cannot be removed counts too: no
    /// further one is written until it is gone.
    #[test]
    fn a_checkpoint_that_cannot_be_removed_blocks_the_next() {
        let (snap, _) = donor_snapshot("undeletable-donor");
        let dir = temp_dir("undeletable");
        fs::create_dir_all(&dir).unwrap();
        // `remove_file` fails on a directory on every platform.
        let stuck = dir.join(format!("{SNAP_PREFIX}{:020}{SNAP_SUFFIX}", 1));
        fs::create_dir(&stuck).unwrap();
        write_snapshot(&dir, snap.clone(), 2).expect("the new checkpoint is durable");
        write_snapshot(&dir, snap.clone(), 3).expect_err("two bodies are left");
        let covered = || -> Vec<u64> {
            let files = list_checkpoints(&dir).unwrap();
            files.iter().map(|c| c.covered).collect()
        };
        assert_eq!(covered(), [2, 1]);
        fs::remove_dir(&stuck).unwrap();
        write_snapshot(&dir, snap, 3).unwrap();
        assert_eq!(covered(), [3]);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: a legacy count-only floor stays readable (boundary-only check);
    /// a malformed one fails closed.
    #[test]
    fn rebase_floor_file_formats() {
        let dir = temp_dir("floor-format");
        fs::create_dir_all(&dir).unwrap();
        fs::write(rebase_floor_path(&dir, None), "7").unwrap();
        assert_eq!(
            read_rebase_floor(&dir, None).unwrap(),
            Some(RebaseFloor {
                covered: 7,
                id: None
            })
        );
        assert!(
            RebaseFloor {
                covered: 7,
                id: None
            }
            .satisfied_by(7, None)
        );
        assert!(
            !RebaseFloor {
                covered: 7,
                id: Some(1)
            }
            .satisfied_by(7, None)
        );
        assert!(
            RebaseFloor {
                covered: 7,
                id: Some(1)
            }
            .satisfied_by(8, None)
        );
        assert!(
            !RebaseFloor {
                covered: 7,
                id: Some(1)
            }
            .satisfied_by(6, Some(1))
        );
        for bad in ["", "x", "7 y", "7 1 2"] {
            fs::write(rebase_floor_path(&dir, None), bad).unwrap();
            assert!(read_rebase_floor(&dir, None).is_err(), "{bad:?}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: a periodic checkpoint that captured BEFORE a Raft snapshot was
    /// adopted must never publish OVER the adopted base. Deterministic
    /// interleaving (barriers, no sleeps): the periodic cycle captures under the
    /// gate, the adoption runs while the capture is in flight and must find the
    /// gate held, the stale publish lands, and only then does the adoption's
    /// base checkpoint run — so recovery sees the adopted state.
    #[test]
    fn periodic_checkpoint_cannot_publish_over_an_adopted_base() {
        use std::sync::Barrier;

        let dir = temp_dir("rebase-interleave");
        let (snap, donor_key) = donor_snapshot("rebase-interleave-donor");
        // Keep the exporter receiver alive so shared writes have a wired cell.
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        {
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, None)
                    .expect("open multi");
            let seg = Arc::clone(&recovery.shared);
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx, Arc::new(AtomicU64::new(0)));
            let _ = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            let _ = j0.apply_synced(Command::create_instance("demo")).unwrap();
            let j0 = Arc::new(Mutex::new(j0));
            let captured = Arc::new(Barrier::new(2));
            let adopted = Arc::new(Barrier::new(2));

            let periodic = {
                let (j0, seg, dir) = (Arc::clone(&j0), Arc::clone(&seg), dir.clone());
                let (captured, adopted) = (Arc::clone(&captured), Arc::clone(&adopted));
                std::thread::spawn(move || {
                    let _permit = seg.try_checkpoint_permit().expect("gate free");
                    // A capture-only stale read (no seal): the SharedWriter in
                    // this test has no exporter, so a real `snapshot_and_rotate`
                    // would block on the rotate reply — and the gate, not the
                    // seal, is what this interleaving exercises.
                    let stale = j0.lock().unwrap().try_engine_snapshot().unwrap();
                    let covered = 0;
                    captured.wait();
                    adopted.wait();
                    write_multi_snapshot(&dir, vec![(0, covered, stale)]).unwrap();
                })
            };

            captured.wait();
            j0.lock()
                .unwrap()
                .restore_engine_from_snapshot(snap)
                .expect("restore");
            assert!(
                seg.try_checkpoint_permit().is_none(),
                "the adoption must wait for the in-flight periodic cycle"
            );
            adopted.wait();
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let permit = rt.block_on(seg.checkpoint_permit());
            j0.lock()
                .unwrap()
                .checkpoint_base(Some(&permit))
                .expect("checkpoint base");
            drop(permit);
            periodic.join().unwrap();
        }
        let recovery = recover_multi(&dir, &[0, 1], 2, None).expect("recover");
        let engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        assert!(
            engines[&0].instance(donor_key).is_some(),
            "adopted base survives"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4500: a member killed at ANY step of an adoption boots again, on one
    /// whole state: the old one until the rebase floor is durable, the adopted
    /// one from then on. It never pairs adopted variables with the old control
    /// state (#1405), in both the lean and the full multi-partition layout.
    #[test]
    fn an_adoption_killed_at_any_step_recovers_one_whole_state() {
        use crate::journal::{BaseStep, FAIL_AFTER_BASE_STEP};
        for lean in [true, false] {
            for step in [
                BaseStep::Staged,
                BaseStep::Floor,
                BaseStep::Varstore,
                BaseStep::Snapshot,
            ] {
                // The first adoption has no published snapshot under it; a
                // later one has an older checkpoint at the same boundary.
                for checkpointed in [false, true] {
                    let case = format!("lean={lean} {step:?} checkpointed={checkpointed}");
                    let dir = temp_dir("adopt-kill");
                    let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
                    // On disk, and closed and reopened between the kill and
                    // each boot: what a boot reads is what the file holds.
                    let open_vars = || lean.then(|| open_var_store(&dir));
                    let (snap, donor_key, mut donor_vars) =
                        donor_snapshot_with_vars("adopt-kill-donor");
                    let old_key;
                    {
                        let varstore = open_vars();
                        let (writer, recovery) = crate::journal::SharedWriter::open_segmented(
                            &dir,
                            &[0, 1],
                            2,
                            varstore.as_deref(),
                        )
                        .expect("open multi");
                        let mut engines: std::collections::BTreeMap<u64, Engine> =
                            recovery.engines.into_iter().collect();
                        let mut j0 = crate::journal::Journal::from_engine_shared(
                            0,
                            engines.remove(&0).unwrap(),
                            true,
                            &writer,
                        );
                        j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
                        if let Some(vs) = &varstore {
                            j0.set_varstore(Arc::clone(vs));
                        }
                        let _ = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
                        // Past the donor's three keys, so the old state's
                        // instance is not in the adopted one.
                        old_key = (0..4)
                            .map(|_| {
                                j0.apply_synced(Command::create_instance("demo"))
                                    .unwrap()
                                    .iter()
                                    .find_map(|e| e.instance_key())
                                    .unwrap()
                            })
                            .last()
                            .unwrap();
                        if checkpointed {
                            let seg = j0.seg_shared().expect("segmented");
                            let permit = seg.try_checkpoint_permit().expect("gate free");
                            j0.checkpoint_base(Some(&permit)).expect("old base");
                        }
                        let seg = j0.seg_shared().expect("segmented");
                        let permit = seg.try_checkpoint_permit().expect("gate free");
                        FAIL_AFTER_BASE_STEP.with(|f| f.set(Some(step)));
                        let res = j0.adopt_snapshot_as_base(snap, Some(&permit));
                        FAIL_AFTER_BASE_STEP.with(|f| f.set(None));
                        assert!(res.is_err(), "{case}: injected crash");
                        assert_eq!(pending_reseeds(&dir, 0).unwrap().len(), 1, "{case}");
                        drop((j0, writer));
                        close_var_store(varstore);
                    }
                    match (step, open_vars()) {
                        // Recovery can be killed at each of its own steps too.
                        (BaseStep::Floor | BaseStep::Varstore, opened) => {
                            close_var_store(opened);
                            for again in [BaseStep::Varstore, BaseStep::Snapshot] {
                                let varstore = open_vars();
                                FAIL_AFTER_BASE_STEP.with(|f| f.set(Some(again)));
                                let res = recover_multi(&dir, &[0, 1], 2, varstore.as_deref());
                                FAIL_AFTER_BASE_STEP.with(|f| f.set(None));
                                assert!(res.is_err(), "{case}: boot killed at {again:?}");
                                close_var_store(varstore);
                            }
                        }
                        // The base is published: its old variable delta must
                        // not be applied over newer variables.
                        (BaseStep::Snapshot, Some(vs)) => {
                            let newer = nanobpmn_engine_core::Value::Bool(true);
                            Arc::make_mut(&mut donor_vars).insert("newer".into(), newer);
                            let (_, bases) = load_multi_snapshot_based(&dir).unwrap().unwrap();
                            vs.checkpoint(0, bases[&0].0, &[(donor_key, &donor_vars)], &[])
                                .unwrap();
                            close_var_store(Some(vs));
                        }
                        (_, opened) => close_var_store(opened),
                    }
                    // The second pass proves the finished base is itself durable.
                    for boot in 1..=2 {
                        let varstore = open_vars();
                        let recovery = recover_multi(&dir, &[0, 1], 2, varstore.as_deref())
                            .unwrap_or_else(|e| panic!("{case}: boot {boot}: {e}"));
                        let engine = &recovery.engines.iter().find(|(p, _)| *p == 0).unwrap().1;
                        assert_eq!(
                            engine.instance(old_key).is_some(),
                            step == BaseStep::Staged,
                            "{case}: boot {boot}: the old state is whole or gone"
                        );
                        if step != BaseStep::Staged {
                            assert_eq!(
                                engine.instance(donor_key).map(|i| i.variables.clone()),
                                Some(donor_vars.clone()),
                                "{case}: boot {boot}: the adopted state is whole"
                            );
                        }
                        let markers = pending_reseeds(&dir, 0).unwrap();
                        assert_eq!(markers.len(), 1, "{case}: boot {boot}");
                        for marker in markers {
                            assert_eq!(
                                reseed_is_based(&marker),
                                step != BaseStep::Staged,
                                "{case}: boot {boot}: the read model may reconcile against \
                                 the adopted state only"
                            );
                        }
                        let staged = fs::read_dir(&dir).unwrap().flatten().any(|e| {
                            e.file_name()
                                .to_string_lossy()
                                .starts_with(STAGED_BASE_PREFIX)
                        });
                        assert!(!staged, "{case}: boot {boot}: no staged base is left");
                        drop(recovery);
                        close_var_store(varstore);
                    }
                    let _ = fs::remove_dir_all(&dir);
                }
            }
        }
    }

    /// What a power loss right now leaves of the active segment in the
    /// directory `recorder` watches.
    #[cfg(unix)]
    fn active_after_power_loss(recorder: &crate::powerloss::Recorder) -> Option<Vec<u8>> {
        let images = recorder.take_images();
        let lost = images
            .iter()
            .rfind(|i| i.loss == crate::powerloss::Loss::Everything)
            .unwrap();
        lost.files.get(ACTIVE_NAME).map(|b| b.to_vec())
    }

    /// #4563: a segment whose creation was never made durable, because the
    /// process died before the directory sync or because that sync failed, is
    /// made durable by the next open, before any event is acknowledged.
    #[cfg(unix)]
    #[test]
    fn reopening_a_segment_makes_its_name_durable() {
        for failed in [false, true] {
            let dir = temp_dir("segment-name");
            let recorder = crate::powerloss::Recorder::start(&dir);
            let shared = SegShared::legacy(dir.join(ACTIVE_NAME));
            if failed {
                recorder.break_dir_syncs(true);
                assert!(ActiveSegment::open(Arc::clone(&shared)).is_err());
                recorder.break_dir_syncs(false);
            } else {
                File::create(dir.join(ACTIVE_NAME)).unwrap();
            }
            assert_eq!(active_after_power_loss(&recorder), None);
            let mut seg = ActiveSegment::open(shared).unwrap();
            seg.write_all(b"{}\n", 1).unwrap();
            seg.fsync().unwrap();
            let kept = active_after_power_loss(&recorder);
            assert_eq!(kept.as_deref(), Some(&b"{}\n"[..]), "failed={failed}");
            drop(recorder);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4563: every journal file published by a create or rename reports a
    /// failed directory sync, so no caller relies on a name a power loss drops.
    #[cfg(unix)]
    #[test]
    fn a_failed_directory_sync_is_never_swallowed() {
        let dir = temp_dir("dir-sync-fails");
        let recorder = crate::powerloss::Recorder::start(&dir);
        let mut seg = ActiveSegment::open(SegShared::legacy(dir.join(ACTIVE_NAME))).unwrap();
        seg.write_all(b"{}\n", 1).unwrap();
        let base = StagedBase::new(1, false, demo_snapshot(), None);
        let hot = dir.join("hot");
        fs::write(&hot, b"{}\n").unwrap();
        recorder.break_dir_syncs(true);
        let failures = [
            ("staged base", stage_base(&dir, None, &base)),
            ("rebase floor", publish_rebase_floor(&dir, None, 1, 7)),
            ("backfill floor", raise_backfill_floor(&dir, None, 1)),
            ("incarnation", read_or_init_incarnation(&dir).map(drop)),
            ("cold segment", archive_cold_segment(&dir, &hot, 0, 1)),
            // The hot segment is deleted once this succeeds, so a cold file
            // left by the failure above still needs its sync.
            ("cold segment again", archive_cold_segment(&dir, &hot, 0, 1)),
            ("seal", seg.seal().map(drop)),
        ];
        let swallowed: Vec<_> = failures
            .iter()
            .filter(|(_, r)| r.is_ok())
            .map(|(what, _)| what)
            .collect();
        assert!(swallowed.is_empty(), "swallowed: {swallowed:?}");
        drop((seg, recorder));
        let _ = fs::remove_dir_all(&dir);
    }

    /// A directory holding a journaled old state in two partitions, for the
    /// interrupted-adoption tests of #4563, and what its adoption brings in.
    #[cfg(unix)]
    struct AdoptionCase {
        lean: bool,
        /// Whether an older checkpoint at the adoption's boundary exists.
        checkpointed: bool,
        old_key: u64,
        donor_key: u64,
        donor_vars: Arc<std::collections::BTreeMap<String, nanobpmn_engine_core::Value>>,
    }

    /// The one whole state a boot recovered.
    #[cfg(unix)]
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Whole {
        Old,
        Adopted,
    }

    #[cfg(unix)]
    impl AdoptionCase {
        fn old_vars() -> std::collections::BTreeMap<String, nanobpmn_engine_core::Value> {
            let old = nanobpmn_engine_core::Value::Str("old".into());
            [("origin".to_string(), old)].into()
        }

        /// Journals the old state in `dir`, then adopts the donor's snapshot,
        /// failing after `fail_after` if set. `before_adoption` runs in between.
        fn run(
            dir: &Path,
            lean: bool,
            checkpointed: bool,
            fail_after: Option<crate::journal::BaseStep>,
            before_adoption: impl FnOnce(),
        ) -> Self {
            let (case, adopted) =
                Self::try_run(dir, lean, checkpointed, fail_after, before_adoption);
            assert_eq!(adopted.is_err(), fail_after.is_some(), "{adopted:?}");
            case
        }

        /// [`run`](Self::run), returning how the adoption ended.
        fn try_run(
            dir: &Path,
            lean: bool,
            checkpointed: bool,
            fail_after: Option<crate::journal::BaseStep>,
            before_adoption: impl FnOnce(),
        ) -> (Self, io::Result<()>) {
            use crate::journal::FAIL_AFTER_BASE_STEP;
            let (snap, donor_key, donor_vars) = donor_snapshot_with_vars("adopt-power-donor");
            let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
            fs::create_dir_all(dir).unwrap();
            let varstore = lean.then(|| {
                let uri = crate::powerloss::store_uri(&dir.join("var-store.sqlite"));
                Arc::new(crate::varstore::VarStore::open(Some(&uri)).expect("open var store"))
            });
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(dir, &[0, 1], 2, varstore.as_deref())
                    .expect("open multi");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx, Arc::new(AtomicU64::new(0)));
            if let Some(vs) = &varstore {
                j0.set_varstore(Arc::clone(vs));
            }
            let _ = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            // Past the donor's keys, so the old state's instance is not in the
            // adopted one.
            let old_key = (0..4)
                .map(|_| {
                    j0.apply_synced(Command::create_instance_with("demo", Self::old_vars()))
                        .unwrap()
                        .iter()
                        .find_map(|e| e.instance_key())
                        .unwrap()
                })
                .last()
                .unwrap();
            let seg = j0.seg_shared().expect("segmented");
            let permit = seg.try_checkpoint_permit().expect("gate free");
            if checkpointed {
                j0.checkpoint_base(Some(&permit)).expect("old base");
            }
            before_adoption();
            FAIL_AFTER_BASE_STEP.with(|f| f.set(fail_after));
            let adopted = j0.adopt_snapshot_as_base(snap, Some(&permit));
            FAIL_AFTER_BASE_STEP.with(|f| f.set(None));
            drop((permit, j0, writer));
            close_var_store(varstore);
            let case = Self {
                lean,
                checkpointed,
                old_key,
                donor_key,
                donor_vars,
            };
            (case, adopted)
        }

        /// Boots `dir` twice, as the second boot proves the first one's result
        /// is itself complete. Both must recover the same whole state.
        fn boot(&self, dir: &Path, case: &str) -> Whole {
            let case = format!(
                "lean={} checkpointed={} {case}",
                self.lean, self.checkpointed
            );
            let boots = [1, 2].map(|boot| {
                let varstore = self.lean.then(|| open_var_store(dir));
                let recovery = recover_multi(dir, &[0, 1], 2, varstore.as_deref())
                    .unwrap_or_else(|e| panic!("{case}: boot {boot}: {e}"));
                let engine = &recovery.engines.iter().find(|(p, _)| *p == 0).unwrap().1;
                let vars = |key| engine.instance(key).map(|i| i.variables.as_ref().clone());
                let whole = match (vars(self.old_key), vars(self.donor_key)) {
                    // The old state has an instance under the donor's key too.
                    (Some(old), Some(other)) => {
                        assert_eq!(old, Self::old_vars(), "{case}: boot {boot}");
                        assert_eq!(other, Self::old_vars(), "{case}: boot {boot}");
                        Whole::Old
                    }
                    (None, Some(donor)) => {
                        assert_eq!(&donor, self.donor_vars.as_ref(), "{case}: boot {boot}");
                        Whole::Adopted
                    }
                    other => panic!("{case}: boot {boot}: neither state is whole: {other:?}"),
                };
                let based: Vec<bool> = pending_reseeds(dir, 0)
                    .unwrap()
                    .iter()
                    .map(|m| reseed_is_based(m))
                    .collect();
                match whole {
                    // The marker precedes the adoption, so it may be absent.
                    Whole::Old => assert!(!based.contains(&true), "{case}: boot {boot}"),
                    Whole::Adopted => assert_eq!(based, [true], "{case}: boot {boot}"),
                }
                drop(recovery);
                close_var_store(varstore);
                whole
            });
            assert_eq!(boots[0], boots[1], "{case}: the second boot agrees");
            boots[0]
        }

        /// Boots every disk in `images`; returns each one's step and state.
        fn boot_images(
            &self,
            images: &[crate::powerloss::Image],
            case: &str,
        ) -> Vec<(Option<String>, Whole)> {
            let dir = temp_dir("adopt-power-boot");
            let states = images
                .iter()
                .enumerate()
                .map(|(i, image)| {
                    image.restore(&dir);
                    let what =
                        format!("{case} image {i}: {:?} after {:?}", image.loss, image.after);
                    (image.after.clone(), self.boot(&dir, &what))
                })
                .collect();
            let _ = fs::remove_dir_all(&dir);
            states
        }
    }

    /// #4563: a power loss at ANY moment of an adoption, which loses every write
    /// not yet synced, still leaves one whole state to boot: the old one until
    /// the rebase floor is durable, the adopted one from then on, never missing
    /// or old variables.
    #[cfg(unix)]
    #[test]
    fn a_power_loss_at_any_moment_of_an_adoption_recovers_one_whole_state() {
        for lean in [true, false] {
            for checkpointed in [false, true] {
                let dir = temp_dir("adopt-power");
                let recorder = crate::powerloss::Recorder::start(&dir);
                let case = AdoptionCase::run(&dir, lean, checkpointed, None, || {
                    recorder.take_images();
                });
                let images = recorder.take_images();
                drop(recorder);
                let states = case.boot_images(&images, "adoption");
                for (after, whole) in &states {
                    let expected = match after.as_deref() {
                        None => Some(Whole::Old),
                        // The floor becomes durable somewhere in this step.
                        Some("Staged") => None,
                        Some("Floor" | "Varstore" | "Snapshot") => Some(Whole::Adopted),
                        Some(step) => panic!("unknown step {step}"),
                    };
                    assert!(expected.is_none_or(|e| e == *whole), "{after:?}: {whole:?}");
                }
                for step in ["Staged", "Floor", "Varstore", "Snapshot"] {
                    let seen = |(after, _): &(Option<String>, _)| after.as_deref() == Some(step);
                    assert!(states.iter().any(seen), "no image after {step}");
                }
                let _ = fs::remove_dir_all(&dir);
            }
        }
    }

    /// #4625: a failed directory sync of the staged base or of the rebase floor
    /// stops the adoption before it touches the variable store or the old
    /// snapshot. The next boot, also after a power loss that drops the unsynced
    /// name, recovers one whole state.
    #[cfg(unix)]
    #[test]
    fn a_failed_directory_sync_stops_an_adoption_before_it_changes_any_state() {
        use crate::durable_fs::sync_fault;
        use crate::journal::BaseStep;
        for lean in [true, false] {
            for checkpointed in [false, true] {
                for (step, expected) in [
                    (BaseStep::Staged, Whole::Old),
                    (BaseStep::Floor, Whole::Adopted),
                ] {
                    let what = format!("lean={lean} checkpointed={checkpointed} {step:?}");
                    // The step's own sync is the last one before it is reached.
                    let dir = temp_dir("adopt-sync-count");
                    let mut counter = None;
                    AdoptionCase::run(&dir, lean, checkpointed, Some(step), || {
                        counter = Some(sync_fault::count(&dir));
                    });
                    let syncs = counter.expect("counted").counted();
                    let _ = fs::remove_dir_all(&dir);

                    let dir = temp_dir("adopt-sync-fails");
                    // What an adoption must not touch before its floor is durable.
                    let state = || {
                        let vars = lean.then(|| {
                            let store = open_var_store(&dir);
                            (store.position(0).unwrap(), store.load_all())
                        });
                        (vars, fs::read(dir.join(MULTI_SNAP_NAME)).ok())
                    };
                    let recorder = crate::powerloss::Recorder::start(&dir);
                    let (mut fault, mut before) = (None, None);
                    let (case, adopted) =
                        AdoptionCase::try_run(&dir, lean, checkpointed, None, || {
                            before = Some(state());
                            recorder.take_images();
                            fault = Some(sync_fault::arm_nth(&dir, syncs - 1));
                        });
                    drop(fault);
                    let images = recorder.take_images();
                    drop(recorder);

                    let err = adopted.expect_err(&what).to_string();
                    assert!(
                        err.contains("injected directory sync failure"),
                        "{what}: {err}"
                    );
                    // The failed sync was the one meant: its file is in place, and
                    // no floor is but the one an older checkpoint left.
                    let staged = fs::read_dir(&dir).unwrap().flatten().any(|e| {
                        let name = e.file_name();
                        name.to_string_lossy()
                            .starts_with(&staged_base_prefix(Some(0)))
                    });
                    assert!(staged, "{what}: the staged base is kept");
                    assert_eq!(
                        rebase_floor_path(&dir, Some(0)).exists(),
                        step == BaseStep::Floor || checkpointed,
                        "{what}: the rebase floor"
                    );
                    assert!(before == Some(state()), "{what}: the old state changed");

                    case.boot_images(&images, &what);
                    assert_eq!(case.boot(&dir, &what), expected, "{what}");
                    let _ = fs::remove_dir_all(&dir);
                }
            }
        }
    }

    /// #4563: the same for a power loss while a BOOT finishes the adoption.
    #[cfg(unix)]
    #[test]
    fn a_power_loss_while_a_boot_finishes_an_adoption_keeps_the_adopted_state() {
        use crate::journal::BaseStep;
        for lean in [true, false] {
            let dir = temp_dir("adopt-power-resume");
            let case = AdoptionCase::run(&dir, lean, true, Some(BaseStep::Floor), || {});
            let recorder = crate::powerloss::Recorder::start(&dir);
            let varstore = lean.then(|| {
                let uri = crate::powerloss::store_uri(&dir.join("var-store.sqlite"));
                Arc::new(crate::varstore::VarStore::open(Some(&uri)).expect("open var store"))
            });
            drop(recover_multi(&dir, &[0, 1], 2, varstore.as_deref()).expect("finishes"));
            let images = recorder.take_images();
            close_var_store(varstore);
            drop(recorder);
            let states = case.boot_images(&images, "resumed adoption");
            for step in ["Varstore", "Snapshot"] {
                let seen = |(after, _): &(Option<String>, _)| after.as_deref() == Some(step);
                assert!(states.iter().any(seen), "no image after {step}");
            }
            assert!(states.iter().all(|(_, whole)| *whole == Whole::Adopted));
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4563: a build that does not know the staged base (here: it is hidden)
    /// refuses an adoption interrupted after the rebase floor and changes no
    /// file, so this build still finishes it. `downgrade_refusal_e2e.rs` checks
    /// the same with a real previous release.
    #[cfg(unix)]
    #[test]
    fn a_build_without_staged_bases_refuses_an_interrupted_adoption_unharmed() {
        let files = |dir: &Path| -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
            let paths = fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
            paths
                // SQLite's own files may change when the store is opened.
                .filter(|p| !p.to_string_lossy().contains("var-store.sqlite"))
                .map(|p| (p.clone(), fs::read(&p).unwrap()))
                .collect()
        };
        for lean in [true, false] {
            let dir = temp_dir("adopt-hidden-stage");
            let floor = Some(crate::journal::BaseStep::Floor);
            let case = AdoptionCase::run(&dir, lean, true, floor, || {});
            let staged = files(&dir)
                .into_keys()
                .find(|p| p.to_string_lossy().contains(STAGED_BASE_PREFIX))
                .expect("a staged base");
            let hidden = dir.with_extension("hidden");
            fs::rename(&staged, &hidden).unwrap();
            let before = files(&dir);
            let varstore = lean.then(|| open_var_store(&dir));
            let refused = recover_multi(&dir, &[0, 1], 2, varstore.as_deref());
            let err = refused.err().expect("must refuse").to_string();
            assert!(
                err.contains("rebased onto an adopted Raft snapshot"),
                "{err}"
            );
            close_var_store(varstore);
            assert_eq!(files(&dir), before, "the refusal changed a file");
            fs::rename(&hidden, &staged).unwrap();
            assert_eq!(case.boot(&dir, "after the refusal"), Whole::Adopted);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4500 review: when the durable commit of the adopted variables fails, the
    /// adoption stops there: the staged base, the only durable copy of those
    /// variables, and the old snapshot stay in place, and the next boot finishes
    /// the adoption with the adopted variables.
    #[test]
    fn a_failed_durable_variable_commit_keeps_the_staged_base() {
        let dir = temp_dir("adopt-commit-fails");
        let (snap, donor_key, donor_vars) = donor_snapshot_with_vars("adopt-commit-fails-donor");
        let staged = || {
            let names = fs::read_dir(&dir).unwrap().flatten().map(|e| e.file_name());
            names
                .filter(|n| n.to_string_lossy().starts_with(STAGED_BASE_PREFIX))
                .count()
        };
        let old_snapshot;
        {
            let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
            let varstore = open_var_store(&dir);
            let (writer, recovery) =
                crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, Some(&varstore))
                    .expect("open multi");
            let mut engines: std::collections::BTreeMap<u64, Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = crate::journal::Journal::from_engine_shared(
                0,
                engines.remove(&0).unwrap(),
                true,
                &writer,
            );
            j0.set_exporter(tx, Arc::new(AtomicU64::new(0)));
            j0.set_varstore(Arc::clone(&varstore));
            let _ = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            let seg = j0.seg_shared().expect("segmented");
            let permit = seg.try_checkpoint_permit().expect("gate free");
            j0.checkpoint_base(Some(&permit)).expect("old base");
            old_snapshot = fs::read(dir.join(MULTI_SNAP_NAME)).unwrap();

            varstore.fail_commits(true);
            let res = j0.adopt_snapshot_as_base(snap, Some(&permit));
            varstore.fail_commits(false);
            assert!(res.is_err(), "the commit failure is reported");
            assert_eq!(
                varstore.commit_synchronous().last(),
                Some(&2),
                "the adoption commits at synchronous=FULL"
            );
            drop((permit, j0, writer));
            close_var_store(Some(varstore));
        }
        let assert_untouched = |when: &str| {
            assert_eq!(staged(), 1, "{when}: the staged base is kept");
            let now = fs::read(dir.join(MULTI_SNAP_NAME)).unwrap();
            assert!(now == old_snapshot, "{when}: the old snapshot is untouched");
        };
        assert_untouched("live adoption");

        // The same failure while a boot finishes the adoption.
        let varstore = open_var_store(&dir);
        varstore.fail_commits(true);
        assert!(recover_multi(&dir, &[0, 1], 2, Some(&varstore)).is_err());
        varstore.fail_commits(false);
        close_var_store(Some(varstore));
        assert_untouched("resumed adoption");

        for boot in 1..=2 {
            let varstore = open_var_store(&dir);
            let recovery = recover_multi(&dir, &[0, 1], 2, Some(&varstore)).expect("recovers");
            let engine = &recovery.engines.iter().find(|(p, _)| *p == 0).unwrap().1;
            assert_eq!(
                engine.instance(donor_key).map(|i| i.variables.clone()),
                Some(donor_vars.clone()),
                "boot {boot}: the adopted variables are whole"
            );
            assert_eq!(staged(), 0, "boot {boot}: the adoption is finished");
            drop(recovery);
            close_var_store(Some(varstore));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4500 review: a checkpointed base holds the variables of instances that
    /// are spilled when it is taken. Their only copy is a pending var-store row,
    /// which recovery discards, and the base covers the events that set them.
    #[test]
    fn an_interrupted_base_checkpoint_keeps_spilled_variables() {
        use nanobpmn_engine_core::Value;

        use crate::journal::{BaseStep, FAIL_AFTER_BASE_STEP};
        let vars = |v: &str| {
            std::collections::BTreeMap::from([("state".to_string(), Value::Str(v.into()))])
        };
        for step in [
            BaseStep::Staged,
            BaseStep::Floor,
            BaseStep::Varstore,
            BaseStep::Snapshot,
        ] {
            let dir = temp_dir(&format!("base-spilled-{step:?}"));
            let key;
            {
                let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
                let varstore = open_var_store(&dir);
                let (writer, recovery) =
                    crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, Some(&varstore))
                        .expect("open multi");
                let mut engines: std::collections::BTreeMap<u64, Engine> =
                    recovery.engines.into_iter().collect();
                let mut j0 = crate::journal::Journal::from_engine_shared(
                    0,
                    engines.remove(&0).unwrap(),
                    true,
                    &writer,
                );
                j0.set_exporter(tx, Arc::new(AtomicU64::new(0)));
                j0.set_varstore(Arc::clone(&varstore));
                let _ = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
                let created = j0
                    .apply_synced(Command::create_instance_with("demo", vars("old")))
                    .unwrap();
                key = created.iter().find_map(|e| e.instance_key()).unwrap();
                let seg = j0.seg_shared().expect("segmented");
                let permit = seg.try_checkpoint_permit().expect("gate free");
                j0.checkpoint_base(Some(&permit)).expect("old base");

                let _ = j0
                    .apply_synced(Command::set_variables(key, vars("new")))
                    .unwrap();
                assert_eq!(j0.shed_variables(0), 1, "the updated instance is spilled");
                FAIL_AFTER_BASE_STEP.with(|f| f.set(Some(step)));
                let res = j0.checkpoint_base(Some(&permit));
                FAIL_AFTER_BASE_STEP.with(|f| f.set(None));
                assert!(res.is_err(), "{step:?}: the crash is injected");
                drop((permit, j0, writer));
                close_var_store(Some(varstore));
            }
            for boot in 1..=2 {
                let varstore = open_var_store(&dir);
                let recovery = recover_multi(&dir, &[0, 1], 2, Some(&varstore)).expect("recovers");
                let engine = &recovery.engines.iter().find(|(p, _)| *p == 0).unwrap().1;
                assert_eq!(
                    engine.instance(key).map(|i| (*i.variables).clone()),
                    Some(vars("new")),
                    "{step:?}: boot {boot}: the spilled update is kept"
                );
                drop(recovery);
                close_var_store(Some(varstore));
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #4500: the single-partition layout finishes an interrupted adoption too,
    /// and a staged base that does not carry the floor's identity is never used.
    #[test]
    fn only_the_base_the_floor_names_is_finished() {
        let dir = temp_dir("staged-single");
        fs::create_dir_all(&dir).unwrap();
        let (snap, donor_key) = donor_snapshot("staged-single-donor");
        let base = StagedBase::new(0, false, snap.clone(), None);
        let id = base.id();
        stage_base(&dir, None, &base).unwrap();
        write_rebase_floor(&dir, None, 0).unwrap();
        let err = recover(&dir).err().expect("another adoption's base");
        assert!(
            err.to_string()
                .contains("rebased onto an adopted Raft snapshot"),
            "{err}"
        );
        publish_rebase_floor(&dir, None, 0, id).unwrap();
        let (engine, _) = recover(&dir).expect("the floor's own base");
        assert!(engine.instance(donor_key).is_some());

        // A base of another format, a torn one, or one that is not the base the
        // floor names fails closed before any state is touched.
        for (from, to) in [
            ("\"format_version\":", "\"format_version\":9"),
            ("{", ""),
            ("\"covered\":1", "\"covered\":2"),
            ("\"id\":", "\"id\":1"),
        ] {
            let mut base = StagedBase::new(1, false, snap.clone(), None);
            // Short enough to stay a valid u64 with a digit put before it.
            base.id %= 1_000_000_000_000;
            stage_base(&dir, None, &base).unwrap();
            publish_rebase_floor(&dir, None, 1, base.id()).unwrap();
            let path = dir.join(format!("{}{}", staged_base_prefix(None), base.id()));
            let text = fs::read_to_string(&path).unwrap();
            assert!(text.contains(from), "{from}");
            fs::write(&path, text.replacen(from, to, 1)).unwrap();
            let err = recover(&dir).err().expect("unusable base");
            assert!(
                err.to_string().contains("staged Raft snapshot base"),
                "{from}: {err}"
            );
            let (_, covered, _) = load_latest_snapshot_based(&dir).unwrap().unwrap();
            assert_eq!(covered, 0, "{from}: the published snapshot is untouched");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    fn state_vars(v: &str) -> std::collections::BTreeMap<String, nanobpmn_engine_core::Value> {
        std::collections::BTreeMap::from([(
            "state".to_string(),
            nanobpmn_engine_core::Value::Str(v.into()),
        )])
    }

    /// Boots partition 0 of a two-partition lean journal at `dir`, runs `f` on
    /// it, then ends the process: the journal and the var store are closed.
    fn with_lean_journal<T>(
        dir: &Path,
        f: impl FnOnce(&mut crate::journal::Journal, &crate::varstore::VarStore) -> T,
    ) -> T {
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        let varstore = open_var_store(dir);
        let (writer, recovery) =
            crate::journal::SharedWriter::open_segmented(dir, &[0, 1], 2, Some(&varstore))
                .expect("open multi");
        let engine = recovery.engines.into_iter().find(|(p, _)| *p == 0);
        let mut j0 =
            crate::journal::Journal::from_engine_shared(0, engine.unwrap().1, true, &writer);
        j0.set_exporter(tx, Arc::new(AtomicU64::new(0)));
        j0.set_varstore(Arc::clone(&varstore));
        let out = f(&mut j0, &varstore);
        drop((j0, writer));
        close_var_store(Some(varstore));
        out
    }

    /// The periodic lean checkpoint of partition 0, as the maintenance tick runs
    /// it. Returns whether it was published.
    fn lean_tick(
        dir: &Path,
        journal: &mut crate::journal::Journal,
        varstore: &crate::varstore::VarStore,
    ) -> bool {
        let (snap, covered, upserts, forgets) = journal.snapshot_and_rotate_lean().unwrap();
        let ups: Vec<_> = upserts.iter().map(|(k, v)| (*k, v.as_ref())).collect();
        if varstore.checkpoint(0, covered, &ups, &forgets).is_err() {
            journal.requeue_lean_delta(&upserts, &forgets);
            return false;
        }
        write_multi_snapshot_lean(dir, vec![(0, covered, snap)], varstore, &mut || Ok(())).unwrap();
        true
    }

    fn create_with(journal: &mut crate::journal::Journal, v: &str) -> u64 {
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let events = journal
            .apply_synced(Command::create_instance_with("demo", state_vars(v)))
            .unwrap();
        events.iter().find_map(|e| e.instance_key()).unwrap()
    }

    fn recovered_vars(
        dir: &Path,
        varstore: Option<&crate::varstore::VarStore>,
        key: u64,
    ) -> io::Result<std::collections::BTreeMap<String, nanobpmn_engine_core::Value>> {
        let recovery = recover_multi(dir, &[0, 1], 2, varstore)?;
        let engine = &recovery.engines.iter().find(|(p, _)| *p == 0).unwrap().1;
        Ok((*engine.instance(key).expect("instance").variables).clone())
    }

    /// Rewrites the combined snapshot as a build that did not record
    /// `control_only` wrote it.
    fn strip_control_only(dir: &Path) {
        let path = dir.join(MULTI_SNAP_NAME);
        let text = fs::read_to_string(&path).unwrap();
        let old = text
            .replace(",\"control_only\":true", "")
            .replace(",\"control_only\":false", "");
        assert_ne!(text, old, "the snapshot records its mode");
        fs::write(&path, old).unwrap();
    }

    /// #4561: a power loss can leave the var store older than the control-only
    /// snapshot that relies on it. Recovery must refuse, never return missing or
    /// old variables, whatever build wrote the snapshot.
    #[test]
    fn a_var_store_behind_its_lean_snapshot_is_refused() {
        let dir = temp_dir("lean-store-behind");
        let store = dir.join("var-store.sqlite");
        let (old, new) = (dir.join("old.sqlite"), dir.join("new.sqlite"));
        let key = with_lean_journal(&dir, |j, vs| {
            let key = create_with(j, "old");
            assert!(lean_tick(&dir, j, vs));
            key
        });
        // Closed, so the file alone holds the store.
        fs::copy(&store, &old).unwrap();
        with_lean_journal(&dir, |j, vs| {
            let _ = j
                .apply_synced(Command::set_variables(key, state_vars("new")))
                .unwrap();
            assert!(lean_tick(&dir, j, vs));
        });
        fs::copy(&store, &new).unwrap();

        for legacy in [false, true] {
            if legacy {
                strip_control_only(&dir);
            }
            for lost in ["rolled back", "gone"] {
                fs::remove_file(&store).unwrap();
                if lost == "rolled back" {
                    fs::copy(&old, &store).unwrap();
                }
                let varstore = open_var_store(&dir);
                let err = recovered_vars(&dir, Some(&varstore), key)
                    .expect_err("missing or old variables were returned");
                assert!(
                    err.to_string().contains("the variable store is only at"),
                    "legacy={legacy} {lost}: {err}"
                );
                close_var_store(Some(varstore));
            }
            // The store that belongs to the snapshot recovers.
            fs::copy(&new, &store).unwrap();
            let varstore = open_var_store(&dir);
            assert_eq!(
                recovered_vars(&dir, Some(&varstore), key).unwrap(),
                state_vars("new"),
                "legacy={legacy}"
            );
            close_var_store(Some(varstore));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4561: without its var store a control-only snapshot has no variables.
    #[test]
    fn a_lean_snapshot_is_refused_without_its_var_store() {
        let dir = temp_dir("lean-store-off");
        let key = with_lean_journal(&dir, |j, vs| {
            let key = create_with(j, "kept");
            assert!(lean_tick(&dir, j, vs));
            key
        });
        let err = recovered_vars(&dir, None, key).expect_err("variables are missing");
        assert!(err.to_string().contains("NANOBPMN_LEAN_SNAPSHOT"), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4561: a self-contained snapshot newer than the var store (lean snapshots
    /// were off for a while) keeps its own variables and still boots.
    #[test]
    fn a_full_snapshot_never_takes_older_variables_from_the_store() {
        let dir = temp_dir("lean-store-stale-full");
        let key = with_lean_journal(&dir, |j, vs| {
            let key = create_with(j, "old");
            assert!(lean_tick(&dir, j, vs));
            let _ = j
                .apply_synced(Command::set_variables(key, state_vars("new")))
                .unwrap();
            let (snap, covered) = j.snapshot_and_rotate().unwrap();
            write_multi_snapshot(&dir, vec![(0, covered, snap)]).unwrap();
            key
        });
        for legacy in [false, true] {
            if legacy {
                strip_control_only(&dir);
            }
            let varstore = open_var_store(&dir);
            assert_eq!(
                recovered_vars(&dir, Some(&varstore), key).unwrap(),
                state_vars("new"),
                "legacy={legacy}"
            );
            close_var_store(Some(varstore));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4561: the periodic path cannot publish a control-only snapshot before
    /// its variables are committed, and that commit is at synchronous=FULL.
    #[test]
    fn a_lean_snapshot_is_published_only_after_its_synced_commit() {
        let dir = temp_dir("lean-order");
        with_lean_journal(&dir, |j, vs| {
            create_with(j, "v");
            let (snap, covered, upserts, forgets) = j.snapshot_and_rotate_lean().unwrap();
            let entry = || vec![(0, covered, snap.clone())];
            write_multi_snapshot_lean(&dir, entry(), vs, &mut || Ok(()))
                .expect_err("not committed yet");
            assert!(!dir.join(MULTI_SNAP_NAME).exists());

            let ups: Vec<_> = upserts.iter().map(|(k, v)| (*k, v.as_ref())).collect();
            vs.checkpoint(0, covered, &ups, &forgets).unwrap();
            assert_eq!(vs.commit_synchronous(), [2], "synchronous=FULL");
            write_multi_snapshot_lean(&dir, entry(), vs, &mut || Ok(())).unwrap();
        });
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4561: a checkpoint whose commit fails keeps its delta. Otherwise the next
    /// one records a later position without it, and recovery cannot tell.
    #[test]
    fn a_failed_var_store_commit_keeps_the_delta_for_the_next_checkpoint() {
        let dir = temp_dir("lean-commit-fails");
        let key = with_lean_journal(&dir, |j, vs| {
            let key = create_with(j, "old");
            assert!(lean_tick(&dir, j, vs));
            let _ = j
                .apply_synced(Command::set_variables(key, state_vars("new")))
                .unwrap();
            vs.fail_commits(true);
            assert!(!lean_tick(&dir, j, vs));
            vs.fail_commits(false);
            assert!(lean_tick(&dir, j, vs));
            key
        });
        let varstore = open_var_store(&dir);
        assert_eq!(
            recovered_vars(&dir, Some(&varstore), key).unwrap(),
            state_vars("new")
        );
        close_var_store(Some(varstore));
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4561: replacing one partition's entry keeps what the others record about
    /// their variables, including that they record nothing.
    #[test]
    fn upsert_preserves_untouched_partitions_control_only_mark() {
        let dir = temp_dir("upsert-preserve-mode");
        fs::create_dir_all(&dir).unwrap();
        let empty = || Engine::new().snapshot();
        let vs = crate::varstore::VarStore::open(None).unwrap();
        let mode = || {
            let (_, marks) = load_multi_snapshot_marked(&dir).unwrap().unwrap();
            marks.control_only.get(&0).copied()
        };
        write_multi_snapshot_lean(&dir, vec![(0, 0, empty())], &vs, &mut || Ok(())).unwrap();
        upsert_multi_snapshot_entry(&dir, 1, 0, empty(), false).unwrap();
        assert_eq!(mode(), Some(true));
        strip_control_only(&dir);
        upsert_multi_snapshot_entry(&dir, 1, 0, empty(), true).unwrap();
        assert_eq!(mode(), None);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1691 review: an authoritative adoption lifts the #1405 fence only once
    /// its base checkpoint SUCCEEDS. A checkpoint failure re-arms the fence in
    /// the same call, so a refused (fenced) journal never accepts commands
    /// over an adopted state whose recovery base was never published; a later
    /// successful adoption lifts it.
    #[test]
    fn a_failed_adoption_checkpoint_keeps_the_journal_fenced() {
        let dir = temp_dir("adopt-fence-rearm");
        let (tx, _rx) = std::sync::mpsc::channel::<crate::journal::ExportBatch>();
        let varstore = Arc::new(crate::varstore::VarStore::open(None).expect("open var store"));
        let (snap, _) = donor_snapshot("adopt-fence-rearm-donor");
        let (writer, recovery) =
            crate::journal::SharedWriter::open_segmented(&dir, &[0, 1], 2, Some(&varstore))
                .expect("open multi");
        let mut engines: std::collections::BTreeMap<u64, Engine> =
            recovery.engines.into_iter().collect();
        let mut j0 = crate::journal::Journal::from_engine_shared(
            0,
            engines.remove(&0).unwrap(),
            true,
            &writer,
        );
        j0.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
        j0.set_varstore(Arc::clone(&varstore));
        j0.abort_raft_entry();
        assert!(j0.is_fenced());
        let seg = j0.seg_shared().expect("segmented");
        {
            let permit = seg.try_checkpoint_permit().expect("gate free");
            crate::journal::FAIL_AFTER_BASE_STEP
                .with(|f| f.set(Some(crate::journal::BaseStep::Floor)));
            let res = j0.adopt_snapshot_as_base(snap.clone(), Some(&permit));
            crate::journal::FAIL_AFTER_BASE_STEP.with(|f| f.set(None));
            assert!(res.is_err(), "injected checkpoint failure");
        }
        assert!(
            j0.is_fenced(),
            "a failed adoption checkpoint re-arms the fence"
        );
        assert!(
            j0.apply_command(Command::DeployProcess(demo())).is_err(),
            "the re-armed journal rejects commands"
        );
        // An UNFENCED journal whose adoption checkpoint fails is fenced too.
        let mut j1 = crate::journal::Journal::from_engine_shared(
            1,
            engines.remove(&1).unwrap(),
            true,
            &writer,
        );
        j1.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
        j1.set_varstore(Arc::clone(&varstore));
        {
            let permit = seg.try_checkpoint_permit().expect("gate free");
            crate::journal::FAIL_AFTER_BASE_STEP
                .with(|f| f.set(Some(crate::journal::BaseStep::Floor)));
            let res = j1.adopt_snapshot_as_base(snap.clone(), Some(&permit));
            crate::journal::FAIL_AFTER_BASE_STEP.with(|f| f.set(None));
            assert!(res.is_err(), "injected checkpoint failure");
        }
        assert!(
            j1.is_fenced(),
            "a failed adoption never leaves the journal writable"
        );
        // A successful authoritative adoption lifts the fence.
        {
            let permit = seg.try_checkpoint_permit().expect("gate free");
            j0.adopt_snapshot_as_base(snap, Some(&permit))
                .expect("adoption succeeds");
        }
        assert!(!j0.is_fenced(), "a published adoption supersedes the fence");
        let _ = j0
            .apply_synced(Command::DeployProcess(demo()))
            .expect("the adopted journal accepts commands");
        drop((j0, j1, writer));
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: upserting partition B must NOT re-stamp partition A's untouched
    /// entry with A's current floor. If A published a new floor (same boundary)
    /// but its base write failed, re-stamping would certify A's pre-adoption
    /// snapshot as the adopted base and bypass fail-closed recovery.
    #[test]
    fn upsert_preserves_untouched_partitions_base_identity() {
        let dir = temp_dir("upsert-preserve-base");
        fs::create_dir_all(&dir).unwrap();
        let empty = || Engine::new().snapshot();
        write_multi_snapshot(&dir, vec![(0, 0, empty()), (1, 0, empty())]).unwrap();
        // A's adoption publishes a floor at A's existing boundary, then its base
        // write "fails" (never happens).
        write_rebase_floor(&dir, Some(0), 0).unwrap();
        let before = load_multi_snapshot_based(&dir).unwrap().unwrap().1;
        assert_eq!(before[&0].1, None);
        // B's upsert succeeds.
        upsert_multi_snapshot_entry(&dir, 1, 0, empty(), false).unwrap();
        let after = load_multi_snapshot_based(&dir).unwrap().unwrap().1;
        assert_eq!(after[&0].1, None, "A's stored identity is preserved");
        let floor = read_rebase_floor(&dir, Some(0)).unwrap().unwrap();
        assert!(
            !floor.satisfied_by(after[&0].0, after[&0].1),
            "A's pre-adoption snapshot must not satisfy A's new floor"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #1405: concurrent publishers of the same file never share a temp path.
    #[test]
    fn unique_tmp_paths_never_collide() {
        let p = Path::new("/x/msnapshot.bin");
        let (a, b) = (unique_tmp_path(p), unique_tmp_path(p));
        assert_ne!(a, b);
        assert_eq!(a.parent(), p.parent());
        assert!(a.to_string_lossy().contains(UNIQUE_TMP_INFIX));
    }

    /// #1473: a size-based seal must never race an online recovery read. While
    /// any checkpoint permit holder holds the gate, `maybe_seal` DEFERS (the
    /// active segment is not renamed under a reader); once the permit drops, the
    /// overdue seal happens on the next call.
    #[tokio::test]
    async fn size_based_seal_defers_while_the_checkpoint_gate_is_held() {
        let dir = temp_dir("seal-gate");
        fs::create_dir_all(&dir).unwrap();
        let shared = Arc::new(SegShared {
            dir: dir.clone(),
            active_path: dir.join(ACTIVE_NAME),
            total_events: AtomicU64::new(0),
            active_start: AtomicU64::new(0),
            sealed: Mutex::new(Vec::new()),
            segment_bytes: 1,
            per_partition_total: Vec::new(),
            per_partition_active_start: Vec::new(),
            compress: false,
            checkpoint_gate: Arc::default(),
            chunk_cursor: Mutex::default(),
            write_gate: WriteGate::default(),
        });
        let mut seg = ActiveSegment::open(Arc::clone(&shared)).unwrap();
        seg.write_all(b"{}\n", 1).unwrap();

        let permit = shared.checkpoint_permit().await;
        assert!(
            seg.maybe_seal().unwrap().is_none(),
            "a seal must defer while a permit holder may be reading the segment set"
        );
        drop(permit);
        assert!(
            seg.maybe_seal().unwrap().is_some(),
            "the overdue seal happens once the permit is released"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
