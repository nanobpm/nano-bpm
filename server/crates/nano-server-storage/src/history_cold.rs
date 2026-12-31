//! Bounded cold reads over the local history archive (#1783).
//!
//! The archive written by [`crate::history_archive::DirArchive`] (#1781) holds
//! evicted process instances as gzip NDJSON segments, indexed per read-model
//! shard by `manifest-p<partition>.ndjson` (one line per acknowledged batch:
//! `file`, `minKey`, `maxKey`, `archivedAtMs`, …). This module reads that
//! archive back for the fused history view:
//!
//! * [`find_instance`] — get by key: the manifests' key ranges pick the
//!   candidate segments, which are read (newest first) until the key is found.
//! * [`scan`] — list/search with `include=archive`: segments are read newest
//!   first and every decoded instance is handed to the caller.
//!
//! Every read is bounded by a [`ColdBudget`] (segments, compressed bytes,
//! records and wall time per request), so a history query cannot stall the
//! engine on a large, slow or wedged archive. Whatever a read could not cover
//! (budget exhausted, a segment or manifest unreadable, corrupt records) is
//! reported in a [`Coverage`], which the API surfaces as a completeness
//! notice: partial results are never presented as complete. Cold rows are
//! never written back into the hot read model.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead};
use std::ops::ControlFlow;
use std::path::Path;
use std::time::{Duration, Instant};

use nanobpmn_read_model::ArchivedInstance;

use crate::history_archive::{MAX_RECORD_BYTES, Tick};
pub use crate::history_cold_remote::ExporterSource;
use crate::history_cold_remote::RemoteFiles;

/// A readable history archive: what a cold read opens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColdArchive {
    /// A local or mounted archive directory.
    Dir(std::path::PathBuf),
    /// An archive served by nano-exporter (#2678).
    Exporter(ExporterSource),
}

impl ColdSource {
    /// The archive a cold read opens; `None` when there is none to read.
    pub fn archive(&self) -> Option<ColdArchive> {
        match self {
            ColdSource::Dir(d) => Some(ColdArchive::Dir(d.clone())),
            ColdSource::Exporter(e) => Some(ColdArchive::Exporter(e.clone())),
            ColdSource::Off | ColdSource::Unreadable(_) | ColdSource::Disabled => None,
        }
    }
}

/// The files of one cold read: a directory, or an exporter's archive fetched
/// on demand. Every reader below goes through this, so both sources share one
/// implementation and one budget.
enum Files<'a> {
    Dir(&'a Path),
    Remote(RemoteFiles),
}

impl Files<'_> {
    fn open(archive: &ColdArchive) -> io::Result<Files<'_>> {
        Ok(match archive {
            ColdArchive::Dir(d) => Files::Dir(d),
            ColdArchive::Exporter(e) => Files::Remote(RemoteFiles::new(e)?),
        })
    }

    fn label(&self) -> String {
        match self {
            Files::Dir(d) => d.display().to_string(),
            Files::Remote(r) => r.label(),
        }
    }

    /// Size of segment `name`, as the directory or the listing reports it.
    fn segment_len(&mut self, name: &str, deadline: Instant) -> io::Result<u64> {
        match self {
            Files::Dir(d) => std::fs::metadata(d.join(name)).map(|m| m.len()),
            Files::Remote(r) => r
                .list(deadline)?
                .get(name)
                .copied()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "segment not listed")),
        }
    }

    /// A local path holding (at most `len` bytes of) file `name`.
    fn local(&mut self, name: &str, len: u64, deadline: Instant) -> io::Result<std::path::PathBuf> {
        match self {
            Files::Dir(d) => Ok(d.join(name)),
            // A file that grew since the listing is read up to its listed
            // size: the manifest fetched with it describes no more.
            Files::Remote(r) => r.fetch(name, len, deadline).map(|(p, _)| p),
        }
    }
}

/// Whether this node can read the history archive itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ColdSource {
    /// No archive is configured (retention off, or drop without archive).
    #[default]
    Off,
    /// A local or mounted archive directory (`NANOBPMN_HISTORY_ARCHIVE_DIR`).
    Dir(std::path::PathBuf),
    /// An archive held by nano-exporter (`NANOBPMN_HISTORY_ARCHIVE_ENDPOINT`),
    /// read through its read-only file endpoints (#2678).
    Exporter(ExporterSource),
    /// An archive exists but this node cannot read it (e.g. it is held by
    /// nano-exporter); the string says where it is, for the notice.
    Unreadable(String),
    /// A readable archive is configured but cold reads are switched off
    /// (`NANOBPMN_HISTORY_COLD_READS`, the default). Experimental: deletion
    /// coverage is incomplete, so reads stay hot-only and a deleted
    /// instance can never come back from the archive (#1783).
    Disabled,
}

/// Per-request limits on a cold read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColdBudget {
    /// Segments opened at most.
    pub max_segments: usize,
    /// Compressed segment bytes read at most (a segment that would exceed it
    /// is not opened).
    pub max_bytes: u64,
    /// Segment lines scanned at most — every line counts, decoded or skipped
    /// (blank, corrupt, unknown format, over-long), so malformed input cannot
    /// keep a read busy past the budget.
    pub max_records: usize,
    /// Decoded bytes of matching records buffered at most (their JSON size):
    /// `max_bytes` bounds compressed input only, and compressible records can
    /// decode far larger. Reaching it truncates with [`Truncation::Bytes`].
    pub max_retained_bytes: u64,
    /// Manifest batch entries indexed at most (and manifest lines read).
    pub max_manifest_entries: usize,
    /// Longest single archived record line accepted (bytes, excluding the
    /// newline). A longer line is rejected as a corrupt record and skipped
    /// without ever being buffered, so one oversized line cannot exhaust
    /// memory; it still counts against `max_records`.
    pub max_record_bytes: usize,
    /// Wall-time limit for the whole read, manifest indexing included; checked
    /// before each manifest line, each decompressed chunk and each record.
    pub timeout: Duration,
}

impl Default for ColdBudget {
    fn default() -> Self {
        Self {
            max_segments: 64,
            max_bytes: 256 * 1024 * 1024,
            max_records: 10_000,
            max_retained_bytes: 64 * 1024 * 1024,
            max_manifest_entries: 262_144,
            max_record_bytes: MAX_RECORD_BYTES,
            timeout: Duration::from_secs(5),
        }
    }
}

/// Longest manifest line accepted; a longer one is reported, not buffered.
const MAX_MANIFEST_LINE: usize = 4096;

/// Where an archived instance was found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivedAt {
    /// Segment file name within the archive directory.
    pub segment: String,
    /// When the batch holding the instance was archived (ms since epoch).
    pub archived_at_ms: u64,
    /// 1-based position, in its partition's manifest, of the entry that
    /// acknowledged the batch holding the instance: durable append order, not
    /// moved by the clock (#3046). When the record's batch is unknown (an old
    /// manifest without counts) the segment's first entry, so it never reads
    /// as later than it is. `0` (before every entry) when the segment was not
    /// read completely and consistently (torn tail, record-count mismatch,
    /// budget stop), since the record's batch is then unprovable.
    pub archived_seq: u64,
}

/// What one partition's part of a cold read covered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionCoverage {
    /// Read-model shard (partition) id.
    pub partition: u64,
    /// Segments the manifest lists for this partition (that the read needed).
    pub segments_total: usize,
    /// Segments fully read.
    pub segments_scanned: usize,
    /// Archive-time range (`archivedAtMs`) of the segments fully read.
    pub from_ms: Option<u64>,
    /// See `from_ms`.
    pub to_ms: Option<u64>,
}

/// A segment or manifest the read could not use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unavailable {
    /// File name within the archive directory.
    pub file: String,
    /// Why.
    pub reason: String,
}

/// Why a read stopped before covering everything it needed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Truncation {
    /// `max_segments` reached.
    Segments,
    /// `max_bytes` (compressed input) or `max_retained_bytes` (decoded,
    /// buffered records) reached.
    Bytes,
    /// `max_records` reached.
    Records,
    /// `timeout` reached.
    Timeout,
    /// `max_manifest_entries` reached while indexing the manifests.
    Manifest,
    /// Too many archive reads already in flight on this node; this one was
    /// not started.
    Busy,
}

impl Truncation {
    /// Stable wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Truncation::Segments => "segments",
            Truncation::Bytes => "bytes",
            Truncation::Records => "records",
            Truncation::Timeout => "timeout",
            Truncation::Manifest => "manifest",
            Truncation::Busy => "busy",
        }
    }
}

/// The completeness of a cold read: what was scanned, what was not, and why.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Coverage {
    /// One entry per partition the read touched, ascending.
    pub partitions: Vec<PartitionCoverage>,
    /// Segments (or manifests, or the directory) that could not be read.
    pub unavailable: Vec<Unavailable>,
    /// Set when a budget stopped the read early.
    pub truncated: Option<Truncation>,
    /// Records skipped as corrupt or of an unknown format.
    pub corrupt_records: u64,
    /// Set when the archive itself could not be opened or listed (an
    /// unreachable or refusing exporter, an unreadable directory): nothing of
    /// it was readable, as opposed to a partially readable archive.
    pub archive_unreadable: Option<String>,
    /// Entry count of each partition manifest read to its end (#3046):
    /// absent for a manifest the read could not finish (a budget stop, an
    /// unreadable or oversized line), whose count would be a lower bound,
    /// and for every manifest of an exporter archive, whose listing is not
    /// fenced against in-flight appends (#3621).
    pub manifest_entries: BTreeMap<u64, u64>,
    /// Set when the archive covers only records archived from this time
    /// (unix ms) on: earlier history is held elsewhere (an exporter's
    /// downstream target, #2678), so a miss is not definitive.
    pub coverage_starts_at_ms: Option<u64>,
}

impl Coverage {
    /// Reports partition `p`'s archive as not served by this node, once. A
    /// caller that needs a partition whose archive another node holds must
    /// call it itself: a read sees only the partitions the archive lists.
    pub fn mark_not_owned(&mut self, p: u64) {
        let file = format!("manifest-p{p}.ndjson");
        if self.unavailable.iter().any(|u| u.file == file) {
            return;
        }
        self.unavailable.push(Unavailable {
            file,
            reason: format!(
                "partition {p} is not owned by this node, so its archived history is not \
                 served here"
            ),
        });
    }

    /// True only when a point lookup that found nothing proves the record
    /// is not archived: coverage is [`Self::complete`] and starts at the
    /// beginning of history.
    pub fn definitive_miss(&self) -> bool {
        self.complete() && self.coverage_starts_at_ms.is_none()
    }

    /// True only when every needed segment was read in full, nothing was
    /// unavailable and nothing was skipped.
    pub fn complete(&self) -> bool {
        self.truncated.is_none() && self.unavailable.is_empty() && self.corrupt_records == 0
    }
}

/// One manifest batch: `(minKey, maxKey, archivedAtMs, instances)`.
/// `instances` is the batch's record count (absent in very old manifests).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Batch {
    lo: u64,
    hi: u64,
    at_ms: u64,
    instances: Option<u64>,
    /// 1-based manifest line of this batch's entry (#3046).
    seq: u64,
}

/// One segment as described by its manifest batches.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Segment {
    file: String,
    partition: u64,
    /// Batches in manifest (= append) order.
    batches: Vec<Batch>,
    /// The partition's running maximum archive time at this segment's last
    /// manifest entry: monotone in append order even across a clock rollback.
    order_ms: u64,
    /// Position of this segment's last manifest entry in its partition's
    /// manifest: append order, which decides duplicate precedence.
    last_seq: u64,
}

impl Segment {
    fn covers(&self, key: u64) -> bool {
        self.batches.iter().any(|b| b.lo <= key && key <= b.hi)
    }
    fn first_ms(&self) -> u64 {
        self.batches.iter().map(|b| b.at_ms).min().unwrap_or(0)
    }
    fn last_ms(&self) -> u64 {
        self.batches.iter().map(|b| b.at_ms).max().unwrap_or(0)
    }
    /// Records the manifest acknowledges for this segment; `None` when an old
    /// manifest omits a batch's count.
    fn expected_records(&self) -> Option<u64> {
        let mut n = 0u64;
        for b in &self.batches {
            n = n.saturating_add(b.instances?);
        }
        Some(n)
    }
    /// Archive time of the record at 0-based position `index` in the segment:
    /// records are appended batch by batch, so the manifest's per-batch
    /// `instances` counts locate the record's own batch. A key range is only a
    /// candidate index (a later batch can hold a key inside an earlier batch's
    /// range), so it is never used to date a record when counts exist. Without
    /// counts (an old manifest) or past them, the record's batch is unknown and
    /// the segment's last archive time is the best bound.
    fn archived_at(&self, index: u64) -> u64 {
        self.batch_of(index)
            .map_or_else(|| self.last_ms(), |b| b.at_ms)
    }
    /// Manifest position (#3046) of the record at 0-based `index`: its own
    /// batch's entry, or, when that batch is unknown, the segment's earliest
    /// entry — the conservative bound for deletion coverage, which covers
    /// only entries past a boundary.
    fn archived_seq(&self, index: u64) -> u64 {
        self.batch_of(index).map_or_else(
            || self.batches.iter().map(|b| b.seq).min().unwrap_or(0),
            |b| b.seq,
        )
    }
    /// The batch holding the record at 0-based `index`, located by the
    /// per-batch `instances` counts; `None` without counts or past them.
    fn batch_of(&self, index: u64) -> Option<&Batch> {
        let mut end = 0u64;
        for b in &self.batches {
            end = end.saturating_add(b.instances?);
            if index < end {
                return Some(b);
            }
        }
        None
    }
}

/// The number of entries (lines) `partition`'s manifest in the archive
/// directory `dir` holds now, numbered as cold reads number them
/// ([`ArchivedAt::archived_seq`]): a trailing line without its `\n` counts.
/// `0` when there is no manifest yet. Streams the file: one pass, constant
/// memory. Used to record a read model's deletion-coverage boundary (#3046).
pub fn manifest_entry_count(dir: &Path, partition: u64) -> io::Result<u64> {
    let path = dir.join(format!("manifest-p{partition}.ndjson"));
    let file = match std::fs::File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    let mut reader = io::BufReader::new(file);
    let mut lines = 0u64;
    let mut open_line = false;
    loop {
        let chunk = match reader.fill_buf() {
            Ok(c) => c,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if chunk.is_empty() {
            return Ok(lines.saturating_add(u64::from(open_line)));
        }
        let newlines = chunk.iter().filter(|b| **b == b'\n').count();
        lines = lines.saturating_add(u64::try_from(newlines).unwrap_or(u64::MAX));
        open_line = chunk.last().is_some_and(|b| *b != b'\n');
        let n = chunk.len();
        reader.consume(n);
    }
}

/// Parses `manifest-p<n>.ndjson` → `n`.
fn manifest_partition(name: &str) -> Option<u64> {
    name.strip_prefix("manifest-p")?
        .strip_suffix(".ndjson")?
        .parse()
        .ok()
}

/// Parses `history-p<n>-<day>-<seq>.ndjson.gz` → `n`.
fn segment_partition(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("history-p")?;
    if !rest.ends_with(".ndjson.gz") {
        return None;
    }
    rest.split('-').next()?.parse().ok()
}

/// Counts bytes written, to size a record without buffering its encoding.
struct ByteCount(u64);

impl std::io::Write for ByteCount {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .saturating_add(u64::try_from(buf.len()).unwrap_or(u64::MAX));
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Decoded (JSON) size of a record's tables.
fn retained_size(rec: &ArchivedInstance) -> u64 {
    let mut n = ByteCount(0);
    // Writing to a counter cannot fail; an error would only under-count.
    let _ = serde_json::to_writer(&mut n, &rec.tables);
    n.0
}

/// Outcome of [`read_bounded_line`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoundedLine {
    /// End of input, nothing read.
    Eof,
    /// A whole line (at most `max` bytes, plus its `\n`) is in `buf`.
    Line,
    /// The line is longer than `max`. Reading stopped at the cap: the rest of
    /// the line is never drained, so an oversized (or endless) line costs at
    /// most `max` bytes of I/O, not its full length.
    Overflow,
    /// `expired` reported the deadline passed before the line was complete.
    Deadline,
}

/// Reads one `\n`-terminated line into `buf`, keeping at most `max` bytes.
/// Bounded in both bytes read and time: it stops at the cap
/// ([`BoundedLine::Overflow`]) and checks `expired` before every chunk
/// ([`BoundedLine::Deadline`]), so a cold read never outlives its deadline
/// draining one line while holding its admission slot.
fn read_bounded_line(
    reader: &mut impl BufRead,
    max: usize,
    buf: &mut Vec<u8>,
    expired: impl Fn() -> bool,
) -> io::Result<BoundedLine> {
    buf.clear();
    loop {
        if expired() {
            return Ok(BoundedLine::Deadline);
        }
        let chunk = match reader.fill_buf() {
            Ok(c) => c,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if chunk.is_empty() {
            return Ok(if buf.is_empty() {
                BoundedLine::Eof
            } else {
                BoundedLine::Line
            });
        }
        let (take, done) = match chunk.iter().position(|&b| b == b'\n') {
            Some(i) => (i + 1, true),
            None => (chunk.len(), false),
        };
        if buf.len().saturating_add(take) > max.saturating_add(1) {
            buf.clear();
            return Ok(BoundedLine::Overflow);
        }
        buf.extend_from_slice(&chunk[..take]);
        reader.consume(take);
        if done {
            return Ok(BoundedLine::Line);
        }
    }
}

/// Reads every manifest in `dir` into segments, newest first, within the
/// budget's deadline (from `started`) and `max_manifest_entries`. Unreadable
/// manifests, manifest lines and the directory itself are reported in
/// `coverage.unavailable`, never treated as "empty"; a budget stop is reported
/// in `coverage.truncated`.
fn load_segments(
    files: &mut Files<'_>,
    budget: &ColdBudget,
    started: Instant,
    coverage: &mut Coverage,
) -> Vec<Segment> {
    let deadline = started.checked_add(budget.timeout).unwrap_or(started);
    let mut manifests: Vec<(u64, String)> = Vec::new();
    // Partitions that hold segment files: each needs its manifest, else its
    // acknowledged segments would silently read as an empty archive.
    let mut segment_partitions: BTreeSet<u64> = BTreeSet::new();
    let label = files.label();
    // Streamed straight into the classifier: only manifest names and
    // partition ids are retained, never the whole directory listing.
    let mut classify = |name: io::Result<String>, coverage: &mut Coverage| match name {
        Ok(name) => {
            if let Some(p) = manifest_partition(&name) {
                manifests.push((p, name));
            } else if let Some(p) = segment_partition(&name) {
                segment_partitions.insert(p);
            }
        }
        Err(e) => coverage.unavailable.push(Unavailable {
            file: label.clone(),
            reason: format!("archive directory listing failed: {e}"),
        }),
    };
    match files {
        Files::Dir(dir) => match std::fs::read_dir(*dir) {
            Ok(entries) => {
                for entry in entries {
                    if started.elapsed() >= budget.timeout {
                        coverage.truncated = Some(Truncation::Timeout);
                        return Vec::new();
                    }
                    classify(
                        entry.map(|e| e.file_name().to_string_lossy().into_owned()),
                        coverage,
                    );
                }
            }
            Err(e) => {
                let reason = format!("archive directory unreadable: {e}");
                coverage.archive_unreadable = Some(reason.clone());
                coverage.unavailable.push(Unavailable {
                    file: dir.display().to_string(),
                    reason,
                });
                return Vec::new();
            }
        },
        Files::Remote(r) => match r.list(deadline) {
            Ok(listing) => {
                for name in listing.keys() {
                    classify(Ok(name.clone()), coverage);
                }
                coverage.coverage_starts_at_ms = r.coverage_start_ms();
            }
            Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                coverage.truncated = Some(Truncation::Timeout);
                return Vec::new();
            }
            Err(e) => {
                let reason = format!("archive listing unavailable: {e}");
                coverage.archive_unreadable = Some(reason.clone());
                coverage.unavailable.push(Unavailable {
                    file: r.label(),
                    reason,
                });
                return Vec::new();
            }
        },
    }
    manifests.sort();
    for p in segment_partitions {
        if !manifests.iter().any(|(m, _)| *m == p) {
            coverage.unavailable.push(Unavailable {
                file: format!("manifest-p{p}.ndjson"),
                reason: "manifest missing for a partition that has segment files".to_string(),
            });
        }
    }
    // Keyed by file name: batches of one segment are merged.
    let mut segments: BTreeMap<String, Segment> = BTreeMap::new();
    let mut entries_read = 0usize;
    let mut buf = Vec::new();
    // A fetched manifest is capped where indexing would stop anyway: past
    // `max_manifest_entries + 1` maximal lines the budget has truncated.
    let manifest_cap = u64::try_from(budget.max_manifest_entries.saturating_add(1))
        .unwrap_or(u64::MAX)
        .saturating_mul(u64::try_from(MAX_MANIFEST_LINE + 1).unwrap_or(u64::MAX));
    'manifests: for (partition, name) in manifests {
        let opened = files
            .local(&name, manifest_cap, deadline)
            .and_then(std::fs::File::open);
        let file = match opened {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                coverage.truncated = Some(Truncation::Timeout);
                break 'manifests;
            }
            Err(e) => {
                coverage.unavailable.push(Unavailable {
                    file: name,
                    reason: e.to_string(),
                });
                continue;
            }
        };
        let mut reader = io::BufReader::new(file);
        let mut line_no = 0usize;
        let mut running_ms = 0u64;
        loop {
            if started.elapsed() >= budget.timeout {
                coverage.truncated = Some(Truncation::Timeout);
                break 'manifests;
            }
            let expired = || started.elapsed() >= budget.timeout;
            match read_bounded_line(&mut reader, MAX_MANIFEST_LINE, &mut buf, expired) {
                Ok(BoundedLine::Eof) => {
                    // #3621: an exporter's listing is not fenced against its
                    // writers (a delayed pre-upgrade append can still land
                    // past it), so only a directory read reports the count;
                    // an exporter archive's boundary comes from the epoch
                    // reservation handshake instead.
                    if matches!(files, Files::Dir(_)) {
                        coverage
                            .manifest_entries
                            .insert(partition, u64::try_from(line_no).unwrap_or(u64::MAX));
                    }
                    break;
                }
                // Checked once a further line is known to exist, so manifests
                // holding exactly the budget are indexed in full.
                Ok(BoundedLine::Line) if entries_read >= budget.max_manifest_entries => {
                    coverage.truncated = Some(Truncation::Manifest);
                    break 'manifests;
                }
                Ok(BoundedLine::Line) => {}
                Ok(BoundedLine::Deadline) => {
                    coverage.truncated = Some(Truncation::Timeout);
                    break 'manifests;
                }
                Ok(BoundedLine::Overflow) => {
                    // Stop reading this manifest: draining the rest of the
                    // line could outlast the deadline, and without it the
                    // following lines cannot be framed.
                    coverage.unavailable.push(Unavailable {
                        file: name.clone(),
                        reason: format!(
                            "manifest line {} exceeds {MAX_MANIFEST_LINE} bytes; rest of \
                             manifest not read",
                            line_no + 1
                        ),
                    });
                    break;
                }
                Err(e) => {
                    coverage.unavailable.push(Unavailable {
                        file: name.clone(),
                        reason: format!("read failed at line {}: {e}", line_no + 1),
                    });
                    break;
                }
            }
            line_no += 1;
            entries_read += 1;
            let line = String::from_utf8_lossy(&buf);
            if line.trim().is_empty() {
                continue;
            }
            match parse_manifest_line(&line, u64::try_from(line_no).unwrap_or(u64::MAX)) {
                Some((seg, batch)) => {
                    running_ms = running_ms.max(batch.at_ms);
                    let s = segments.entry(seg.clone()).or_insert_with(|| Segment {
                        file: seg,
                        partition,
                        batches: Vec::new(),
                        order_ms: 0,
                        last_seq: 0,
                    });
                    s.batches.push(batch);
                    s.order_ms = running_ms;
                    s.last_seq = u64::try_from(line_no).unwrap_or(u64::MAX);
                }
                None => coverage.unavailable.push(Unavailable {
                    file: name.clone(),
                    reason: format!("manifest line {line_no} unreadable"),
                }),
            }
        }
    }
    let mut out: Vec<Segment> = segments.into_values().collect();
    // Newest first: lists are newest-first, and a re-archived duplicate's
    // newest copy is the one to show. Ordered by each partition's running
    // archive time, then append order, never by raw `archivedAtMs`: after a
    // clock rollback a later-appended segment carries older timestamps, yet
    // holds the newer copy of a key (a key lives in one partition, so within a
    // partition this is exactly append order).
    out.sort_by(|a, b| {
        b.order_ms
            .cmp(&a.order_ms)
            .then(a.partition.cmp(&b.partition))
            .then(b.last_seq.cmp(&a.last_seq))
    });
    out
}

fn parse_manifest_line(line: &str, seq: u64) -> Option<(String, Batch)> {
    let v: serde_json::Value = serde_json::from_str(line).ok()?;
    let file = v.get("file")?.as_str()?;
    // Only bare file names: a manifest must never point outside the archive.
    if file.is_empty() || file.contains(['/', '\\']) || file.starts_with('.') {
        return None;
    }
    let lo = v.get("minKey")?.as_u64()?;
    let hi = v.get("maxKey")?.as_u64()?;
    // An inverted range covers no key, so accepting it would turn a point
    // lookup into a false definitive miss: treat it as unreadable instead.
    if lo > hi {
        return None;
    }
    Some((
        file.to_string(),
        Batch {
            lo,
            hi,
            at_ms: v.get("archivedAtMs")?.as_u64()?,
            instances: v.get("instances").and_then(serde_json::Value::as_u64),
            seq,
        },
    ))
}

/// Reads `segments` (already filtered and ordered) under `budget`, handing
/// instances to `on_record` newest first: segments in the given order and,
/// within a segment, last-appended first, with only the newest copy of a key
/// that one segment holds twice (retention can re-archive an updated instance
/// into the open segment). With `key` (a point lookup) only that key's records
/// are buffered, and a sealed segment answers from its index (#2677) instead
/// of being scanned; `None` buffers every record.
/// `on_record` returns `Break` to stop (found, or caller satisfied) — that is
/// not a truncation. The deadline runs from `started`.
fn read_segments(
    files: &mut Files<'_>,
    segments: &[Segment],
    budget: &ColdBudget,
    started: Instant,
    coverage: &mut Coverage,
    key: Option<u64>,
    mut on_record: impl FnMut(ArchivedInstance, ArchivedAt) -> ControlFlow<()>,
) {
    let want = |k: u64| key.is_none_or(|w| w == k);
    let mut per_partition: BTreeMap<u64, PartitionCoverage> = BTreeMap::new();
    for seg in segments {
        per_partition
            .entry(seg.partition)
            .or_insert_with(|| PartitionCoverage {
                partition: seg.partition,
                ..PartitionCoverage::default()
            })
            .segments_total += 1;
    }
    let mut opened = 0usize;
    let mut bytes = 0u64;
    let mut scanned = 0u64;
    let mut retained = 0u64;
    let max_lines = u64::try_from(budget.max_records).unwrap_or(u64::MAX);
    for seg in segments {
        if coverage.truncated.is_some() {
            break;
        }
        if started.elapsed() >= budget.timeout {
            coverage.truncated = Some(Truncation::Timeout);
            break;
        }
        if opened >= budget.max_segments {
            coverage.truncated = Some(Truncation::Segments);
            break;
        }
        let deadline = started.checked_add(budget.timeout).unwrap_or(started);
        let len = match files.segment_len(&seg.file, deadline) {
            Ok(len) => len,
            Err(e) => {
                coverage.unavailable.push(Unavailable {
                    file: seg.file.clone(),
                    reason: e.to_string(),
                });
                continue;
            }
        };
        if bytes.saturating_add(len) > budget.max_bytes {
            coverage.truncated = Some(Truncation::Bytes);
            break;
        }
        opened += 1;
        bytes = bytes.saturating_add(len);
        let path = match files.local(&seg.file, len, deadline) {
            Ok(path) => path,
            Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                coverage.truncated = Some(Truncation::Timeout);
                break;
            }
            Err(e) => {
                coverage.unavailable.push(Unavailable {
                    file: seg.file.clone(),
                    reason: e.to_string(),
                });
                continue;
            }
        };
        let mut stop: Option<Truncation> = None;
        let base = scanned;
        let mut index = 0u64;
        let mut wanted: Vec<(u64, ArchivedInstance)> = Vec::new();
        let mut incomplete: bool;
        let mut over_retained = false;
        let retained_base = retained;
        let record_cap = budget.max_record_bytes.min(MAX_RECORD_BYTES);
        // Indexed path (#2677): no decompression of the segment. A sidecar
        // that fails mid-read is an unusable cache, not a damaged segment:
        // its partial rows are discarded and the gzip segment is read instead.
        let sealed_report = crate::history_seal::open_sealed_until(&path, started.checked_add(budget.timeout))
            .and_then(|sealed| {
            let mut corrupt = 0u64;
            let on_row = |ord: u64, row: crate::history_seal::Row| -> ControlFlow<()> {
                scanned = scanned.saturating_add(1);
                if started.elapsed() >= budget.timeout {
                    stop = Some(Truncation::Timeout);
                    return ControlFlow::Break(());
                }
                if scanned > max_lines {
                    stop = Some(Truncation::Records);
                    return ControlFlow::Break(());
                }
                let rec = match row {
                    crate::history_seal::Row::Record(rec) => rec,
                    crate::history_seal::Row::Corrupt => {
                        corrupt = corrupt.saturating_add(1);
                        return ControlFlow::Continue(());
                    }
                };
                if want(rec.instance_key) {
                    retained = retained.saturating_add(retained_size(&rec));
                    if retained > budget.max_retained_bytes {
                        over_retained = true;
                        return ControlFlow::Break(());
                    }
                    wanted.push((ord, rec));
                }
                ControlFlow::Continue(())
            };
            let res = match key {
                Some(k) => sealed.by_key(k, record_cap, on_row),
                None => sealed.each(record_cap, on_row),
            };
            match res {
                Ok(()) => {
                    // The sidecar was verified complete against the manifest
                    // when sealed: every acknowledged record is accounted for.
                    index = sealed.records().saturating_sub(corrupt);
                    Some(crate::history_archive::ReadReport {
                        corrupt,
                        ..Default::default()
                    })
                }
                Err(e) => {
                    tracing::warn!(segment = %seg.file, error = %e, "history sidecar unreadable; reading the gzip segment");
                    None
                }
            }
        });
        let report = if let Some(report) = sealed_report {
            Ok(report)
        } else {
            scanned = base;
            retained = retained_base;
            wanted.clear();
            over_retained = false;
            stop = None;
            index = 0;
            crate::history_archive::read_segment_until(
                &path,
                record_cap,
                |tick| {
                    let (lines, line_start) = match tick {
                        Tick::BeforeRead { lines } => (lines, false),
                        Tick::LineStart { lines } => (lines, true),
                    };
                    scanned = base.saturating_add(lines);
                    if started.elapsed() >= budget.timeout {
                        stop = Some(Truncation::Timeout);
                        ControlFlow::Break(())
                    } else if line_start && scanned >= max_lines {
                        // Only a line that exists past the budget truncates: a
                        // segment ending exactly at the budget was read in full.
                        stop = Some(Truncation::Records);
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                },
                |ordinal, rec| {
                    index += 1;
                    if want(rec.instance_key) {
                        retained = retained.saturating_add(retained_size(&rec));
                        if retained > budget.max_retained_bytes {
                            over_retained = true;
                            return ControlFlow::Break(());
                        }
                        // The physical ordinal, not `index`: a skipped corrupt
                        // record before this one still occupies its batch slot.
                        wanted.push((ordinal, rec));
                    }
                    ControlFlow::Continue(())
                },
            )
        };
        if over_retained {
            stop = Some(Truncation::Bytes);
        }
        match report {
            Ok(report) => {
                coverage.corrupt_records = coverage.corrupt_records.saturating_add(report.corrupt);
                let torn = report.torn_tail.is_some();
                incomplete = torn;
                if let Some(torn) = report.torn_tail {
                    coverage.unavailable.push(Unavailable {
                        file: seg.file.clone(),
                        reason: format!("torn tail: {torn}"),
                    });
                }
                // A clean gzip EOF does not prove every acknowledged batch is
                // there: a segment cut at a member boundary is valid gzip.
                // Check the read against the manifest's record counts.
                if stop.is_none()
                    && !torn
                    && let Some(expected) = seg.expected_records()
                {
                    // More records than acknowledged is as ambiguous as fewer:
                    // a member whose manifest append failed shifts every later
                    // record off its batch, so archive times cannot be trusted.
                    let read = index.saturating_add(report.corrupt);
                    if read != expected {
                        incomplete = true;
                        coverage.unavailable.push(Unavailable {
                            file: seg.file.clone(),
                            reason: format!(
                                "{} segment: {read} records present, {expected} acknowledged",
                                if read < expected {
                                    "short"
                                } else {
                                    "unacknowledged records in"
                                }
                            ),
                        });
                    }
                }
            }
            Err(e) => {
                coverage.unavailable.push(Unavailable {
                    file: seg.file.clone(),
                    reason: e.to_string(),
                });
                continue;
            }
        }
        // Deliver newest copy first; on a budget stop, what was read is still
        // delivered, but the segment is not counted as covered.
        let mut delivered_keys: BTreeSet<u64> = BTreeSet::new();
        let mut satisfied = false;
        // #3046 review: an incomplete or budget-stopped segment cannot prove
        // which acknowledged batch a record belongs to (an orphan member from
        // a failed manifest append shifts every later record), so its records
        // carry position 0: before every manifest entry, never covered by a
        // sequence boundary.
        let positions_known = !incomplete && stop.is_none();
        while let Some((i, rec)) = wanted.pop() {
            if !delivered_keys.insert(rec.instance_key) {
                continue;
            }
            let at = ArchivedAt {
                segment: seg.file.clone(),
                archived_at_ms: seg.archived_at(i),
                archived_seq: if positions_known {
                    seg.archived_seq(i)
                } else {
                    0
                },
            };
            if on_record(rec, at).is_break() {
                satisfied = true;
                break;
            }
        }
        // A budget stop truncates even when the caller was satisfied by the
        // prefix: a newer copy of a delivered key may sit past the stop.
        match stop {
            Some(t) => {
                coverage.truncated = Some(t);
                break;
            }
            // An available but incomplete segment (torn tail, record-count
            // mismatch) stays in `segmentsTotal` without advancing the covered
            // time range: its missing batches are not covered.
            None if !incomplete => mark_scanned(&mut per_partition, seg),
            None => {}
        }
        if satisfied {
            break;
        }
    }
    coverage.partitions = per_partition.into_values().collect();
}

fn mark_scanned(per_partition: &mut BTreeMap<u64, PartitionCoverage>, seg: &Segment) {
    if let Some(p) = per_partition.get_mut(&seg.partition) {
        p.segments_scanned += 1;
        let (lo, hi) = (seg.first_ms(), seg.last_ms());
        p.from_ms = Some(p.from_ms.map_or(lo, |f| f.min(lo)));
        p.to_ms = Some(p.to_ms.map_or(hi, |t| t.max(hi)));
    }
}

/// Drops the segments of every partition `owned` rejects, reporting each such
/// partition once in `coverage.unavailable` (so the read is incomplete) (#2717).
///
/// An archived instance's deletion state lives in its partition owner's read
/// model (the deletion tombstone, #1948). A node that does not own a partition
/// cannot tell "never deleted" from "deleted on the owner", so with a shared
/// archive directory it must not serve that partition's history: doing so
/// could resurrect an instance deleted on another node.
fn restrict_to_owned(
    segments: Vec<Segment>,
    owned: &dyn Fn(u64) -> bool,
    coverage: &mut Coverage,
) -> Vec<Segment> {
    let mut foreign: BTreeSet<u64> = BTreeSet::new();
    let kept = segments
        .into_iter()
        .filter(|s| {
            let ok = owned(s.partition);
            if !ok {
                foreign.insert(s.partition);
            }
            ok
        })
        .collect();
    for p in foreign {
        coverage.mark_not_owned(p);
    }
    kept
}

/// The archive's acknowledgement generation: every manifest's name and
/// length. Manifests are append-only (one line per acknowledged batch), so any
/// archive append between two calls changes the value. `None` when the
/// directory cannot be listed. A caller that reads the archive and then the
/// hot store compares the generation taken before the archive read with one
/// taken after the hot read: a change means retention may have archived and
/// pruned an instance in between, so it is in neither read.
pub fn archive_generation(dir: &Path) -> Option<Vec<(String, u64)>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).ok()? {
        let entry = entry.ok()?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if manifest_partition(&name).is_some() {
            out.push((name, entry.metadata().ok()?.len()));
        }
    }
    out.sort();
    Some(out)
}

/// [`archive_generation`] for any readable archive: for an exporter-held one,
/// the manifests' names and sizes as its listing reports them, fetched within
/// `timeout`. `None` when that cannot be read.
pub fn archive_generation_in(
    archive: &ColdArchive,
    timeout: Duration,
) -> Option<Vec<(String, u64)>> {
    match archive {
        ColdArchive::Dir(dir) => archive_generation(dir),
        ColdArchive::Exporter(source) => {
            let deadline = Instant::now().checked_add(timeout)?;
            let mut remote = RemoteFiles::new(source).ok()?;
            let listing = remote.list(deadline).ok()?;
            Some(
                listing
                    .iter()
                    .filter(|(name, _)| manifest_partition(name).is_some())
                    .map(|(name, len)| (name.clone(), *len))
                    .collect(),
            )
        }
    }
}

/// Opens `archive` for one read, or reports why it cannot be.
fn open_files<'a>(archive: &'a ColdArchive, coverage: &mut Coverage) -> Option<Files<'a>> {
    match Files::open(archive) {
        Ok(f) => Some(f),
        Err(e) => {
            coverage.archive_unreadable = Some(format!("archive reader could not start: {e}"));
            coverage.unavailable.push(Unavailable {
                file: match archive {
                    ColdArchive::Dir(d) => d.display().to_string(),
                    ColdArchive::Exporter(s) => {
                        crate::history_cold_remote::redacted_url(&s.endpoint)
                    }
                },
                reason: format!("archive reader could not start: {e}"),
            });
            None
        }
    }
}

/// Get by key: finds `key` in the archive under `dir` through the manifests'
/// key ranges. `Some` carries the newest archived copy and where it was
/// archived; the [`Coverage`] says whether the answer — a miss *or* a hit —
/// is definitive (`complete()`): a hit with incomplete coverage may be stale,
/// because a newer copy could sit in an unread newer segment.
///
/// Only segments of partitions `owned` accepts are read (#2717): see
/// [`restrict_to_owned`].
pub fn find_instance(
    dir: &Path,
    owned: &dyn Fn(u64) -> bool,
    key: u64,
    budget: &ColdBudget,
) -> (Option<(ArchivedInstance, ArchivedAt)>, Coverage) {
    find_instance_in(&ColdArchive::Dir(dir.to_path_buf()), owned, key, budget)
}

/// [`find_instance`] over any readable archive (a directory, or one held by
/// nano-exporter, #2678), under the same budget and coverage rules.
pub fn find_instance_in(
    archive: &ColdArchive,
    owned: &dyn Fn(u64) -> bool,
    key: u64,
    budget: &ColdBudget,
) -> (Option<(ArchivedInstance, ArchivedAt)>, Coverage) {
    let started = Instant::now();
    let mut coverage = Coverage::default();
    let Some(mut files) = open_files(archive, &mut coverage) else {
        return (None, coverage);
    };
    let candidates: Vec<Segment> = load_segments(&mut files, budget, started, &mut coverage)
        .into_iter()
        .filter(|s| s.covers(key))
        .collect();
    let candidates = restrict_to_owned(candidates, owned, &mut coverage);
    let mut found = None;
    if coverage.truncated.is_none() {
        read_segments(
            &mut files,
            &candidates,
            budget,
            started,
            &mut coverage,
            Some(key),
            |rec, at| {
                found = Some((rec, at));
                ControlFlow::Break(())
            },
        );
    }
    (found, coverage)
}

/// List/search: reads the archive under `dir` newest segment first, handing
/// each distinct instance (duplicates from a re-archived batch are dropped,
/// newest copy wins) to `on_record` until it returns `Break` or the budget
/// runs out. Only segments of partitions `owned` accepts are read (#2717):
/// see [`restrict_to_owned`].
pub fn scan(
    dir: &Path,
    owned: &dyn Fn(u64) -> bool,
    budget: &ColdBudget,
    on_record: impl FnMut(ArchivedInstance, ArchivedAt) -> ControlFlow<()>,
) -> Coverage {
    scan_in(
        &ColdArchive::Dir(dir.to_path_buf()),
        owned,
        budget,
        on_record,
    )
}

/// [`scan`] over any readable archive (a directory, or one held by
/// nano-exporter, #2678), under the same budget and coverage rules.
pub fn scan_in(
    archive: &ColdArchive,
    owned: &dyn Fn(u64) -> bool,
    budget: &ColdBudget,
    on_record: impl FnMut(ArchivedInstance, ArchivedAt) -> ControlFlow<()>,
) -> Coverage {
    scan_in_with_generation(archive, owned, budget, on_record).0
}

/// [`scan_in`] that also returns the archive's generation (see
/// [`archive_generation_in`]) taken before the scan, under the SAME budget
/// deadline: for an exporter-held archive the one listing fetched serves
/// both, so the whole operation never outlasts `budget.timeout`.
pub fn scan_in_with_generation(
    archive: &ColdArchive,
    owned: &dyn Fn(u64) -> bool,
    budget: &ColdBudget,
    mut on_record: impl FnMut(ArchivedInstance, ArchivedAt) -> ControlFlow<()>,
) -> (Coverage, Option<Vec<(String, u64)>>) {
    let started = Instant::now();
    let deadline = started.checked_add(budget.timeout).unwrap_or(started);
    let mut coverage = Coverage::default();
    let Some(mut files) = open_files(archive, &mut coverage) else {
        return (coverage, None);
    };
    let generation = match &mut files {
        Files::Dir(dir) => archive_generation(dir),
        Files::Remote(r) => r.list(deadline).ok().map(|listing| {
            listing
                .iter()
                .filter(|(name, _)| manifest_partition(name).is_some())
                .map(|(name, len)| (name.clone(), *len))
                .collect()
        }),
    };
    let segments = load_segments(&mut files, budget, started, &mut coverage);
    if coverage.truncated.is_some() {
        return (coverage, generation);
    }
    let segments = restrict_to_owned(segments, owned, &mut coverage);
    let mut seen: BTreeSet<u64> = BTreeSet::new();
    read_segments(
        &mut files,
        &segments,
        budget,
        started,
        &mut coverage,
        None,
        |rec, at| {
            if !seen.insert(rec.instance_key) {
                return ControlFlow::Continue(());
            }
            on_record(rec, at)
        },
    );
    (coverage, generation)
}

/// How long a deletion tombstone is kept even when no retained segment covers
/// its key: an archive append that read the instance before its deletion can
/// still acknowledge it afterwards, within its own timeout.
pub const TOMBSTONE_GRACE_MS: u64 = 3_600_000;

/// Key ranges of every manifest batch whose segment file still exists in the
/// archive under `dir` (#1783): a key outside all of them cannot be served by
/// any cold read, because cold reads only open manifest-listed segments.
/// `None` when that cannot be decided completely (an unreadable directory,
/// manifest or manifest line, a partition with segments but no manifest, or a
/// budget stop): callers must then assume every key may still be archived.
pub fn retained_key_ranges(dir: &Path) -> Option<Vec<(u64, u64)>> {
    let budget = ColdBudget {
        max_manifest_entries: usize::MAX,
        timeout: Duration::from_secs(60),
        ..ColdBudget::default()
    };
    let mut coverage = Coverage::default();
    let segments = load_segments(&mut Files::Dir(dir), &budget, Instant::now(), &mut coverage);
    if coverage.truncated.is_some() || !coverage.unavailable.is_empty() {
        return None;
    }
    let mut ranges = Vec::new();
    for seg in segments {
        match std::fs::symlink_metadata(dir.join(&seg.file)) {
            Ok(_) => ranges.extend(seg.batches.iter().map(|b| (b.lo, b.hi))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            // Existence unknown: it may still hold the key.
            Err(_) => return None,
        }
    }
    Some(ranges)
}

/// Sorts and merges inclusive `(lo, hi)` ranges into disjoint ascending
/// ranges, so membership is a binary search rather than a scan of every
/// manifest batch (#1783). Inverted ranges (`lo > hi`) hold nothing and are
/// dropped.
fn coalesce_ranges(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    ranges.retain(|&(lo, hi)| lo <= hi);
    ranges.sort_unstable();
    let mut out: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
    for (lo, hi) in ranges {
        match out.last_mut() {
            Some(last) if lo <= last.1.saturating_add(1) => last.1 = last.1.max(hi),
            _ => out.push((lo, hi)),
        }
    }
    out
}

/// Whether `k` falls in one of the disjoint ascending `ranges`.
fn range_contains(ranges: &[(u64, u64)], k: u64) -> bool {
    let i = ranges.partition_point(|&(lo, _)| lo <= k);
    i > 0 && ranges.get(i - 1).is_some_and(|&(_, hi)| k <= hi)
}

/// Bounds the read model's instance-history deletion tombstones (#1783) by
/// the archive's retention: drops every tombstone whose key no retained
/// segment under `dir` can hold. Returns how many were dropped; `Ok(Some(0))`
/// and nothing dropped when the retained ranges cannot be decided. A tombstone
/// younger than `min_age_ms` is kept regardless (see
/// [`TOMBSTONE_GRACE_MS`]).
///
/// `Ok(None)`: deferred, nothing dropped, because an archive append to `dir`
/// is still in flight (#2716). Such an append may have captured a record
/// before its deletion and can still make it manifest-listed after its caller
/// timed out; reclaiming the tombstone first would make the deleted history
/// readable again. The whole sweep runs under
/// [`crate::history_archive::exclusive_sweep`], so no capture can register
/// between the in-flight check and the reclamation: a capture that starts
/// after the sweep sees every tombstone the sweep kept, and none it dropped
/// can be re-exposed by an append it never overlapped.
pub fn sweep_instance_history_tombstones(
    model: &crate::readstore::ReadModel,
    dir: &Path,
    min_age_ms: u64,
) -> rusqlite::Result<Option<usize>> {
    crate::history_archive::exclusive_sweep(dir, || sweep_unguarded(model, dir, min_age_ms))
        .transpose()
}

fn sweep_unguarded(
    model: &crate::readstore::ReadModel,
    dir: &Path,
    min_age_ms: u64,
) -> rusqlite::Result<usize> {
    let Some(ranges) = retained_key_ranges(dir) else {
        return Ok(0);
    };
    let ranges = coalesce_ranges(ranges);
    let retained = |k: u64| range_contains(&ranges, k);
    let mut dropped = 0usize;
    for (_, shard) in model.shards() {
        dropped =
            dropped.saturating_add(shard.prune_instance_history_tombstones(min_age_ms, retained)?);
    }
    Ok(dropped)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history_archive::DirArchive;

    /// Coalesced lookup agrees with the naive any-range scan it replaced.
    #[test]
    fn coalesced_range_lookup_matches_linear_scan() {
        let raw = vec![
            (10, 20),
            (5, 12),
            (30, 30),
            (22, 25),
            (21, 21),
            (40, 35),
            (u64::MAX - 1, u64::MAX),
        ];
        let merged = coalesce_ranges(raw.clone());
        assert_eq!(merged, vec![(5, 25), (30, 30), (u64::MAX - 1, u64::MAX)]);
        let naive = |k: u64| raw.iter().any(|&(lo, hi)| lo <= k && k <= hi);
        for k in (0..60).chain([u64::MAX - 2, u64::MAX - 1, u64::MAX]) {
            assert_eq!(range_contains(&merged, k), naive(k), "key {k}");
        }
        assert!(!range_contains(&[], 7));
    }

    fn record(key: u64) -> String {
        serde_json::json!({
            "format": 1,
            "instanceKey": key,
            "tables": {"process_instances": [{"key": key, "state": 1}]},
        })
        .to_string()
    }

    /// A unique scratch directory, removed on drop.
    struct TmpDir(std::path::PathBuf);
    impl TmpDir {
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for TmpDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn tmp() -> TmpDir {
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let d = std::env::temp_dir().join(format!(
            "nano-hist-cold-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        TmpDir(d)
    }

    const DAY: u64 = 86_400_000;

    /// Two partitions, three batches on three days (three segments).
    fn seeded(dir: &Path) {
        let mut a = DirArchive::open(dir, 1, 1 << 20).unwrap();
        a.append(&[record(10), record(11)], 1_700_000_000_000)
            .unwrap();
        a.append(&[record(20), record(21)], 1_700_000_000_000 + DAY)
            .unwrap();
        let mut b = DirArchive::open(dir, 2, 1 << 20).unwrap();
        b.append(&[record(30)], 1_700_000_000_000 + 2 * DAY)
            .unwrap();
        // Seals are queued to a background worker whose Drop abandons
        // backlog: flush so sidecar-dependent tests are deterministic.
        a.flush_seals();
        b.flush_seals();
    }

    /// Every partition is owned: the single-node view.
    fn all(_: u64) -> bool {
        true
    }

    /// #2717: a partition this node does not own has an unknown deletion
    /// state, so its segments are never read and the read is reported
    /// incomplete — get-by-key and scan alike.
    #[test]
    fn unowned_partitions_are_not_served_and_reported_incomplete() {
        let d = tmp();
        seeded(d.path());
        let only_p1 = |p: u64| p == 1;
        let (found, cov) = find_instance(d.path(), &only_p1, 30, &ColdBudget::default());
        assert!(found.is_none(), "partition 2's record must not be served");
        assert!(!cov.complete(), "{cov:?}");
        assert!(
            cov.unavailable
                .iter()
                .any(|u| u.file == "manifest-p2.ndjson" && u.reason.contains("not owned")),
            "{cov:?}"
        );
        // An owned key is still a definitive answer.
        let (found, cov) = find_instance(d.path(), &only_p1, 21, &ColdBudget::default());
        assert_eq!(found.unwrap().0.instance_key, 21);
        assert!(cov.complete(), "{cov:?}");

        let mut keys = Vec::new();
        let cov = scan(d.path(), &only_p1, &ColdBudget::default(), |rec, _| {
            keys.push(rec.instance_key);
            ControlFlow::Continue(())
        });
        assert_eq!(keys, vec![21, 20, 11, 10]);
        assert!(!cov.complete(), "{cov:?}");
        assert_eq!(
            cov.unavailable.len(),
            1,
            "reported once per partition: {cov:?}"
        );
        assert!(cov.partitions.iter().all(|p| p.partition == 1), "{cov:?}");
    }

    #[test]
    fn find_instance_reads_only_the_segment_whose_key_range_holds_the_key() {
        let d = tmp();
        seeded(d.path());
        let (found, cov) = find_instance(d.path(), &all, 21, &ColdBudget::default());
        let (rec, at) = found.unwrap();
        assert_eq!(rec.instance_key, 21);
        assert_eq!(at.archived_at_ms, 1_700_000_000_000 + DAY);
        assert!(at.segment.starts_with("history-p1-"));
        assert!(cov.complete());
        // Only the one candidate segment was needed.
        assert_eq!(cov.partitions.len(), 1);
        assert_eq!(cov.partitions[0].segments_total, 1);
        assert_eq!(cov.partitions[0].segments_scanned, 1);
    }

    #[test]
    fn a_key_outside_every_range_is_a_complete_miss_without_reading() {
        let d = tmp();
        seeded(d.path());
        let (found, cov) = find_instance(d.path(), &all, 99, &ColdBudget::default());
        assert!(found.is_none());
        assert!(cov.complete());
        assert!(cov.partitions.is_empty());
    }

    #[test]
    fn a_missing_archive_directory_is_reported_not_treated_as_empty() {
        let d = tmp();
        let (found, cov) = find_instance(&d.path().join("gone"), &all, 1, &ColdBudget::default());
        assert!(found.is_none());
        assert!(!cov.complete());
        assert_eq!(cov.unavailable.len(), 1);
    }

    #[test]
    fn a_deleted_segment_is_reported_unavailable() {
        let d = tmp();
        seeded(d.path());
        let (_, at) = find_instance(d.path(), &all, 30, &ColdBudget::default())
            .0
            .unwrap();
        std::fs::remove_file(d.path().join(&at.segment)).unwrap();
        let (found, cov) = find_instance(d.path(), &all, 30, &ColdBudget::default());
        assert!(found.is_none());
        assert!(!cov.complete());
        assert_eq!(cov.unavailable[0].file, at.segment);
    }

    #[test]
    fn scan_is_newest_first_deduplicated_and_complete() {
        let d = tmp();
        seeded(d.path());
        // A crash re-archived key 30's batch: a duplicate in the archive.
        let mut b = DirArchive::open(d.path(), 2, 1 << 20).unwrap();
        b.append(&[record(30)], 1_700_000_000_000 + 2 * DAY + 1)
            .unwrap();
        drop(b);
        let mut keys = Vec::new();
        let cov = scan(d.path(), &all, &ColdBudget::default(), |rec, _| {
            keys.push(rec.instance_key);
            ControlFlow::Continue(())
        });
        assert!(cov.complete(), "{cov:?}");
        assert_eq!(keys, vec![30, 21, 20, 11, 10]);
        assert_eq!(cov.partitions.len(), 2);
        let p1 = &cov.partitions[0];
        assert_eq!((p1.partition, p1.segments_scanned), (1, 2));
        assert_eq!(p1.from_ms, Some(1_700_000_000_000));
        assert_eq!(p1.to_ms, Some(1_700_000_000_000 + DAY));
    }

    #[test]
    fn every_budget_truncates_and_says_why() {
        let d = tmp();
        seeded(d.path());
        let run = |budget: ColdBudget| {
            let mut n = 0usize;
            let cov = scan(d.path(), &all, &budget, |_, _| {
                n += 1;
                ControlFlow::Continue(())
            });
            (n, cov)
        };
        let (n, cov) = run(ColdBudget {
            max_segments: 1,
            ..ColdBudget::default()
        });
        assert_eq!((n, cov.truncated), (1, Some(Truncation::Segments)));
        assert!(!cov.complete());

        let (n, cov) = run(ColdBudget {
            max_records: 2,
            ..ColdBudget::default()
        });
        assert_eq!((n, cov.truncated), (2, Some(Truncation::Records)));

        let (n, cov) = run(ColdBudget {
            max_bytes: 1,
            ..ColdBudget::default()
        });
        assert_eq!((n, cov.truncated), (0, Some(Truncation::Bytes)));

        let (n, cov) = run(ColdBudget {
            timeout: Duration::ZERO,
            ..ColdBudget::default()
        });
        assert_eq!((n, cov.truncated), (0, Some(Truncation::Timeout)));
    }

    #[test]
    fn a_manifest_cannot_point_outside_the_archive() {
        assert!(
            parse_manifest_line(
                r#"{"file":"../etc/passwd","minKey":1,"maxKey":2,"archivedAtMs":3}"#,
                1
            )
            .is_none()
        );
        assert!(parse_manifest_line(
            r#"{"file":"history-p1-20260101-0000.ndjson.gz","minKey":1,"maxKey":2,"archivedAtMs":3}"#,
            1
        )
        .is_some());
    }

    #[test]
    fn an_inverted_manifest_range_is_unreadable_not_a_miss() {
        let line = |lo: u64, hi: u64| {
            format!(
                r#"{{"file":"history-p1-20260101-0000.ndjson.gz","minKey":{lo},"maxKey":{hi},"archivedAtMs":3}}"#
            )
        };
        assert!(parse_manifest_line(&line(20, 10), 1).is_none());
        assert!(parse_manifest_line(&line(10, 10), 1).is_some());
    }

    #[test]
    fn a_corrupt_manifest_line_is_reported() {
        let d = tmp();
        seeded(d.path());
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(d.path().join("manifest-p1.ndjson"))
            .unwrap();
        f.write_all(b"{garbage\n").unwrap();
        let cov = scan(d.path(), &all, &ColdBudget::default(), |_, _| {
            ControlFlow::Continue(())
        });
        assert!(!cov.complete());
        assert!(cov.unavailable[0].reason.contains("manifest line"));
    }

    fn record_in_state(key: u64, state: u64) -> String {
        serde_json::json!({
            "format": 1,
            "instanceKey": key,
            "tables": {"process_instances": [{"key": key, "state": state}]},
        })
        .to_string()
    }

    fn state_of(rec: &ArchivedInstance) -> serde_json::Value {
        serde_json::to_value(&rec.tables).unwrap()["process_instances"][0]["state"].clone()
    }

    /// A clock rollback opens a new segment whose timestamps are older than
    /// the segment holding the stale copy; append order must still win, for
    /// the point lookup and the scan alike.
    #[test]
    fn after_a_clock_rollback_the_later_appended_copy_wins() {
        let d = tmp();
        let day = 86_400_000u64;
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record_in_state(5, 1)], 1_700_000_000_000 + day)
            .unwrap();
        // The clock moved back a day: a new segment, older timestamps, newer copy.
        a.append(&[record_in_state(5, 2)], 1_700_000_000_000)
            .unwrap();
        drop(a);
        let (found, cov) = find_instance(d.path(), &all, 5, &ColdBudget::default());
        assert!(cov.complete(), "{cov:?}");
        assert_eq!(state_of(&found.unwrap().0), 2);
        let mut seen = Vec::new();
        let cov = scan(d.path(), &all, &ColdBudget::default(), |rec, _| {
            seen.push(state_of(&rec));
            ControlFlow::Continue(())
        });
        assert!(cov.complete(), "{cov:?}");
        assert_eq!(seen, vec![serde_json::json!(2)]);
    }

    /// A gzip member whose manifest append failed leaves the segment holding
    /// more records than acknowledged; later records' batches are then
    /// unknown, so the read is reported, not dated from the wrong batch.
    #[test]
    fn an_unacknowledged_member_makes_the_segment_ambiguous() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000).unwrap();
        drop(a);
        let seg = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.to_string_lossy().ends_with(".ndjson.gz"))
            .unwrap();
        let member = std::fs::read(&seg).unwrap();
        // The orphan member: durable bytes, no manifest entry.
        let mut f = std::fs::OpenOptions::new().append(true).open(&seg).unwrap();
        std::io::Write::write_all(&mut f, &member).unwrap();
        drop(f);
        let (_, cov) = find_instance(d.path(), &all, 1, &ColdBudget::default());
        assert!(!cov.complete(), "{cov:?}");
        assert!(
            cov.unavailable[0].reason.contains("unacknowledged"),
            "{cov:?}"
        );
        assert_eq!(cov.partitions[0].segments_scanned, 0, "{cov:?}");
    }

    /// #3046 review: a record read from a segment whose manifest counts do
    /// not match (an orphan member from a failed append) carries position 0,
    /// so no sequence boundary can cover it.
    #[test]
    fn records_of_an_inconsistent_segment_carry_no_position() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000).unwrap();
        drop(a);
        let seg = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|x| x == "gz"))
            .unwrap();
        let member = std::fs::read(&seg).unwrap();
        let mut f = std::fs::OpenOptions::new().append(true).open(&seg).unwrap();
        std::io::Write::write_all(&mut f, &member).unwrap();
        drop(f);
        let mut seen = Vec::new();
        let cov = scan(d.path(), &all, &ColdBudget::default(), |rec, at| {
            seen.push((rec.instance_key, at.archived_seq));
            ControlFlow::Continue(())
        });
        assert!(!cov.complete(), "{cov:?}");
        assert_eq!(seen, vec![(1, 0)]);
    }

    /// #3046: a record's manifest position is its batch's entry, in append
    /// order whatever its `archivedAtMs` (here the clock rolled back), and a
    /// read reports each fully read manifest's entry count, which
    /// [`manifest_entry_count`] reproduces from the directory.
    #[test]
    fn records_carry_their_manifest_position_across_a_clock_rollback() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000 + 9).unwrap();
        a.append(&[record(2)], 1_700_000_000_000).unwrap();
        drop(a);
        let mut seen = Vec::new();
        let cov = scan(d.path(), &all, &ColdBudget::default(), |rec, at| {
            seen.push((rec.instance_key, at.archived_seq, at.archived_at_ms));
            ControlFlow::Continue(())
        });
        assert!(cov.complete(), "{cov:?}");
        seen.sort_unstable();
        assert_eq!(
            seen,
            vec![(1, 1, 1_700_000_000_000 + 9), (2, 2, 1_700_000_000_000)]
        );
        assert_eq!(cov.manifest_entries.get(&1), Some(&2), "{cov:?}");
        assert_eq!(manifest_entry_count(d.path(), 1).unwrap(), 2);
        assert_eq!(manifest_entry_count(d.path(), 9).unwrap(), 0);
        let (found, _) = find_instance(d.path(), &all, 2, &ColdBudget::default());
        assert_eq!(found.unwrap().1.archived_seq, 2);
    }

    /// #3046: a manifest the read did not finish reports no entry count (it
    /// would only be a lower bound), and a torn tail line still counts, so a
    /// recorded count never undercounts.
    #[test]
    fn manifest_entry_counts_never_undercount() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000).unwrap();
        a.append(&[record(2)], 1_700_000_000_000).unwrap();
        drop(a);
        let cov = scan(
            d.path(),
            &all,
            &ColdBudget {
                max_manifest_entries: 1,
                ..ColdBudget::default()
            },
            |_, _| ControlFlow::Continue(()),
        );
        assert_eq!(cov.truncated, Some(Truncation::Manifest), "{cov:?}");
        assert!(cov.manifest_entries.is_empty(), "{cov:?}");
        let manifest = d.path().join("manifest-p1.ndjson");
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&manifest)
            .unwrap();
        std::io::Write::write_all(&mut f, b"{\"file\":").unwrap();
        drop(f);
        assert_eq!(manifest_entry_count(d.path(), 1).unwrap(), 3);
    }

    #[test]
    fn a_key_archived_twice_into_one_segment_resolves_to_the_newest_copy() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record_in_state(7, 1), record(8)], 1_700_000_000_000)
            .unwrap();
        // Retention re-archived 7 after an update, into the same open segment.
        a.append(&[record_in_state(7, 2)], 1_700_000_000_000 + 5)
            .unwrap();
        drop(a);
        let (found, cov) = find_instance(d.path(), &all, 7, &ColdBudget::default());
        assert!(cov.complete(), "{cov:?}");
        let (rec, at) = found.unwrap();
        assert_eq!(state_of(&rec), 2);
        assert_eq!(at.archived_at_ms, 1_700_000_000_000 + 5);

        let mut seen = Vec::new();
        scan(d.path(), &all, &ColdBudget::default(), |rec, at| {
            seen.push((rec.instance_key, state_of(&rec), at.archived_at_ms));
            ControlFlow::Continue(())
        });
        assert_eq!(
            seen,
            vec![
                (7, serde_json::json!(2), 1_700_000_000_000 + 5),
                (8, serde_json::json!(1), 1_700_000_000_000),
            ]
        );
    }

    /// #2734: a corrupt record still occupies its batch slot, so the records
    /// after it are dated by their own batch, not shifted into an earlier one.
    #[test]
    fn a_skipped_corrupt_record_does_not_shift_later_archive_times() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&["not a record".to_string(), record(5)], 1_700_000_000_000)
            .unwrap();
        a.append(&[record(6)], 1_700_000_000_000 + 9).unwrap();
        drop(a);
        let (found, cov) = find_instance(d.path(), &all, 6, &ColdBudget::default());
        assert_eq!(cov.corrupt_records, 1, "{cov:?}");
        assert_eq!(found.unwrap().1.archived_at_ms, 1_700_000_000_000 + 9);
        let (found, _) = find_instance(d.path(), &all, 5, &ColdBudget::default());
        assert_eq!(found.unwrap().1.archived_at_ms, 1_700_000_000_000);
    }

    #[test]
    fn a_record_is_dated_by_its_own_batch_not_an_overlapping_key_range() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(10), record(30)], 1_700_000_000_000)
            .unwrap();
        // 20 lies inside the first batch's range but was archived later.
        a.append(&[record(20)], 1_700_000_000_000 + 9).unwrap();
        drop(a);
        let (found, _) = find_instance(d.path(), &all, 20, &ColdBudget::default());
        assert_eq!(found.unwrap().1.archived_at_ms, 1_700_000_000_000 + 9);
        let (found, _) = find_instance(d.path(), &all, 30, &ColdBudget::default());
        assert_eq!(found.unwrap().1.archived_at_ms, 1_700_000_000_000);
    }

    #[test]
    fn malformed_segment_lines_count_against_the_scan_budget() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        let garbage: Vec<String> = (0..50).map(|i| format!("not json {i}")).collect();
        a.append(&garbage, 1_700_000_000_000).unwrap();
        drop(a);
        let mut n = 0;
        let cov = scan(
            d.path(),
            &all,
            &ColdBudget {
                max_records: 5,
                ..ColdBudget::default()
            },
            |_, _| {
                n += 1;
                ControlFlow::Continue(())
            },
        );
        assert_eq!(n, 0);
        assert_eq!(cov.truncated, Some(Truncation::Records));
        assert!(cov.corrupt_records <= 5, "{cov:?}");
    }

    #[test]
    fn an_oversized_record_line_is_rejected_not_decoded() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        let big = format!(
            r#"{{"format":1,"instanceKey":7,"tables":{{"pad":[["{}"]]}}}}"#,
            "x".repeat(4096)
        );
        a.append(&[record(5), big], 1_700_000_000_000).unwrap();
        drop(a);
        let mut keys = Vec::new();
        let cov = scan(
            d.path(),
            &all,
            &ColdBudget {
                max_record_bytes: 1024,
                ..ColdBudget::default()
            },
            |rec, _| {
                keys.push(rec.instance_key);
                ControlFlow::Continue(())
            },
        );
        assert_eq!(keys, vec![5], "the oversized record must not decode");
        assert_eq!(cov.corrupt_records, 1, "{cov:?}");
    }

    #[test]
    fn a_budget_met_exactly_is_not_truncation() {
        // Red before: the record and manifest limits fired before EOF was
        // probed, so an archive holding exactly the budget reported a cut.
        let d = tmp();
        seeded(d.path());
        let entries: usize = std::fs::read_dir(d.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with("manifest-"))
            .map(|e| std::fs::read_to_string(e.path()).unwrap().lines().count())
            .sum();
        let run = |budget: ColdBudget| {
            let mut n = 0usize;
            let cov = scan(d.path(), &all, &budget, |_, _| {
                n += 1;
                ControlFlow::Continue(())
            });
            (n, cov)
        };
        let (n, cov) = run(ColdBudget {
            max_records: 5,
            ..ColdBudget::default()
        });
        assert_eq!((n, cov.truncated), (5, None), "{cov:?}");
        assert!(cov.complete(), "{cov:?}");
        let (n, cov) = run(ColdBudget {
            max_records: 4,
            ..ColdBudget::default()
        });
        assert_eq!((n, cov.truncated), (4, Some(Truncation::Records)));

        let (n, cov) = run(ColdBudget {
            max_manifest_entries: entries,
            ..ColdBudget::default()
        });
        assert_eq!((n, cov.truncated), (5, None), "{cov:?}");
        let (_, cov) = run(ColdBudget {
            max_manifest_entries: entries - 1,
            ..ColdBudget::default()
        });
        assert_eq!(cov.truncated, Some(Truncation::Manifest));

        let (found, cov) = find_instance(
            d.path(),
            &all,
            30,
            &ColdBudget {
                max_records: 1,
                max_manifest_entries: entries,
                ..ColdBudget::default()
            },
        );
        assert_eq!(found.map(|(r, _)| r.instance_key), Some(30));
        assert!(cov.complete(), "{cov:?}");
    }

    #[test]
    fn manifest_indexing_is_bounded_by_entries_and_line_length() {
        let d = tmp();
        seeded(d.path());
        let cov = scan(
            d.path(),
            &all,
            &ColdBudget {
                max_manifest_entries: 1,
                ..ColdBudget::default()
            },
            |_, _| ControlFlow::Continue(()),
        );
        assert_eq!(cov.truncated, Some(Truncation::Manifest));

        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(d.path().join("manifest-p1.ndjson"))
            .unwrap();
        f.write_all(&vec![b'x'; MAX_MANIFEST_LINE * 4]).unwrap();
        f.write_all(b"\n").unwrap();
        drop(f);
        let mut keys = Vec::new();
        let cov = scan(d.path(), &all, &ColdBudget::default(), |rec, _| {
            keys.push(rec.instance_key);
            ControlFlow::Continue(())
        });
        assert_eq!(keys.len(), 5, "valid entries still index");
        assert!(
            cov.unavailable.iter().any(|u| u.reason.contains("exceeds")),
            "{cov:?}"
        );
    }

    #[test]
    fn an_endless_line_stops_at_the_cap_instead_of_draining() {
        // `io::repeat` never yields a newline: draining it would never return.
        let mut r = io::BufReader::new(io::repeat(b'x'));
        let mut buf = Vec::new();
        let out = read_bounded_line(&mut r, MAX_MANIFEST_LINE, &mut buf, || false).unwrap();
        assert_eq!(out, BoundedLine::Overflow);
        assert!(buf.is_empty(), "an oversized line is never buffered");
    }

    #[test]
    fn a_line_read_stops_at_the_deadline() {
        let mut r = io::BufReader::new(io::repeat(b'x'));
        let mut buf = Vec::new();
        let out = read_bounded_line(&mut r, usize::MAX, &mut buf, || true).unwrap();
        assert_eq!(out, BoundedLine::Deadline);
    }

    #[test]
    fn the_deadline_covers_manifest_indexing() {
        let d = tmp();
        seeded(d.path());
        let (found, cov) = find_instance(
            d.path(),
            &all,
            21,
            &ColdBudget {
                timeout: Duration::ZERO,
                ..ColdBudget::default()
            },
        );
        assert!(found.is_none());
        assert_eq!(cov.truncated, Some(Truncation::Timeout));
        assert!(cov.partitions.is_empty(), "no segment was read: {cov:?}");
    }

    #[test]
    fn segments_without_their_manifest_are_reported_not_an_empty_archive() {
        let d = tmp();
        seeded(d.path());
        std::fs::remove_file(d.path().join("manifest-p1.ndjson")).unwrap();
        let (found, cov) = find_instance(d.path(), &all, 21, &ColdBudget::default());
        assert!(found.is_none());
        assert!(!cov.complete(), "{cov:?}");
        assert!(cov.unavailable[0].file.contains("manifest-p1"));
        let cov = scan(d.path(), &all, &ColdBudget::default(), |_, _| {
            ControlFlow::Continue(())
        });
        assert!(!cov.complete(), "{cov:?}");
    }

    #[test]
    fn a_segment_cut_at_a_member_boundary_is_reported_short() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000).unwrap();
        let seg = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.to_string_lossy().ends_with(".ndjson.gz"))
            .unwrap();
        let first_member = std::fs::metadata(&seg).unwrap().len();
        a.append(&[record(2)], 1_700_000_000_000 + 1).unwrap();
        drop(a);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&seg)
            .unwrap()
            .set_len(first_member)
            .unwrap();
        let (found, cov) = find_instance(d.path(), &all, 2, &ColdBudget::default());
        assert!(found.is_none());
        assert!(!cov.complete(), "{cov:?}");
        assert!(cov.unavailable[0].reason.contains("short segment"));
        // An incomplete segment is not counted as covered (its manifest time
        // range includes the missing batch).
        assert_eq!(cov.partitions[0].segments_scanned, 0, "{cov:?}");
        assert_eq!(cov.partitions[0].from_ms, None, "{cov:?}");
    }

    #[test]
    fn archive_generation_changes_with_every_acknowledged_append() {
        let d = tmp();
        assert_eq!(archive_generation(d.path()), Some(vec![]));
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000).unwrap();
        let g1 = archive_generation(d.path());
        assert_eq!(g1, archive_generation(d.path()));
        a.append(&[record(2)], 1_700_000_000_000 + 1).unwrap();
        assert_ne!(g1, archive_generation(d.path()));
        assert_eq!(archive_generation(&d.path().join("missing")), None);
    }

    #[test]
    fn a_torn_segment_is_not_counted_as_scanned() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000).unwrap();
        a.append(&[record(2)], 1_700_000_000_000 + 1).unwrap();
        drop(a);
        let seg = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.to_string_lossy().ends_with(".ndjson.gz"))
            .unwrap();
        let len = std::fs::metadata(&seg).unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&seg)
            .unwrap()
            .set_len(len - 3)
            .unwrap();
        let cov = scan(d.path(), &all, &ColdBudget::default(), |_, _| {
            ControlFlow::Continue(())
        });
        assert!(!cov.complete(), "{cov:?}");
        assert_eq!(cov.partitions[0].segments_scanned, 0, "{cov:?}");
        assert_eq!(cov.partitions[0].to_ms, None, "{cov:?}");
    }

    #[test]
    fn a_budget_stop_between_two_copies_makes_the_hit_inconclusive() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record_in_state(7, 1), record(8)], 1_700_000_000_000)
            .unwrap();
        a.append(&[record_in_state(7, 2)], 1_700_000_000_000 + 5)
            .unwrap();
        drop(a);
        let budget = ColdBudget {
            max_records: 2,
            ..ColdBudget::default()
        };
        let (found, cov) = find_instance(d.path(), &all, 7, &budget);
        // The stale prefix copy may surface, but never as a complete read.
        if let Some((rec, _)) = &found {
            assert_eq!(state_of(rec), 1);
        }
        assert_eq!(cov.truncated, Some(Truncation::Records));
        assert!(!cov.complete());
    }

    #[test]
    fn an_unavailable_newer_segment_makes_an_older_hit_inconclusive() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record_in_state(7, 1)], 1_700_000_000_000)
            .unwrap();
        a.append(&[record_in_state(7, 2)], 1_700_000_000_000 + DAY)
            .unwrap();
        drop(a);
        let (newest, _) = find_instance(d.path(), &all, 7, &ColdBudget::default());
        std::fs::remove_file(d.path().join(newest.unwrap().1.segment)).unwrap();
        let (found, cov) = find_instance(d.path(), &all, 7, &ColdBudget::default());
        assert_eq!(state_of(&found.unwrap().0), 1);
        assert!(!cov.complete(), "{cov:?}");
    }

    #[test]
    fn decoded_bytes_buffered_are_bounded() {
        let d = tmp();
        seeded(d.path());
        let budget = ColdBudget {
            max_retained_bytes: 1,
            ..ColdBudget::default()
        };
        let mut n = 0;
        let cov = scan(d.path(), &all, &budget, |_, _| {
            n += 1;
            ControlFlow::Continue(())
        });
        assert_eq!((n, cov.truncated), (0, Some(Truncation::Bytes)));
    }

    /// #1783: a tombstone is dropped only once no retained segment's key
    /// range holds its key; an undecidable archive drops nothing.
    #[test]
    fn tombstone_sweep_follows_segment_retention() {
        use nanobpmn_engine_core::Event;
        let d = tmp();
        seeded(d.path());
        let model = crate::readstore::ReadModel::single_in_memory();
        let shard = model.shards().remove(0).1;
        assert!(
            shard
                .bind_instance_history_deletion_coverage_archive(1)
                .unwrap()
        );
        for k in [10u64, 20, 99] {
            shard
                .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key: k }])
                .unwrap();
        }
        let deleted = |k| shard.try_is_instance_history_deleted(k).unwrap();
        assert_eq!(
            sweep_instance_history_tombstones(&model, d.path(), 0).unwrap(),
            Some(1)
        );
        assert!(deleted(10) && deleted(20) && !deleted(99));
        // Within the grace period nothing is dropped.
        assert_eq!(
            sweep_instance_history_tombstones(&model, d.path(), TOMBSTONE_GRACE_MS).unwrap(),
            Some(0)
        );
        // Retention removes the segment holding 20..=21.
        let seg20 = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| {
                std::fs::read_to_string(d.path().join("manifest-p1.ndjson"))
                    .unwrap()
                    .lines()
                    .filter(|l| l.contains("\"minKey\":20"))
                    .any(|l| l.contains(&*p.file_name().unwrap().to_string_lossy()))
            })
            .unwrap();
        std::fs::remove_file(seg20).unwrap();
        assert_eq!(
            sweep_instance_history_tombstones(&model, d.path(), 0).unwrap(),
            Some(1)
        );
        assert!(deleted(10) && !deleted(20));
        // A partition whose manifest is gone: undecidable, nothing dropped.
        std::fs::remove_file(d.path().join("manifest-p1.ndjson")).unwrap();
        assert_eq!(retained_key_ranges(d.path()), None);
        assert_eq!(
            sweep_instance_history_tombstones(&model, d.path(), 0).unwrap(),
            Some(0)
        );
        assert!(deleted(10));
    }

    /// #2716: an archive append that timed out but is still running may yet
    /// make a deleted record manifest-listed, so the sweep keeps every
    /// tombstone for that directory until the append has finished.
    #[test]
    fn tombstone_sweep_waits_for_in_flight_archive_appends() {
        use std::sync::{Arc, Mutex};

        use nanobpmn_engine_core::Event;

        use crate::history_archive::{BoundedArchive, in_flight_appends};
        let d = tmp();
        seeded(d.path());
        let model = crate::readstore::ReadModel::single_in_memory();
        let shard = model.shards().remove(0).1;
        assert!(
            shard
                .bind_instance_history_deletion_coverage_archive(1)
                .unwrap()
        );
        shard
            .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key: 99 }])
            .unwrap();
        let gate = Arc::new(Mutex::new(()));
        let held = gate.lock().unwrap();
        let g = gate.clone();
        let mut archive = BoundedArchive::spawn_tracked(
            Box::new(move |_: &[String]| {
                drop(g.lock().unwrap());
                Ok(())
            }),
            Duration::from_millis(50),
            Some(d.path()),
        )
        .unwrap();
        let err = archive.append(&["{}".to_string()]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(in_flight_appends(d.path()), 1);
        assert_eq!(
            sweep_instance_history_tombstones(&model, d.path(), 0).unwrap(),
            None
        );
        assert!(shard.try_is_instance_history_deleted(99).unwrap());
        drop(held);
        let deadline = Instant::now() + Duration::from_secs(10);
        while in_flight_appends(d.path()) > 0 {
            assert!(Instant::now() < deadline, "append never finished");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            sweep_instance_history_tombstones(&model, d.path(), 0).unwrap(),
            Some(1)
        );
        assert!(!shard.try_is_instance_history_deleted(99).unwrap());
    }

    /// #2716: a capture or append attempted while a sweep is running is
    /// refused at once (never waits), so it can neither overlap the
    /// reclamation nor stall the pruner's WAL checkpoint behind a stuck sweep.
    #[test]
    fn capture_started_mid_sweep_is_refused_without_blocking() {
        use std::sync::mpsc;

        use crate::history_archive::{BoundedArchive, exclusive_sweep, in_flight_appends};
        let d = tmp();
        let path = d.path().to_path_buf();
        let (in_sweep, sweep_entered) = mpsc::channel();
        let (finish, finish_rx) = mpsc::channel::<()>();
        let sweeper = std::thread::spawn(move || {
            exclusive_sweep(&path, || {
                in_sweep.send(()).unwrap();
                finish_rx.recv().unwrap();
            })
        });
        sweep_entered.recv().unwrap();
        let archive = BoundedArchive::spawn_tracked(
            Box::new(|_: &[String]| Ok(())),
            Duration::from_secs(5),
            Some(d.path()),
        )
        .unwrap();
        let (captured, captured_rx) = mpsc::channel();
        // Refused at once, never waited for: a sweep stuck on a stalled
        // archive mount must not stall the pruner's WAL checkpoint.
        let capturer = std::thread::spawn(move || {
            let mut archive = archive;
            let refused = archive.begin_capture().map(|_| ()).map_err(|e| e.kind());
            let appended = archive.append(&["x".to_string()]).map_err(|e| e.kind());
            captured.send((refused, appended)).unwrap();
            archive
        });
        let (refused, appended) = captured_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("capture admission blocked while the sweep held the directory");
        assert_eq!(refused, Err(std::io::ErrorKind::WouldBlock));
        assert_eq!(appended, Err(std::io::ErrorKind::WouldBlock));
        assert_eq!(in_flight_appends(d.path()), 0);
        finish.send(()).unwrap();
        assert_eq!(sweeper.join().unwrap(), Some(()));
        let archive = capturer.join().unwrap();
        assert!(archive.begin_capture().unwrap().is_some());
    }

    /// #2716: the window between capturing records and handing them to the
    /// archive worker is covered too — a capture guard taken before capture
    /// blocks the sweep until the pass releases it.
    #[test]
    fn tombstone_sweep_waits_for_an_open_capture_window() {
        use nanobpmn_engine_core::Event;

        use crate::history_archive::{BoundedArchive, in_flight_appends};
        let d = tmp();
        seeded(d.path());
        let model = crate::readstore::ReadModel::single_in_memory();
        let shard = model.shards().remove(0).1;
        assert!(
            shard
                .bind_instance_history_deletion_coverage_archive(1)
                .unwrap()
        );
        shard
            .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key: 99 }])
            .unwrap();
        let archive = BoundedArchive::spawn_tracked(
            Box::new(|_: &[String]| Ok(())),
            Duration::from_secs(5),
            Some(d.path()),
        )
        .unwrap();
        let capture = archive.begin_capture().unwrap();
        assert!(capture.is_some());
        assert_eq!(in_flight_appends(d.path()), 1);
        assert_eq!(
            sweep_instance_history_tombstones(&model, d.path(), 0).unwrap(),
            None
        );
        assert!(shard.try_is_instance_history_deleted(99).unwrap());
        drop(capture);
        assert_eq!(in_flight_appends(d.path()), 0);
        assert_eq!(
            sweep_instance_history_tombstones(&model, d.path(), 0).unwrap(),
            Some(1)
        );
        assert!(
            BoundedArchive::spawn(Box::new(|_: &[String]| Ok(())), Duration::from_secs(1))
                .unwrap()
                .begin_capture()
                .unwrap()
                .is_none()
        );
    }

    fn segments_of(dir: &Path) -> Vec<std::path::PathBuf> {
        let mut v: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.to_string_lossy().ends_with(".ndjson.gz"))
            .collect();
        v.sort();
        v
    }

    /// Rotation seals the closed segment (#2677); the open one is not sealed.
    #[test]
    fn rotation_seals_the_closed_segment_only() {
        let d = tmp();
        seeded(d.path());
        let sealed: Vec<_> = segments_of(d.path())
            .into_iter()
            .filter(|p| crate::history_seal::open_sealed(p).is_some())
            .collect();
        assert_eq!(sealed.len(), 1, "{sealed:?}");
        assert!(sealed[0].to_string_lossy().contains("history-p1-"));
        let s = crate::history_seal::open_sealed(&sealed[0]).unwrap();
        assert_eq!(s.records(), 2);
    }

    /// Sidecar row validation is bounded by the cold-read deadline (#2677):
    /// an expired deadline abandons it instead of scanning the whole index.
    #[test]
    fn sealed_validation_honours_the_deadline() {
        let d = tmp();
        seeded(d.path());
        let seg = segments_of(d.path())
            .into_iter()
            .find(|p| crate::history_seal::open_sealed(p).is_some())
            .unwrap();
        let now = Instant::now();
        assert!(crate::history_seal::open_sealed_until(&seg, Some(now)).is_none());
        let later = now + std::time::Duration::from_secs(60);
        let s = crate::history_seal::open_sealed_until(&seg, Some(later)).expect("in budget");
        assert_eq!(s.records(), 2);
    }

    /// Lock contention on the sidecar is bounded by the cold-read deadline
    /// (#2677): SQLite's busy handler waits outside the progress handler, so
    /// without a budget-derived `busy_timeout` a write-locked sidecar would
    /// stall validation for the default five seconds. It must instead give up
    /// within the budget and fall back to gzip (`None`).
    #[test]
    fn sealed_validation_under_write_lock_falls_back_within_budget() {
        let d = tmp();
        seeded(d.path());
        let seg = segments_of(d.path())
            .into_iter()
            .find(|p| crate::history_seal::open_sealed(p).is_some())
            .unwrap();
        let side = crate::history_seal::sidecar_path(&seg);
        let locker = rusqlite::Connection::open(&side).unwrap();
        locker.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let budget = std::time::Duration::from_millis(200);
        let started = Instant::now();
        assert!(crate::history_seal::open_sealed_until(&seg, Some(started + budget)).is_none());
        let took = started.elapsed();
        assert!(
            took < std::time::Duration::from_secs(2),
            "validation blocked {took:?} on a locked sidecar, budget {budget:?}"
        );
        locker.execute_batch("ROLLBACK").unwrap();
        assert!(
            crate::history_seal::open_sealed_until(
                &seg,
                Some(Instant::now() + std::time::Duration::from_secs(60))
            )
            .is_some()
        );
    }

    /// Keys of partition 4096+ exceed `i64::MAX` (#2677): they seal, and the
    /// indexed lookup finds them, as do low keys beside them.
    #[test]
    fn high_partition_keys_seal_and_are_found() {
        let d = tmp();
        let high = [
            (4096u64 << 51) | 7,
            (8191u64 << 51) | 9,
            u64::MAX,
            i64::MAX as u64 + 1,
        ];
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        let recs: Vec<String> = high.iter().chain(&[5u64]).map(|k| record(*k)).collect();
        a.append(&recs, 1_700_000_000_000).unwrap();
        a.append(&[record(6)], 1_700_000_000_000 + DAY).unwrap();
        a.flush_seals();
        let seg = segments_of(d.path())
            .into_iter()
            .find(|p| crate::history_seal::open_sealed(p).is_some())
            .expect("segment with high keys sealed");
        let s = crate::history_seal::open_sealed(&seg).unwrap();
        assert_eq!(s.records(), 5);
        for k in high.iter().chain(&[5u64]) {
            let mut hits = 0;
            s.by_key(*k, MAX_RECORD_BYTES, |_, row| {
                match row {
                    crate::history_seal::Row::Record(r) => assert_eq!(r.instance_key, *k),
                    crate::history_seal::Row::Corrupt => panic!("corrupt"),
                }
                hits += 1;
                ControlFlow::Continue(())
            })
            .unwrap();
            assert_eq!(hits, 1, "key {k}");
            let (found, cov) = find_instance(d.path(), &all, *k, &ColdBudget::default());
            assert_eq!(found.unwrap().0.instance_key, *k);
            assert!(cov.complete());
        }
    }

    /// Re-sealing over an unusable sidecar replaces it (the rename-over
    /// path Windows takes with `MOVEFILE_REPLACE_EXISTING`), and a rename
    /// that cannot replace — a directory in the way, as a sidecar held open
    /// is on Windows — fails the seal without leaking the temp file, leaving
    /// the gzip segment readable.
    #[test]
    fn seal_rename_replaces_or_fails_cleanly() {
        let d = tmp();
        seeded(d.path());
        let seg = segments_of(d.path())
            .into_iter()
            .find(|p| crate::history_seal::open_sealed(p).is_some())
            .unwrap();
        let side = crate::history_seal::sidecar_path(&seg);
        let tmp_side = std::path::PathBuf::from(format!("{}.tmp", side.display()));
        std::fs::write(&side, b"not sqlite").unwrap();
        assert!(crate::history_seal::open_sealed(&seg).is_none());
        assert_eq!(
            crate::history_seal::seal_segment(&seg, Some(2)).unwrap(),
            crate::history_seal::SealOutcome::Sealed(2)
        );
        assert!(crate::history_seal::open_sealed(&seg).is_some());
        assert!(!tmp_side.exists());
        std::fs::remove_file(&side).unwrap();
        std::fs::create_dir_all(side.join("blocker")).unwrap();
        assert!(crate::history_seal::seal_segment(&seg, Some(2)).is_err());
        assert!(!tmp_side.exists(), "temp sidecar leaked");
        assert!(crate::history_seal::open_sealed(&seg).is_none());
        let (found, cov) = find_instance(d.path(), &all, 10, &ColdBudget::default());
        assert_eq!(found.unwrap().0.instance_key, 10);
        assert!(cov.complete());
    }

    /// Sealing works under a directory whose path has spaces and non-ASCII
    /// characters (Windows profile paths, macOS Application Support).
    #[test]
    fn sealing_handles_spaced_unicode_paths() {
        let d = tmp();
        let dir = d.path().join("Application Support ü");
        std::fs::create_dir_all(&dir).unwrap();
        seeded(&dir);
        let sealed = segments_of(&dir)
            .into_iter()
            .filter(|p| crate::history_seal::open_sealed(p).is_some())
            .count();
        assert_eq!(sealed, 1);
        let (found, _) = find_instance(&dir, &all, 20, &ColdBudget::default());
        assert_eq!(found.unwrap().0.instance_key, 20);
    }

    /// Indexed lookups are bounded by the cold-read deadline (#2677): a
    /// sidecar opened in budget refuses to stream once the deadline passes,
    /// and a cold lookup with an exhausted budget reports a timeout.
    #[test]
    fn sealed_lookup_honours_the_deadline() {
        let d = tmp();
        seeded(d.path());
        let seg = segments_of(d.path())
            .into_iter()
            .find(|p| crate::history_seal::open_sealed(p).is_some())
            .unwrap();
        // Open with no deadline (no timing-sensitive setup budget), then
        // expire the handle deterministically.
        let mut s = crate::history_seal::open_sealed(&seg).expect("sealed");
        s.set_deadline_for_test(Some(Instant::now()));
        let err = s
            .by_key(10, MAX_RECORD_BYTES, |_, _| ControlFlow::Continue(()))
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        let err = s
            .each(MAX_RECORD_BYTES, |_, _| ControlFlow::Continue(()))
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        let budget = ColdBudget {
            timeout: Duration::ZERO,
            ..ColdBudget::default()
        };
        let (found, cov) = find_instance(d.path(), &all, 10, &budget);
        assert!(found.is_none());
        assert_eq!(cov.truncated, Some(Truncation::Timeout));
    }

    /// A restarted writer never reopens the previous writer's open segment,
    /// so it seals it from the manifest's acknowledged count (#2677).
    #[test]
    fn reopen_seals_the_previous_writers_open_segment() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000).unwrap();
        a.append(&[record(2), record(3)], 1_700_000_000_001)
            .unwrap();
        drop(a);
        let first = segments_of(d.path()).pop().unwrap();
        assert!(crate::history_seal::open_sealed(&first).is_none());
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(4)], 1_700_000_000_002).unwrap();
        a.flush_seals();
        let s = crate::history_seal::open_sealed(&first).expect("sealed on reopen");
        assert_eq!(s.records(), 3);
        // The new writer's open segment stays unsealed.
        let open = segments_of(d.path()).pop().unwrap();
        assert_ne!(open, first);
        assert!(crate::history_seal::open_sealed(&open).is_none());
    }

    /// A sealed segment answers point lookups from its index, without
    /// decompressing the gzip segment: with the gzip bytes scrambled (same
    /// length) the lookup still hits and is complete.
    #[test]
    fn sealed_segment_serves_point_lookups_from_the_index() {
        let d = tmp();
        seeded(d.path());
        let seg = segments_of(d.path())
            .into_iter()
            .find(|p| crate::history_seal::open_sealed(p).is_some())
            .unwrap();
        let (before, _) = find_instance(d.path(), &all, 11, &ColdBudget::default());
        let len = std::fs::metadata(&seg).unwrap().len();
        std::fs::write(&seg, vec![0u8; usize::try_from(len).unwrap()]).unwrap();
        let (found, cov) = find_instance(d.path(), &all, 11, &ColdBudget::default());
        assert!(cov.complete(), "{cov:?}");
        assert_eq!(found, before);
        let (rec, at) = found.unwrap();
        assert_eq!(rec.instance_key, 11);
        assert_eq!(at.archived_at_ms, 1_700_000_000_000);
        // Scans read the sidecar too.
        let mut keys = Vec::new();
        let cov = scan(d.path(), &all, &ColdBudget::default(), |r, _| {
            keys.push(r.instance_key);
            ControlFlow::Continue(())
        });
        assert!(cov.complete(), "{cov:?}");
        keys.sort_unstable();
        assert_eq!(keys, vec![10, 11, 20, 21, 30]);
    }

    /// A sidecar whose segment changed length is stale and ignored: the gzip
    /// segment is read (and its damage reported), never the stale index.
    #[test]
    fn stale_sidecar_is_ignored() {
        let d = tmp();
        seeded(d.path());
        let seg = segments_of(d.path())
            .into_iter()
            .find(|p| crate::history_seal::open_sealed(p).is_some())
            .unwrap();
        std::fs::write(&seg, b"garbage").unwrap();
        assert!(crate::history_seal::open_sealed(&seg).is_none());
        let (found, cov) = find_instance(d.path(), &all, 11, &ColdBudget::default());
        assert!(found.is_none());
        assert!(!cov.complete());
    }

    /// Sealed and gzip reads agree record for record, including duplicate
    /// precedence and archive times.
    #[test]
    fn sealed_and_gzip_reads_agree() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1), record(2)], 1_700_000_000_000)
            .unwrap();
        a.append(&[record(2), record(3)], 1_700_000_000_100)
            .unwrap();
        drop(a);
        let collect = |dir: &Path| {
            let mut out = Vec::new();
            let cov = scan(dir, &all, &ColdBudget::default(), |r, at| {
                out.push((r, at));
                ControlFlow::Continue(())
            });
            assert!(cov.complete());
            let hits: Vec<_> = (1..=3)
                .map(|k| find_instance(dir, &all, k, &ColdBudget::default()).0)
                .collect();
            (out, hits)
        };
        let gz = collect(d.path());
        let seg = segments_of(d.path()).pop().unwrap();
        assert_eq!(
            crate::history_seal::seal_segment(&seg, Some(4)).unwrap(),
            crate::history_seal::SealOutcome::Sealed(4)
        );
        // An existing seal is re-checked against a supplied count.
        assert_eq!(
            crate::history_seal::seal_segment(&seg, Some(4)).unwrap(),
            crate::history_seal::SealOutcome::AlreadySealed
        );
        assert!(crate::history_seal::seal_segment(&seg, Some(5)).is_err());
        assert!(crate::history_seal::sidecar_path(&seg).exists());
        assert_eq!(collect(d.path()), gz);
        assert_eq!(
            gz.1[1].as_ref().unwrap().1.archived_at_ms,
            1_700_000_000_100
        );
    }

    /// A segment whose record count disagrees with the manifest is not sealed.
    #[test]
    fn seal_refuses_an_unverifiable_segment() {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000).unwrap();
        drop(a);
        let seg = segments_of(d.path()).pop().unwrap();
        assert!(crate::history_seal::seal_segment(&seg, Some(2)).is_err());
        assert!(crate::history_seal::seal_segment(&seg, None).is_err());
        assert!(!crate::history_seal::sidecar_path(&seg).exists());
    }

    /// A blank line counts against a bounded scan's record budget on the
    /// gzip path, so a sidecar that skipped it would change bounded-scan
    /// answers after sealing: such a segment is refused, not sealed.
    #[test]
    fn seal_refuses_a_segment_with_a_blank_line() {
        use std::io::Write as _;
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        a.append(&[record(1)], 1_700_000_000_000).unwrap();
        drop(a);
        let seg = segments_of(d.path()).pop().unwrap();
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(format!("\n{}\n", record(2)).as_bytes())
            .unwrap();
        let member = gz.finish().unwrap();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&seg)
            .unwrap()
            .write_all(&member)
            .unwrap();
        assert!(crate::history_seal::seal_segment(&seg, Some(2)).is_err());
        assert!(!crate::history_seal::sidecar_path(&seg).exists());
    }

    /// Seals the single segment of a fresh archive holding `batches`.
    fn sealed_dir(batches: &[&[u64]]) -> (TmpDir, std::path::PathBuf) {
        let d = tmp();
        let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
        let mut n = 0u64;
        for (i, b) in batches.iter().enumerate() {
            let lines: Vec<String> = b.iter().map(|k| record(*k)).collect();
            n += lines.len() as u64;
            a.append(&lines, 1_700_000_000_000 + i as u64).unwrap();
        }
        drop(a);
        let seg = segments_of(d.path()).pop().unwrap();
        crate::history_seal::seal_segment(&seg, Some(n)).unwrap();
        assert!(crate::history_seal::open_sealed(&seg).is_some());
        (d, seg)
    }

    fn sidecar_exec(seg: &Path, sql: &str) {
        let c = rusqlite::Connection::open(crate::history_seal::sidecar_path(seg)).unwrap();
        c.execute_batch(sql).unwrap();
    }

    /// The sealed path enforces the caller's record-size cap like the gzip
    /// path: an oversized record is counted corrupt, never returned (#2677).
    #[test]
    fn sealed_reads_enforce_the_record_size_cap() {
        let (d, _seg) = sealed_dir(&[&[1, 2]]);
        let budget = ColdBudget {
            max_record_bytes: 8,
            ..ColdBudget::default()
        };
        let (found, cov) = find_instance(d.path(), &all, 1, &budget);
        assert!(found.is_none());
        assert_eq!(cov.corrupt_records, 1, "{cov:?}");
        let mut n = 0;
        let cov = scan(d.path(), &all, &budget, |_, _| {
            n += 1;
            ControlFlow::Continue(())
        });
        assert_eq!((n, cov.corrupt_records), (0, 2), "{cov:?}");
    }

    /// Indexed lookups stream under the record budget: many copies of one
    /// key stop at `max_records`, reported as a records truncation.
    #[test]
    fn sealed_point_lookup_is_bounded_by_the_record_budget() {
        let (d, _seg) = sealed_dir(&[&[7, 7, 7, 7, 7]]);
        let budget = ColdBudget {
            max_records: 1,
            ..ColdBudget::default()
        };
        let (_, cov) = find_instance(d.path(), &all, 7, &budget);
        assert_eq!(cov.truncated, Some(Truncation::Records), "{cov:?}");
    }

    /// Corrupt sidecar rows count against the record budget too.
    #[test]
    fn sealed_corrupt_rows_count_against_the_record_budget() {
        let (d, seg) = sealed_dir(&[&[3, 3, 3, 4]]);
        sidecar_exec(&seg, "UPDATE records SET record = 'not json';");
        let budget = ColdBudget {
            max_records: 1,
            ..ColdBudget::default()
        };
        let cov = scan(d.path(), &all, &budget, |_, _| ControlFlow::Continue(()));
        assert_eq!(cov.truncated, Some(Truncation::Records), "{cov:?}");
        assert!(cov.corrupt_records <= 1, "{cov:?}");
        let (_, cov) = find_instance(d.path(), &all, 3, &budget);
        assert_eq!(cov.truncated, Some(Truncation::Records), "{cov:?}");
    }

    /// A sidecar whose records table is unreadable (metadata intact) falls
    /// back to the healthy gzip segment instead of skipping it.
    #[test]
    fn unreadable_sidecar_falls_back_to_the_gzip_segment() {
        let (d, seg) = sealed_dir(&[&[1, 2], &[3]]);
        sidecar_exec(&seg, "DROP TABLE records;");
        assert!(crate::history_seal::open_sealed(&seg).is_none());
        let (found, cov) = find_instance(d.path(), &all, 2, &ColdBudget::default());
        assert!(cov.complete(), "{cov:?}");
        assert_eq!(found.unwrap().0.instance_key, 2);
        let mut keys = Vec::new();
        let cov = scan(d.path(), &all, &ColdBudget::default(), |r, _| {
            keys.push(r.instance_key);
            ControlFlow::Continue(())
        });
        assert!(cov.complete(), "{cov:?}");
        keys.sort_unstable();
        assert_eq!(keys, vec![1, 2, 3]);
    }

    /// A newline-terminated record one byte over the limit is refused by the
    /// sealer, as the gzip reader refuses it.
    #[test]
    fn seal_refuses_an_oversized_newline_terminated_record() {
        use std::io::Write;
        let d = tmp();
        let seg = d.path().join("history-p1-20260101-0000.ndjson.gz");
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(&vec![b'a'; MAX_RECORD_BYTES + 1]).unwrap();
        gz.write_all(b"\n").unwrap();
        std::fs::write(&seg, gz.finish().unwrap()).unwrap();
        let err = crate::history_seal::seal_segment(&seg, Some(1)).unwrap_err();
        assert!(
            err.to_string().contains("exceeds the record limit"),
            "{err}"
        );
        assert!(!crate::history_seal::sidecar_path(&seg).exists());
    }

    /// A sidecar that lost a row while its metadata stayed intact is not
    /// trusted: both scans and indexed lookups read the gzip copy (#2677).
    #[test]
    fn sidecar_with_deleted_rows_falls_back_to_the_gzip_segment() {
        for sql in [
            "DELETE FROM records WHERE instance_key = 2;",
            "UPDATE records SET ord = ord + 10 WHERE instance_key = 1;",
        ] {
            let (d, seg) = sealed_dir(&[&[1, 2], &[3]]);
            sidecar_exec(&seg, sql);
            assert!(crate::history_seal::open_sealed(&seg).is_none(), "{sql}");
            let (found, cov) = find_instance(d.path(), &all, 2, &ColdBudget::default());
            assert!(cov.complete(), "{cov:?}");
            assert_eq!(found.unwrap().0.instance_key, 2);
            let mut keys = Vec::new();
            let cov = scan(d.path(), &all, &ColdBudget::default(), |r, _| {
                keys.push(r.instance_key);
                ControlFlow::Continue(())
            });
            assert!(cov.complete(), "{cov:?}");
            keys.sort_unstable();
            assert_eq!(keys, vec![1, 2, 3]);
        }
    }

    /// A sidecar whose secondary index disagrees with its table (index-only
    /// damage) is not trusted: a lookup must not report a complete miss for a
    /// record the table and gzip segment still hold (#2677).
    #[test]
    fn sidecar_with_a_stale_index_falls_back_to_the_gzip_segment() {
        let (d, seg) = sealed_dir(&[&[1, 2], &[3]]);
        // Index says key 1 where the table says key 2: move the rows to key 1
        // through the index, hide the index, move them back behind its back,
        // then restore it.
        sidecar_exec(
            &seg,
            "UPDATE records SET instance_key = 1 WHERE instance_key = 2;",
        );
        let c = rusqlite::Connection::open(crate::history_seal::sidecar_path(&seg)).unwrap();
        let (root, ddl): (i64, String) = c
            .query_row(
                "SELECT rootpage, sql FROM sqlite_schema WHERE name = 'records_by_key'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        c.execute_batch(
            "PRAGMA writable_schema = ON; \
             DELETE FROM sqlite_schema WHERE name = 'records_by_key';",
        )
        .unwrap();
        drop(c);
        sidecar_exec(&seg, "UPDATE records SET instance_key = 2 WHERE ord = 1;");
        let c = rusqlite::Connection::open(crate::history_seal::sidecar_path(&seg)).unwrap();
        c.execute_batch("PRAGMA writable_schema = ON;").unwrap();
        c.execute(
            "INSERT INTO sqlite_schema (type, name, tbl_name, rootpage, sql) \
             VALUES ('index', 'records_by_key', 'records', ?1, ?2)",
            rusqlite::params![root, ddl],
        )
        .unwrap();
        drop(c);
        assert!(crate::history_seal::open_sealed(&seg).is_none());
        let (found, cov) = find_instance(d.path(), &all, 2, &ColdBudget::default());
        assert!(cov.complete(), "{cov:?}");
        assert_eq!(found.unwrap().0.instance_key, 2);
    }

    // #2677: a sealed sidecar must answer every read exactly as its gzip
    // segment does — never silently skip a record the gzip read returns.

    /// Everything a reader can observe for `keys` under `budget`.
    type Observed = (
        Vec<(u64, u64)>,
        u64,
        Option<Truncation>,
        Vec<(Option<(u64, u64)>, bool)>,
    );

    fn observe(dir: &Path, keys: &[u64], budget: &ColdBudget) -> Observed {
        let mut out = Vec::new();
        let cov = scan(dir, &all, budget, |r, at| {
            out.push((r.instance_key, at.archived_at_ms));
            ControlFlow::Continue(())
        });
        let hits = keys
            .iter()
            .map(|k| {
                let (f, c) = find_instance(dir, &all, *k, budget);
                // A point lookup's corrupt count is not compared: the index
                // reads only the key's rows, the gzip path the whole segment.
                (
                    f.map(|(r, at)| (r.instance_key, at.archived_at_ms)),
                    c.complete(),
                )
            })
            .collect();
        (out, cov.corrupt_records, cov.truncated, hits)
    }

    /// Reads through the sidecar, then with it removed (the gzip path), and
    /// requires identical answers.
    fn assert_parity(dir: &Path, seg: &Path, keys: &[u64], budget: &ColdBudget) -> Observed {
        let side = crate::history_seal::sidecar_path(seg);
        assert!(side.exists());
        let sealed = observe(dir, keys, budget);
        std::fs::remove_file(&side).unwrap();
        let gz = observe(dir, keys, budget);
        assert_eq!(sealed, gz, "sidecar and gzip reads differ");
        gz
    }

    /// A row filed under a key other than its payload's must never make a
    /// point lookup miss (or a scan differ): the sidecar is refused.
    #[test]
    fn mismatched_payload_key_never_skips_a_record() {
        for sql in [
            // Moved to a key nothing else holds.
            "UPDATE records SET instance_key = 9 WHERE instance_key = 2;",
            // Moved onto another live key.
            "UPDATE records SET instance_key = 1 WHERE instance_key = 2;",
            // Two rows swap keys.
            "UPDATE records SET instance_key = 4 - instance_key WHERE instance_key IN (1, 3);",
            // Moved, with a payload whose key cannot be read (#2677): the
            // seal admits only decodable records, so this is damage.
            "UPDATE records SET instance_key = 9, record = 'not json' WHERE instance_key = 2;",
            "UPDATE records SET instance_key = 9, record = '{}' WHERE instance_key = 2;",
            "UPDATE records SET instance_key = 9, record = '{\"instanceKey\":\"x\"}' WHERE instance_key = 2;",
        ] {
            let (d, seg) = sealed_dir(&[&[1, 2], &[3]]);
            sidecar_exec(&seg, sql);
            assert!(crate::history_seal::open_sealed(&seg).is_none(), "{sql}");
            let obs = assert_parity(d.path(), &seg, &[1, 2, 3, 9], &ColdBudget::default());
            assert!(obs.3[1].0.is_some_and(|(k, _)| k == 2), "{sql}: {obs:?}");
        }
    }

    /// A row whose key reads correctly but whose payload no longer decodes
    /// passes validation; reads must then fall back to gzip, never skip it.
    #[test]
    fn undecodable_row_with_matching_key_never_skips_a_record() {
        let (d, seg) = sealed_dir(&[&[1, 2], &[3]]);
        sidecar_exec(
            &seg,
            "UPDATE records SET record = '{\"instanceKey\":2}' WHERE instance_key = 2;",
        );
        let obs = assert_parity(d.path(), &seg, &[1, 2, 3], &ColdBudget::default());
        assert!(obs.3[1].0.is_some_and(|(k, _)| k == 2), "{obs:?}");
    }

    /// A sidecar's validation and every later read share one snapshot
    /// (#2677): another connection cannot delete or move a row between
    /// validation and a lookup, so a lookup never trusts a complete miss for
    /// a record the gzip segment still holds.
    #[test]
    fn rows_changed_after_open_never_make_a_lookup_miss() {
        for sql in [
            "DELETE FROM records WHERE instance_key = 2;",
            "UPDATE records SET instance_key = 9 WHERE instance_key = 2;",
            "UPDATE records SET instance_key = 1 WHERE instance_key = 2;",
        ] {
            let (_d, seg) = sealed_dir(&[&[1, 2]]);
            let sealed = crate::history_seal::open_sealed(&seg).unwrap();
            let c = rusqlite::Connection::open(crate::history_seal::sidecar_path(&seg)).unwrap();
            c.busy_timeout(Duration::ZERO).unwrap();
            let _ = c.execute_batch(sql);
            let mut keys = Vec::new();
            sealed
                .by_key(2, MAX_RECORD_BYTES, |_, row| {
                    if let crate::history_seal::Row::Record(r) = row {
                        keys.push(r.instance_key);
                    }
                    ControlFlow::Continue(())
                })
                .unwrap();
            assert_eq!(keys, vec![2], "{sql}");
            let mut n = 0;
            sealed
                .each(MAX_RECORD_BYTES, |_, _| {
                    n += 1;
                    ControlFlow::Continue(())
                })
                .unwrap();
            assert_eq!(n, 2, "{sql}");
        }
    }

    /// A record the size cap skips keeps its place (#2677): the gzip reader
    /// dates every later record by its own ordinal, as the sidecar does, so
    /// archive times never depend on whether the sidecar is available.
    #[test]
    fn size_capped_records_do_not_shift_archive_times() {
        // Record 100 is longer than record 2; the cap admits only record 2.
        let (d, seg) = sealed_dir(&[&[100], &[2], &[3]]);
        let budget = ColdBudget {
            max_record_bytes: record(2).len(),
            ..ColdBudget::default()
        };
        // Completeness is not compared: the gzip lookup cannot know the
        // skipped record's key, the index can. The times must agree.
        type Times = (Vec<(u64, u64)>, Vec<Option<(u64, u64)>>);
        let times = |o: Observed| -> Times { (o.0, o.3.into_iter().map(|h| h.0).collect()) };
        let sealed = times(observe(d.path(), &[2, 3], &budget));
        std::fs::remove_file(crate::history_seal::sidecar_path(&seg)).unwrap();
        let gz = times(observe(d.path(), &[2, 3], &budget));
        assert_eq!(sealed, gz, "sidecar and gzip archive times differ");
        let want = (1_700_000_000_001, 1_700_000_000_002);
        assert_eq!(gz.1, vec![Some((2, want.0)), Some((3, want.1))], "{gz:?}");
    }

    /// CRLF-terminated records whose size lands on either side of the cap
    /// are accepted or refused identically by both readers: the `\r` counts
    /// toward the cap in both.
    #[test]
    fn crlf_records_at_the_size_boundary_read_identically() {
        for tail in ["\r", "\r\r", ""] {
            let d = tmp();
            let lines: Vec<String> = [1u64, 2]
                .iter()
                .map(|k| format!("{}{tail}", record(*k)))
                .collect();
            let mut a = DirArchive::open(d.path(), 1, 1 << 20).unwrap();
            a.append(&lines, 1_700_000_000_000).unwrap();
            drop(a);
            let seg = segments_of(d.path()).pop().unwrap();
            let body = lines[0].len();
            let text = record(1).len();
            for cap in text.saturating_sub(1)..=body + 1 {
                crate::history_seal::seal_segment(&seg, Some(2)).unwrap();
                let budget = ColdBudget {
                    max_record_bytes: cap,
                    ..ColdBudget::default()
                };
                let obs = assert_parity(d.path(), &seg, &[1, 2], &budget);
                let fits = body <= cap;
                assert_eq!(
                    obs.0.len(),
                    if fits { 2 } else { 0 },
                    "tail {tail:?} cap {cap}"
                );
            }
        }
    }

    /// A minimal stand-in for nano-exporter's read-only archive endpoints
    /// (`GET /archive/files`, `GET /archive/files/{name}`) over `dir`,
    /// requiring `secret`. Serves until the test process exits.
    fn serve_archive(dir: &Path, secret: &'static str) -> String {
        serve_archive_with(dir, secret, false)
    }

    /// [`serve_archive`], optionally serving every manifest empty while the
    /// listing still advertises its real size (a truncated download).
    fn serve_archive_with(dir: &Path, secret: &'static str, empty_manifests: bool) -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let dir = dir.to_path_buf();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut req = Vec::new();
                let mut buf = [0u8; 1024];
                while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                    match stream.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => req.extend_from_slice(&buf[..n]),
                    }
                }
                let req = String::from_utf8_lossy(&req).to_string();
                let path = req.split_whitespace().nth(1).unwrap_or("").to_string();
                let authed = req.lines().any(|l| {
                    l.to_ascii_lowercase()
                        .starts_with(crate::remote_sink::EXPORTER_SECRET_HEADER)
                        && l.ends_with(secret)
                });
                let (status, body) = if !authed {
                    ("401 Unauthorized", b"bad secret".to_vec())
                } else if path == "/archive/files" {
                    let listing = crate::history_cold_remote::list_archive_dir(&dir).unwrap();
                    ("200 OK", serde_json::to_vec(&listing).unwrap())
                } else if let Some(name) = path.strip_prefix("/archive/files/") {
                    match std::fs::read(dir.join(name)) {
                        Ok(_) if empty_manifests && name.starts_with("manifest-") => {
                            ("200 OK", Vec::new())
                        }
                        Ok(b) => ("200 OK", b),
                        Err(_) => ("404 Not Found", Vec::new()),
                    }
                } else {
                    ("404 Not Found", Vec::new())
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(&body);
            }
        });
        format!("http://{addr}/archive")
    }

    fn exporter(endpoint: String, secret: &str) -> ColdArchive {
        ColdArchive::Exporter(ExporterSource {
            endpoint,
            secret: Some(secret.to_string()),
        })
    }

    /// #2678: an exporter-held archive answers get-by-key, scan and the
    /// generation exactly as the same archive read from a directory.
    #[test]
    fn an_exporter_archive_reads_like_the_same_directory() {
        let d = tmp();
        seeded(d.path());
        let remote = exporter(serve_archive(d.path(), "s3cret"), "s3cret");
        let b = ColdBudget::default();
        for key in [10, 21, 30, 99] {
            let local = find_instance(d.path(), &all, key, &b);
            let got = find_instance_in(&remote, &all, key, &b);
            assert_eq!(
                got.0.as_ref().map(|(r, at)| (r.instance_key, at.clone())),
                local.0.as_ref().map(|(r, at)| (r.instance_key, at.clone())),
                "key {key}"
            );
            // #3621: an exporter listing is not fenced against in-flight
            // appends, so it never reports a deletion-coverage count.
            assert!(got.1.manifest_entries.is_empty(), "key {key}");
            assert!(!local.1.manifest_entries.is_empty(), "key {key}");
            let mut local_cov = local.1.clone();
            local_cov.manifest_entries.clear();
            assert_eq!(got.1, local_cov, "key {key}");
            assert!(got.1.complete(), "{:?}", got.1);
        }
        let keys = |a: &ColdArchive| {
            let mut v = Vec::new();
            let cov = scan_in(a, &all, &b, |r, _| {
                v.push(r.instance_key);
                ControlFlow::Continue(())
            });
            let mut cov = cov;
            cov.manifest_entries.clear();
            (v, cov)
        };
        assert_eq!(
            keys(&remote),
            keys(&ColdArchive::Dir(d.path().to_path_buf()))
        );
        assert_eq!(
            archive_generation_in(&remote, Duration::from_secs(5)),
            archive_generation(d.path())
        );
    }

    /// A manifest download shorter than its listed size (here: empty) is
    /// unavailable, never an empty archive: the miss is not definitive.
    #[test]
    fn a_truncated_remote_manifest_is_unavailable_not_empty() {
        let d = tmp();
        seeded(d.path());
        let remote = exporter(serve_archive_with(d.path(), "s3cret", true), "s3cret");
        let (found, cov) = find_instance_in(&remote, &all, 10, &ColdBudget::default());
        assert!(found.is_none());
        assert!(!cov.complete(), "{cov:?}");
        assert!(!cov.unavailable.is_empty(), "{cov:?}");
    }

    /// The same budget bounds a remote read: a segment that would exceed
    /// `max_bytes` is never fetched, and the read says so.
    #[test]
    fn an_exporter_archive_read_honours_the_budget() {
        let d = tmp();
        seeded(d.path());
        let remote = exporter(serve_archive(d.path(), "s3cret"), "s3cret");
        let b = ColdBudget {
            max_bytes: 1,
            ..ColdBudget::default()
        };
        let (found, cov) = find_instance_in(&remote, &all, 10, &b);
        assert!(found.is_none());
        assert_eq!(cov.truncated, Some(Truncation::Bytes), "{cov:?}");
        let b = ColdBudget {
            max_segments: 1,
            ..ColdBudget::default()
        };
        let cov = scan_in(&remote, &all, &b, |_, _| ControlFlow::Continue(()));
        assert_eq!(cov.truncated, Some(Truncation::Segments), "{cov:?}");
    }

    /// An exporter that refuses the read (wrong secret, no readable archive)
    /// or cannot be reached is reported unavailable, never an empty archive.
    #[test]
    fn an_unreadable_exporter_archive_is_reported_not_empty() {
        let d = tmp();
        seeded(d.path());
        let wrong = exporter(serve_archive(d.path(), "s3cret"), "nope");
        let (found, cov) = find_instance_in(&wrong, &all, 10, &ColdBudget::default());
        assert!(found.is_none());
        assert!(!cov.complete());
        assert!(
            cov.unavailable.iter().any(|u| u.reason.contains("401")),
            "{cov:?}"
        );
        assert_eq!(archive_generation_in(&wrong, Duration::from_secs(5)), None);
        assert!(cov.archive_unreadable.is_some(), "{cov:?}");
        // One listing serves both the generation and the scan.
        let right = exporter(serve_archive(d.path(), "s3cret"), "s3cret");
        let (cov, generation) =
            scan_in_with_generation(&right, &all, &ColdBudget::default(), |_, _| {
                ControlFlow::Continue(())
            });
        assert!(
            cov.complete() && cov.archive_unreadable.is_none(),
            "{cov:?}"
        );
        assert_eq!(generation, archive_generation(d.path()));
        // Nothing listens on a just-closed port.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let gone = exporter(format!("http://127.0.0.1:{port}/archive"), "s3cret");
        let cov = scan_in(&gone, &all, &ColdBudget::default(), |_, _| {
            ControlFlow::Continue(())
        });
        assert!(!cov.complete(), "{cov:?}");
        assert!(!cov.unavailable.is_empty(), "{cov:?}");
        assert!(cov.archive_unreadable.is_some(), "{cov:?}");
    }
}
