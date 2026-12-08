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

use crate::history_archive::{MAX_RECORD_BYTES, read_segment_until};

/// Whether this node can read the history archive itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ColdSource {
    /// No archive is configured (retention off, or drop without archive).
    #[default]
    Off,
    /// A local or mounted archive directory (`NANOBPMN_HISTORY_ARCHIVE_DIR`).
    Dir(std::path::PathBuf),
    /// An archive exists but this node cannot read it (e.g. it is held by
    /// nano-exporter); the string says where it is, for the notice.
    Unreadable(String),
}

/// Per-request limits on a cold read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColdBudget {
    /// Segments opened at most.
    pub max_segments: usize,
    /// Compressed segment bytes read at most (a segment that would exceed it
    /// is not opened).
    pub max_bytes: u64,
    /// Instances delivered at most (a scan stops once reached).
    pub max_records: usize,
    /// Wall-time limit; checked before each segment and after each record.
    pub timeout: Duration,
}

impl Default for ColdBudget {
    fn default() -> Self {
        Self {
            max_segments: 64,
            max_bytes: 256 * 1024 * 1024,
            max_records: 10_000,
            timeout: Duration::from_secs(5),
        }
    }
}

/// Where an archived instance was found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivedAt {
    /// Segment file name within the archive directory.
    pub segment: String,
    /// When the batch holding the instance was archived (ms since epoch).
    pub archived_at_ms: u64,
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
    /// `max_bytes` reached.
    Bytes,
    /// `max_records` reached.
    Records,
    /// `timeout` reached.
    Timeout,
}

impl Truncation {
    /// Stable wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Truncation::Segments => "segments",
            Truncation::Bytes => "bytes",
            Truncation::Records => "records",
            Truncation::Timeout => "timeout",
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
}

impl Coverage {
    /// True only when every needed segment was read in full, nothing was
    /// unavailable and nothing was skipped.
    pub fn complete(&self) -> bool {
        self.truncated.is_none() && self.unavailable.is_empty() && self.corrupt_records == 0
    }
}

/// One segment as described by its manifest batches.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Segment {
    file: String,
    partition: u64,
    /// `(minKey, maxKey, archivedAtMs)` per batch, in manifest order.
    batches: Vec<(u64, u64, u64)>,
}

impl Segment {
    fn covers(&self, key: u64) -> bool {
        self.batches
            .iter()
            .any(|&(lo, hi, _)| lo <= key && key <= hi)
    }
    fn first_ms(&self) -> u64 {
        self.batches.iter().map(|b| b.2).min().unwrap_or(0)
    }
    fn last_ms(&self) -> u64 {
        self.batches.iter().map(|b| b.2).max().unwrap_or(0)
    }
    /// Archive time of the (first) batch whose key range holds `key`.
    fn archived_at(&self, key: u64) -> u64 {
        self.batches
            .iter()
            .find(|&&(lo, hi, _)| lo <= key && key <= hi)
            .map_or_else(|| self.first_ms(), |b| b.2)
    }
}

/// Parses `manifest-p<n>.ndjson` → `n`.
fn manifest_partition(name: &str) -> Option<u64> {
    name.strip_prefix("manifest-p")?
        .strip_suffix(".ndjson")?
        .parse()
        .ok()
}

/// Reads every manifest in `dir` into segments, newest first. Unreadable
/// manifests, manifest lines and the directory itself are reported in
/// `coverage.unavailable`, never treated as "empty".
fn load_segments(dir: &Path, coverage: &mut Coverage) -> Vec<Segment> {
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) => {
            coverage.unavailable.push(Unavailable {
                file: dir.display().to_string(),
                reason: format!("archive directory unreadable: {e}"),
            });
            return Vec::new();
        }
    };
    let mut manifests: Vec<(u64, String)> = Vec::new();
    for entry in entries {
        match entry {
            Ok(entry) => {
                let name = entry.file_name().to_string_lossy().into_owned();
                if let Some(p) = manifest_partition(&name) {
                    manifests.push((p, name));
                }
            }
            Err(e) => coverage.unavailable.push(Unavailable {
                file: dir.display().to_string(),
                reason: format!("archive directory listing failed: {e}"),
            }),
        }
    }
    manifests.sort();
    // Keyed by file name: batches of one segment are merged.
    let mut segments: BTreeMap<String, Segment> = BTreeMap::new();
    for (partition, name) in manifests {
        let file = match std::fs::File::open(dir.join(&name)) {
            Ok(f) => f,
            Err(e) => {
                coverage.unavailable.push(Unavailable {
                    file: name,
                    reason: e.to_string(),
                });
                continue;
            }
        };
        for (i, line) in io::BufReader::new(file).lines().enumerate() {
            let line = match line {
                Ok(l) => l,
                Err(e) => {
                    coverage.unavailable.push(Unavailable {
                        file: name.clone(),
                        reason: format!("read failed at line {}: {e}", i + 1),
                    });
                    break;
                }
            };
            if line.trim().is_empty() {
                continue;
            }
            match parse_manifest_line(&line) {
                Some((seg, lo, hi, at)) => {
                    segments
                        .entry(seg.clone())
                        .or_insert_with(|| Segment {
                            file: seg,
                            partition,
                            batches: Vec::new(),
                        })
                        .batches
                        .push((lo, hi, at));
                }
                None => coverage.unavailable.push(Unavailable {
                    file: name.clone(),
                    reason: format!("manifest line {} unreadable", i + 1),
                }),
            }
        }
    }
    let mut out: Vec<Segment> = segments.into_values().collect();
    // Newest first: lists are newest-first, and a re-archived duplicate's
    // newest copy is the one to show.
    out.sort_by(|a, b| b.last_ms().cmp(&a.last_ms()).then(b.file.cmp(&a.file)));
    out
}

fn parse_manifest_line(line: &str) -> Option<(String, u64, u64, u64)> {
    let v: serde_json::Value = serde_json::from_str(line).ok()?;
    let file = v.get("file")?.as_str()?;
    // Only bare file names: a manifest must never point outside the archive.
    if file.is_empty() || file.contains(['/', '\\']) || file.starts_with('.') {
        return None;
    }
    Some((
        file.to_string(),
        v.get("minKey")?.as_u64()?,
        v.get("maxKey")?.as_u64()?,
        v.get("archivedAtMs")?.as_u64()?,
    ))
}

/// Reads `segments` (already filtered and ordered) under `budget`, handing
/// each decoded instance to `on_record`. `on_record` returns `Break` to stop
/// (found, or caller satisfied) — that is not a truncation.
fn read_segments(
    dir: &Path,
    segments: &[Segment],
    budget: &ColdBudget,
    coverage: &mut Coverage,
    mut on_record: impl FnMut(ArchivedInstance, &Segment) -> ControlFlow<()>,
) {
    let started = Instant::now();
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
    let mut delivered = 0usize;
    'segments: for seg in segments {
        if started.elapsed() >= budget.timeout {
            coverage.truncated = Some(Truncation::Timeout);
            break;
        }
        if opened >= budget.max_segments {
            coverage.truncated = Some(Truncation::Segments);
            break;
        }
        let path = dir.join(&seg.file);
        let len = match std::fs::metadata(&path) {
            Ok(m) => m.len(),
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
        let mut stop: Option<Option<Truncation>> = None;
        let report = read_segment_until(&path, MAX_RECORD_BYTES, |rec| {
            if delivered >= budget.max_records {
                stop = Some(Some(Truncation::Records));
                return ControlFlow::Break(());
            }
            delivered += 1;
            if on_record(rec, seg).is_break() {
                stop = Some(None);
                return ControlFlow::Break(());
            }
            if started.elapsed() >= budget.timeout {
                stop = Some(Some(Truncation::Timeout));
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });
        match report {
            Ok(report) => {
                coverage.corrupt_records = coverage.corrupt_records.saturating_add(report.corrupt);
                if let Some(torn) = report.torn_tail {
                    coverage.unavailable.push(Unavailable {
                        file: seg.file.clone(),
                        reason: format!("torn tail: {torn}"),
                    });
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
        match stop {
            // Stopped part-way by a budget: this segment is not covered.
            Some(Some(t)) => {
                coverage.truncated = Some(t);
                break 'segments;
            }
            Some(None) => {
                mark_scanned(&mut per_partition, seg);
                break 'segments;
            }
            None => mark_scanned(&mut per_partition, seg),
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

/// Get by key: finds `key` in the archive under `dir` through the manifests'
/// key ranges. `Some` carries the instance and where it was archived; the
/// [`Coverage`] says whether a `None` is a definitive miss (`complete()`).
pub fn find_instance(
    dir: &Path,
    key: u64,
    budget: &ColdBudget,
) -> (Option<(ArchivedInstance, ArchivedAt)>, Coverage) {
    let mut coverage = Coverage::default();
    let candidates: Vec<Segment> = load_segments(dir, &mut coverage)
        .into_iter()
        .filter(|s| s.covers(key))
        .collect();
    let mut found = None;
    read_segments(dir, &candidates, budget, &mut coverage, |rec, seg| {
        if rec.instance_key == key {
            found = Some((
                rec,
                ArchivedAt {
                    segment: seg.file.clone(),
                    archived_at_ms: seg.archived_at(key),
                },
            ));
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    (found, coverage)
}

/// List/search: reads the archive under `dir` newest segment first, handing
/// each distinct instance (duplicates from a re-archived batch are dropped,
/// newest copy wins) to `on_record` until it returns `Break` or the budget
/// runs out.
pub fn scan(
    dir: &Path,
    budget: &ColdBudget,
    mut on_record: impl FnMut(ArchivedInstance, ArchivedAt) -> ControlFlow<()>,
) -> Coverage {
    let mut coverage = Coverage::default();
    let segments = load_segments(dir, &mut coverage);
    let mut seen: BTreeSet<u64> = BTreeSet::new();
    read_segments(dir, &segments, budget, &mut coverage, |rec, seg| {
        if !seen.insert(rec.instance_key) {
            return ControlFlow::Continue(());
        }
        let at = ArchivedAt {
            segment: seg.file.clone(),
            archived_at_ms: seg.archived_at(rec.instance_key),
        };
        on_record(rec, at)
    });
    coverage
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history_archive::DirArchive;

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
    }

    #[test]
    fn find_instance_reads_only_the_segment_whose_key_range_holds_the_key() {
        let d = tmp();
        seeded(d.path());
        let (found, cov) = find_instance(d.path(), 21, &ColdBudget::default());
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
        let (found, cov) = find_instance(d.path(), 99, &ColdBudget::default());
        assert!(found.is_none());
        assert!(cov.complete());
        assert!(cov.partitions.is_empty());
    }

    #[test]
    fn a_missing_archive_directory_is_reported_not_treated_as_empty() {
        let d = tmp();
        let (found, cov) = find_instance(&d.path().join("gone"), 1, &ColdBudget::default());
        assert!(found.is_none());
        assert!(!cov.complete());
        assert_eq!(cov.unavailable.len(), 1);
    }

    #[test]
    fn a_deleted_segment_is_reported_unavailable() {
        let d = tmp();
        seeded(d.path());
        let (_, at) = find_instance(d.path(), 30, &ColdBudget::default())
            .0
            .unwrap();
        std::fs::remove_file(d.path().join(&at.segment)).unwrap();
        let (found, cov) = find_instance(d.path(), 30, &ColdBudget::default());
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
        let cov = scan(d.path(), &ColdBudget::default(), |rec, _| {
            keys.push(rec.instance_key);
            ControlFlow::Continue(())
        });
        assert!(cov.complete(), "{cov:?}");
        assert_eq!(keys, vec![30, 20, 21, 10, 11]);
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
            let cov = scan(d.path(), &budget, |_, _| {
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
                r#"{"file":"../etc/passwd","minKey":1,"maxKey":2,"archivedAtMs":3}"#
            )
            .is_none()
        );
        assert!(parse_manifest_line(
            r#"{"file":"history-p1-20260101-0000.ndjson.gz","minKey":1,"maxKey":2,"archivedAtMs":3}"#
        )
        .is_some());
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
        let cov = scan(d.path(), &ColdBudget::default(), |_, _| {
            ControlFlow::Continue(())
        });
        assert!(!cov.complete());
        assert!(cov.unavailable[0].reason.contains("manifest line"));
    }
}
