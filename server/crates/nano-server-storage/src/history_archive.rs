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

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use flate2::Compression;
use flate2::write::GzEncoder;

/// Default segment rotation size (compressed bytes).
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// A per-shard archive writer over a local or mounted directory.
pub struct DirArchive {
    dir: PathBuf,
    partition: u64,
    max_segment_bytes: u64,
    /// `(day, seq)` of the segment currently being appended to.
    current: Option<(String, u32)>,
}

impl DirArchive {
    /// Opens (creating it if needed) the archive directory for `partition`'s
    /// shard. Fails if the directory cannot be created, so a misconfigured
    /// target is caught at startup, not at the first eviction.
    pub fn open(dir: &Path, partition: u64, max_segment_bytes: u64) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        repair_manifest_tail(&dir.join(format!("manifest-p{partition}.ndjson")))?;
        Ok(Self {
            dir: dir.to_path_buf(),
            partition,
            max_segment_bytes: max_segment_bytes.max(1),
            current: None,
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
    fn segment_for(&mut self, now_ms: u64) -> PathBuf {
        let day = utc_day(now_ms);
        let (mut cur_day, mut seq) = match self.current.take() {
            Some(c) => c,
            None => (
                day.clone(),
                self.last_seq(&day).map_or(0, |s| s.saturating_add(1)),
            ),
        };
        if cur_day != day {
            cur_day = day;
            seq = 0;
        }
        loop {
            let path = self.segment_path(&cur_day, seq);
            let full = std::fs::metadata(&path)
                .map(|m| m.len() >= self.max_segment_bytes)
                .unwrap_or(false);
            if !full {
                self.current = Some((cur_day, seq));
                return path;
            }
            seq = seq.saturating_add(1);
        }
    }

    fn last_seq(&self, day: &str) -> Option<u32> {
        let prefix = format!("history-p{}-{day}-", self.partition);
        std::fs::read_dir(&self.dir)
            .ok()?
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let name = e.file_name().into_string().ok()?;
                let rest = name.strip_prefix(&prefix)?;
                rest.strip_suffix(".ndjson.gz")?.parse::<u32>().ok()
            })
            .max()
    }

    /// Durably appends one eviction batch. `lines` are the archived records
    /// (one JSON object each, carrying `instanceKey`). Returns only after the
    /// segment and the manifest line are both `fsync`ed.
    pub fn append(&mut self, lines: &[String], now_ms: u64) -> io::Result<()> {
        if lines.is_empty() {
            return Ok(());
        }
        let path = self.segment_for(now_ms);
        let created = !path.exists();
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
        append_or_rollback(&mut file, &member, write_and_sync)?;
        if created {
            sync_dir(&self.dir)?;
        }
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
        let manifest_created = !manifest.exists();
        let mut mf = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&manifest)?;
        append_or_rollback(&mut mf, format!("{entry}\n").as_bytes(), write_and_sync)?;
        if manifest_created {
            sync_dir(&self.dir)?;
        }
        Ok(())
    }
}

/// Truncates a torn final line (a crash mid-append leaves no trailing `\n`)
/// so the next manifest entry starts on its own line and every line parses.
fn repair_manifest_tail(path: &Path) -> io::Result<()> {
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    if bytes.is_empty() || bytes.ends_with(b"\n") {
        return Ok(());
    }
    let keep = bytes.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(keep as u64)?;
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
/// stays decodable end to end.
fn append_or_rollback(
    file: &mut File,
    bytes: &[u8],
    write: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    let prev_len = file.metadata()?.len();
    match write(file, bytes) {
        Ok(()) => Ok(()),
        Err(e) => {
            if file.set_len(prev_len).is_ok() {
                let _ = file.sync_all();
            }
            Err(e)
        }
    }
}

fn instance_key_of(line: &str) -> Option<u64> {
    let v: serde_json::Value = serde_json::from_str(line).ok()?;
    v.get("instanceKey")?.as_u64()
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    // Directory handles cannot be fsynced portably on Windows; the file data
    // itself is already synced.
    Ok(())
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
            // Next UTC day starts again at sequence 0.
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
            let err = append_or_rollback(&mut f, b"0123456789", |f, b| {
                f.write_all(&b[..5])?;
                Err(io::Error::other("ENOSPC"))
            });
            assert!(err.is_err());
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
}
