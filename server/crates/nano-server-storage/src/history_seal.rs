//! Sealed, indexed history-archive segments (#2677, follow-up of #1783).
//!
//! The archive's source of truth stays the gzip NDJSON segment and its
//! manifest line (`history_archive`): sealing never rewrites or removes
//! either. A *sealed* segment additionally gets a SQLite sidecar next to it,
//! `<segment>.ndjson.gz.sqlite`, holding the same records keyed by
//! `instance_key`, so a cold point lookup is one indexed query instead of a
//! decompression of the whole segment, and tools can `ATTACH` it:
//!
//! ```sql
//! ATTACH 'history-p1-20260101-0000.ndjson.gz.sqlite' AS seg;
//! SELECT instance_key, record FROM seg.records WHERE instance_key = 42;
//! ```
//!
//! Schema (`sealFormat` [`SEAL_FORMAT`]):
//!
//! * `meta(k TEXT PRIMARY KEY, v TEXT)` — `sealFormat`, `segment` (source file
//!   name), `segmentBytes` (source length when sealed), `records`.
//! * `records(ord INTEGER PRIMARY KEY, instance_key INTEGER NOT NULL,
//!   format INTEGER NOT NULL, record TEXT NOT NULL)` with an index on
//!   `instance_key`. `ord` is the record's 0-based append position in the
//!   segment (the manifest's batch counts date it); `record` is the archived
//!   line verbatim minus its `\n` terminator (a trailing `\r` is kept), so
//!   the record-size cap measures exactly what the gzip reader measures and
//!   the record is decoded by the same versioned decoder as the gzip path.
//!   Format 2 (#2677): format 1 stored the line with trailing `\r`s trimmed,
//!   so a CRLF record at the cap boundary passed the sidecar's size check
//!   while the gzip reader refused it; format-1 sidecars are ignored and
//!   re-sealed.
//!
//! The `instance_key` column must equal the key inside `record`: point
//! lookups select by the column, so a row whose column disagrees with its
//! payload would make a lookup silently miss a record the gzip read finds.
//! [`open_sealed`] checks every row and refuses (gzip fallback) a sidecar
//! where they differ, and every streamed row is re-checked.
//!
//! Why SQLite and not Parquet: SQLite is already linked (`rusqlite`, bundled),
//! gives indexed point lookups and `ATTACH` with no new dependency, and its
//! files are queryable by the `sqlite3` CLI, DuckDB and Python as-is. Parquet
//! would need an arrow/parquet stack for a column-scan win that the per-key,
//! whole-record history reads do not use.
//!
//! A sidecar is trusted only while it matches its segment: [`open_sealed`]
//! checks the seal format and that the segment's length is unchanged, and
//! callers fall back to the gzip read otherwise. A segment is sealed only when
//! it reads back in full and clean (no torn tail, no corrupt record, record
//! count equal to what the manifest acknowledges), so the sidecar never hides a
//! defect that the gzip read would report.

use std::io::{self, BufRead};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use nanobpmn_read_model::ArchivedInstance;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};

use crate::history_archive::MAX_RECORD_BYTES;

/// The sidecar schema version. Bump when the schema changes; a sidecar of any
/// other version is ignored (the gzip segment is read instead).
pub const SEAL_FORMAT: u32 = 2;

/// Sidecar path of a segment: `<segment>.sqlite`.
pub fn sidecar_path(segment: &Path) -> PathBuf {
    let mut s = segment.as_os_str().to_owned();
    s.push(".sqlite");
    PathBuf::from(s)
}

/// What [`seal_segment`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealOutcome {
    /// A sidecar was written with this many records.
    Sealed(u64),
    /// A valid sidecar already existed.
    AlreadySealed,
}

/// SQLite stores integers as `i64`; instance keys are `u64` and carry the
/// partition in their high bits, so a key of partition 4096 or above exceeds
/// `i64::MAX` (#2677). Store the key's bits unchanged: the mapping is a
/// bijection (identity below `2^63`), and the index only needs equality.
fn key_to_sql(key: u64) -> i64 {
    i64::from_ne_bytes(key.to_ne_bytes())
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn sql(e: rusqlite::Error) -> io::Error {
    io::Error::other(e)
}

/// Seals `segment` into its SQLite sidecar. `expected_records` is what the
/// manifest acknowledges for the segment (`None` for an old manifest without
/// counts, which cannot be checked and so is refused). The segment must be
/// closed — no writer may append to it any more — because the sidecar pins
/// its length. Fails (writing nothing) when the segment does not read back
/// clean and complete; the gzip segment stays readable either way.
pub fn seal_segment(segment: &Path, expected_records: Option<u64>) -> io::Result<SealOutcome> {
    let name = segment
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .ok_or_else(|| invalid("segment path has no file name".into()))?;
    let len = std::fs::metadata(segment)?.len();
    let side = sidecar_path(segment);
    if side.exists()
        && let Some(sealed) = open_sealed(segment)
    {
        // The sidecar was verified against the manifest count when it was
        // written. A count supplied now must still agree with it; `None` (an
        // old manifest) cannot contradict an already-verified seal.
        if let Some(expected) = expected_records
            && expected != sealed.records
        {
            return Err(invalid(format!(
                "{name}: sealed with {} records, manifest acknowledges {expected}",
                sealed.records
            )));
        }
        return Ok(SealOutcome::AlreadySealed);
    }
    let Some(expected) = expected_records else {
        return Err(invalid(format!(
            "{name}: manifest has no record counts; cannot verify the segment"
        )));
    };
    let tmp = {
        let mut s = side.as_os_str().to_owned();
        s.push(".tmp");
        PathBuf::from(s)
    };
    let _ = std::fs::remove_file(&tmp);
    let res = write_sidecar(segment, &tmp, &name, len, expected);
    match res {
        Ok(n) => {
            // Windows refuses to replace a sidecar a reader holds open (and
            // every platform refuses to replace a directory): fail the seal,
            // never leak the temporary file. The gzip segment still serves.
            if let Err(e) = std::fs::rename(&tmp, &side) {
                let _ = std::fs::remove_file(&tmp);
                return Err(e);
            }
            // Sealing runs in the background: the segment may have been
            // pruned meanwhile. Never leave a sidecar without its segment.
            if !segment.exists() {
                let _ = std::fs::remove_file(&side);
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("{name}: removed while sealing"),
                ));
            }
            if let Some(dir) = side.parent() {
                sync_dir(dir)?;
            }
            Ok(SealOutcome::Sealed(n))
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            Err(e)
        }
    }
}

fn write_sidecar(
    segment: &Path,
    tmp: &Path,
    name: &str,
    len: u64,
    expected: u64,
) -> io::Result<u64> {
    let mut conn = Connection::open(tmp).map_err(sql)?;
    conn.execute_batch(
        "PRAGMA journal_mode = OFF;
         PRAGMA synchronous = OFF;
         CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
         CREATE TABLE records (
             ord INTEGER PRIMARY KEY,
             instance_key INTEGER NOT NULL,
             format INTEGER NOT NULL,
             record TEXT NOT NULL
         );",
    )
    .map_err(sql)?;
    let tx = conn.transaction().map_err(sql)?;
    let mut n = 0u64;
    {
        let mut ins = tx
            .prepare(
                "INSERT INTO records (ord, instance_key, format, record) VALUES (?1, ?2, ?3, ?4)",
            )
            .map_err(sql)?;
        let file = std::fs::File::open(segment)?;
        let mut reader =
            io::BufReader::new(flate2::read::MultiGzDecoder::new(io::BufReader::new(file)));
        let mut buf = Vec::new();
        let mut line_no = 0u64;
        loop {
            buf.clear();
            let read = io::Read::take(
                &mut reader,
                u64::try_from(MAX_RECORD_BYTES)
                    .unwrap_or(u64::MAX)
                    .saturating_add(2),
            )
            .read_until(b'\n', &mut buf)
            .map_err(|e| invalid(format!("{name}: torn tail: {e}")))?;
            if read == 0 {
                break;
            }
            line_no += 1;
            let body = buf.strip_suffix(b"\n").unwrap_or(&buf);
            if body.len() > MAX_RECORD_BYTES {
                return Err(invalid(format!(
                    "{name}: line {line_no} exceeds the record limit"
                )));
            }
            let body = std::str::from_utf8(body)
                .map_err(|e| invalid(format!("{name}: line {line_no}: {e}")))?;
            let text = crate::history_archive::record_text(body);
            if text.is_empty() {
                // The writer never emits blank lines, and a scan counts them
                // against its record budget, so a sidecar that skipped them
                // would answer bounded scans differently: refuse to seal.
                return Err(invalid(format!(
                    "{name}: line {line_no} is blank; refusing to seal"
                )));
            }
            let rec = nanobpmn_read_model::decode_archive_record(text)
                .map_err(|e| invalid(format!("{name}: line {line_no}: {e}")))?;
            let key = key_to_sql(rec.instance_key);
            ins.execute(params![
                i64::try_from(n).unwrap_or(i64::MAX),
                key,
                i64::from(rec.format),
                body
            ])
            .map_err(sql)?;
            n += 1;
        }
    }
    if n != expected {
        return Err(invalid(format!(
            "{name}: {n} records present, {expected} acknowledged"
        )));
    }
    tx.execute_batch("CREATE INDEX records_by_key ON records (instance_key, ord);")
        .map_err(sql)?;
    for (k, v) in [
        ("sealFormat", SEAL_FORMAT.to_string()),
        ("segment", name.to_string()),
        ("segmentBytes", len.to_string()),
        ("records", n.to_string()),
    ] {
        tx.execute("INSERT INTO meta (k, v) VALUES (?1, ?2)", params![k, v])
            .map_err(sql)?;
    }
    tx.commit().map_err(sql)?;
    drop(conn);
    // Write access: on Windows `sync_all` is `FlushFileBuffers`, which
    // requires a handle opened for writing.
    std::fs::OpenOptions::new()
        .write(true)
        .open(tmp)?
        .sync_all()?;
    Ok(n)
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

/// Upper bound on a sidecar read's wait for a lock (SQLite's default).
const SEAL_BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// An open, validated sidecar.
pub struct Sealed {
    conn: Connection,
    records: u64,
    deadline: Option<std::time::Instant>,
}

/// Opens `segment`'s sidecar read-only if it is usable: present, of seal
/// format [`SEAL_FORMAT`], for this segment name, and pinned to the segment's
/// current length. `None` means "read the gzip segment instead".
pub fn open_sealed(segment: &Path) -> Option<Sealed> {
    open_sealed_until(segment, None)
}

/// [`open_sealed`] bounded by `deadline`: the row validation below scans the
/// whole records index, so a cold read must be able to abandon it when its
/// [`crate::history_cold::ColdBudget`] runs out. SQLite's progress handler
/// interrupts the aggregate once `deadline` passes, and an interrupted
/// validation is treated as "unusable" (`None`): the caller falls back to the
/// gzip path, whose own deadline check then reports the timeout.
pub fn open_sealed_until(segment: &Path, deadline: Option<std::time::Instant>) -> Option<Sealed> {
    let side = sidecar_path(segment);
    if !side.is_file() {
        return None;
    }
    let len = std::fs::metadata(segment).ok()?.len();
    let name = segment.file_name()?.to_string_lossy().into_owned();
    let mut conn = Connection::open_with_flags(
        &side,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    // One read snapshot from validation through every later lookup (#2677):
    // a row another connection deletes or moves after validation must not
    // turn a lookup into a trusted complete miss. A deferred transaction
    // takes its snapshot at the first read below and holds it until the
    // connection drops (which rolls it back).
    // SQLite waits out a lock in its busy handler, which the progress
    // handler below never interrupts, and whose sleeps are not bounded by
    // the requested timeout (on macOS a 200 ms timeout was observed to
    // block for ~2 s). A deadline-bounded read therefore never waits on a
    // lock: contention makes the sidecar unusable at once and the caller
    // falls back to the authoritative gzip segment within its budget
    // (#2677). An unbounded read keeps the five-second default.
    let busy = if deadline.is_some() {
        std::time::Duration::ZERO
    } else {
        SEAL_BUSY_TIMEOUT
    };
    conn.busy_timeout(busy).ok()?;
    conn.execute_batch("BEGIN DEFERRED").ok()?;
    if let Some(deadline) = deadline {
        if std::time::Instant::now() >= deadline {
            return None;
        }
        conn.progress_handler(1_000, Some(move || std::time::Instant::now() >= deadline))
            .ok()?;
    }
    let meta = |k: &str| -> Option<String> {
        conn.query_row("SELECT v FROM meta WHERE k = ?1", [k], |r| r.get(0))
            .optional()
            .ok()?
    };
    if meta("sealFormat")? != SEAL_FORMAT.to_string()
        || meta("segment")? != name
        || meta("segmentBytes")?.parse::<u64>().ok()? != len
    {
        return None;
    }
    let records = meta("records")?.parse::<u64>().ok()?;
    // Trust the rows, not the metadata (#2677): a sidecar that lost (or
    // gained) rows while `meta` survived would make scans silently omit
    // history and indexed lookups report complete misses. `ord` is the
    // integer primary key, so a count of `records` spanning exactly
    // `0..records` proves every acknowledged record is present. An
    // unreadable table is likewise unusable: read the gzip segment.
    let (count, lo, hi): (i64, Option<i64>, Option<i64>) = conn
        .query_row(
            "SELECT COUNT(*), MIN(ord), MAX(ord) FROM records",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .ok()?;
    let dense = match (lo, hi) {
        (None, None) => records == 0,
        (Some(lo), Some(hi)) => {
            lo == 0 && u64::try_from(hi).ok().map(|h| h.saturating_add(1)) == Some(records)
        }
        _ => false,
    };
    if u64::try_from(count).ok()? != records || !dense {
        return None;
    }
    // The count above reads the table, not the `records_by_key` index that
    // lookups use: index-only damage (an entry pointing at the wrong key)
    // would make `by_key` report a complete miss for a record the table and
    // the gzip segment still hold. `integrity_check` cross-checks every index
    // against its table; it runs under the same deadline, and anything but
    // `ok` (or an interrupt) makes the sidecar unusable.
    let check: String = conn
        .query_row("PRAGMA integrity_check(1)", [], |r| r.get(0))
        .ok()?;
    if check != "ok" {
        return None;
    }
    if !keys_match_payloads(&conn, deadline)? {
        return None;
    }
    // The progress handler stays installed: a lookup's query is bounded by
    // the same deadline, interrupting a slow step as an `Err` (unusable
    // sidecar, so the caller's gzip path reports the timeout).
    Some(Sealed {
        conn,
        records,
        deadline,
    })
}

/// The `instanceKey` of a stored record, read without decoding its tables.
/// `None` for a record that does not parse (the reader counts it corrupt).
fn payload_key(body: &str) -> Option<u64> {
    #[derive(serde::Deserialize)]
    struct Key {
        #[serde(rename = "instanceKey")]
        instance_key: u64,
    }
    serde_json::from_str::<Key>(crate::history_archive::record_text(body))
        .ok()
        .map(|k| k.instance_key)
}

/// Whether every row's `instance_key` column equals the key in its payload
/// (#2677). Lookups select by the column, so a row filed under the wrong key
/// would be silently missed by a point lookup that the gzip read serves.
/// `Some(false)` on any mismatch; `None` when the scan could not finish
/// (deadline, read error): both make the sidecar unusable. A payload
/// with no readable key counts as a mismatch.
fn keys_match_payloads(conn: &Connection, deadline: Option<std::time::Instant>) -> Option<bool> {
    let mut stmt = conn
        .prepare("SELECT instance_key, record FROM records")
        .ok()?;
    let mut rows = stmt.query([]).ok()?;
    while let Some(row) = rows.next().ok()? {
        if deadline.is_some_and(|d| std::time::Instant::now() >= d) {
            return None;
        }
        let col: i64 = row.get(0).ok()?;
        let body = row.get_ref(1).ok()?.as_str().ok()?;
        // Fail closed (#2677): the seal admits only decodable records, so a
        // payload whose key is missing or unreadable is damage, and its row
        // could be filed under any key. Refuse the sidecar; gzip serves it.
        match payload_key(body) {
            Some(k) if key_to_sql(k) == col => {}
            _ => return Some(false),
        }
    }
    Some(true)
}

impl Sealed {
    /// Records the sidecar holds (verified against the manifest when sealed).
    pub fn records(&self) -> u64 {
        self.records
    }

    /// Streams the records with instance key `key`, ascending `ord`, to
    /// `on_row`; stops when it returns `Break`. See [`Sealed::each`].
    pub fn by_key(
        &self,
        key: u64,
        max_record_bytes: usize,
        on_row: impl FnMut(u64, Row) -> ControlFlow<()>,
    ) -> io::Result<()> {
        let k = key_to_sql(key);
        self.stream(
            "SELECT ord, record, instance_key FROM records WHERE instance_key = ?1 ORDER BY ord",
            &[&k],
            max_record_bytes,
            on_row,
        )
    }

    /// Streams every record in append order to `on_row(ord, row)`; stops
    /// when it returns `Break`. Every row is handed over, including an
    /// one over `max_record_bytes` (as [`Row::Corrupt`],
    /// never decoded or copied), so the caller's per-record budget and
    /// deadline see it. An `Err` means the sidecar could not be read: treat
    /// it as unusable and read the gzip segment instead.
    pub fn each(
        &self,
        max_record_bytes: usize,
        on_row: impl FnMut(u64, Row) -> ControlFlow<()>,
    ) -> io::Result<()> {
        self.stream(
            "SELECT ord, record, instance_key FROM records ORDER BY ord",
            &[],
            max_record_bytes,
            on_row,
        )
    }

    /// Test hook: replaces the read deadline, so a test can open a sidecar
    /// without a timing-sensitive budget and then expire it deterministically.
    #[cfg(test)]
    pub(crate) fn set_deadline_for_test(&mut self, deadline: Option<std::time::Instant>) {
        self.deadline = deadline;
    }

    fn stream(
        &self,
        query: &str,
        args: &[&dyn rusqlite::ToSql],
        max_record_bytes: usize,
        mut on_row: impl FnMut(u64, Row) -> ControlFlow<()>,
    ) -> io::Result<()> {
        let expired = || {
            self.deadline
                .is_some_and(|d| std::time::Instant::now() >= d)
        };
        let timed_out = || io::Error::new(io::ErrorKind::TimedOut, "sidecar read deadline passed");
        if expired() {
            return Err(timed_out());
        }
        let mut stmt = self.conn.prepare(query).map_err(sql)?;
        let mut rows = stmt.query(args).map_err(sql)?;
        loop {
            let row = match rows.next() {
                Ok(Some(row)) => row,
                // A short indexed query can reach EOF without a progress
                // callback after the deadline: never report a complete
                // miss past it.
                Ok(None) if expired() => return Err(timed_out()),
                Ok(None) => break,
                Err(_) if expired() => return Err(timed_out()),
                Err(e) => return Err(sql(e)),
            };
            let ord: i64 = row.get(0).map_err(sql)?;
            let ord = u64::try_from(ord).map_err(|_| invalid(format!("negative ord {ord}")))?;
            // Borrowed from SQLite's row buffer: an oversized record is
            // rejected before it is copied or decoded.
            // `body` is the line minus `\n`, the length the gzip reader caps.
            let body = row.get_ref(1).map_err(sql)?.as_str().map_err(sql_from)?;
            let col: i64 = row.get(2).map_err(sql)?;
            let item = if body.len() > max_record_bytes {
                Row::Corrupt
            } else {
                match nanobpmn_read_model::decode_archive_record(
                    crate::history_archive::record_text(body),
                ) {
                    // A row filed under another key than its payload's is a
                    // damaged index, never a record to skip or serve: the
                    // caller reads the gzip segment instead.
                    Ok(rec) if key_to_sql(rec.instance_key) != col => {
                        return Err(invalid(format!(
                            "sidecar row {ord}: column key {col} differs from payload key {}",
                            rec.instance_key
                        )));
                    }
                    Ok(rec) => Row::Record(rec),
                    // The seal admits only decodable records, so a row
                    // within the size cap that no longer decodes is damage
                    // (#2677): refuse the sidecar and let the caller read
                    // the gzip segment, rather than skip the record.
                    Err(e) => {
                        return Err(invalid(format!(
                            "sidecar row {ord}: undecodable record: {e}"
                        )));
                    }
                }
            };
            if on_row(ord, item).is_break() {
                break;
            }
        }
        Ok(())
    }
}

/// One sidecar row as handed to a reader.
#[derive(Debug)]
pub enum Row {
    /// A decoded record.
    Record(ArchivedInstance),
    /// An undecodable or oversized record (counted as corrupt, as the gzip
    /// reader counts it).
    Corrupt,
}

fn sql_from(e: rusqlite::types::FromSqlError) -> io::Error {
    io::Error::other(e)
}
