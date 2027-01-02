//! The standby event tail (ADR 0074 section 3, issue #4331).
//!
//! After the base copy at position `B`, a standby asks its source for the
//! journal records after its own position. The source answers with whole
//! export batches: the records, and for each batch the position it ends at
//! and the time the source's exporter projected it with
//! ([`TailBatch`]). The standby
//!
//! 1. decodes every record with its own decoder ([`decode_tail`]): a variant
//!    it does not know is the typed [`TailError::UnknownVariant`] and stops
//!    the tail, never a skip;
//! 2. appends the records to its **own** journal and fsyncs them
//!    ([`append_records`]) before it applies anything, so a restart resumes
//!    from its own position, with no gap and no repeat;
//! 3. applies them with `Engine::apply_replayed_events` and projects each
//!    batch into its read model with the source's time
//!    ([`split_batches`] gives the slices).
//!
//! **Segment hold.** The source keeps the sealed segments after the
//! standby's acknowledged position (the `after` of its last request) out of
//! compaction, up to a byte budget ([`decide_hold`], default
//! [`DEFAULT_HOLD_BUDGET_BYTES`]). Past it the hold is released and the
//! standby is told to take a new base copy ([`RECOPY_REQUIRED`]). The source
//! never blocks a write for a standby.
//!
//! **Documents (#4454).** Changes of a `local` document store are not
//! journaled. The source records each one with the journal position it was
//! made at ([`DocumentChange`]) and holds its content until the standby
//! acknowledged it, under the same byte budget. A response carries the
//! changes up to the position its records end at ([`select_documents`]), and
//! the standby applies them before those records.
//!
//! The deciding parts ([`decide_hold`], [`split_batches`],
//! [`select_documents`]) are pure kernels
//! over plain slices; the collectors ([`hold_inputs`]) gather them.

use std::fs;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nanobpmn_engine_core::{EventDecodeError, Record, decode_record_json, encode_record_json};
use serde::{Deserialize, Serialize};

use crate::handover::hooked;
use crate::seglog::{self, ActiveSegment, SegShared};

/// The default byte budget of the segment hold: four default segments.
pub const DEFAULT_HOLD_BUDGET_BYTES: u64 = 512 * 1024 * 1024;
/// Overrides [`DEFAULT_HOLD_BUDGET_BYTES`] on the source.
pub const HOLD_BUDGET_ENV: &str = "NANOBPMN_STANDBY_HOLD_BYTES";
/// The marker the source answers with (HTTP 410) when the standby must take
/// a new base copy: its position is behind the budget, below the retained
/// log, or before the source recorded projection times.
pub const RECOPY_REQUIRED: &str = "standby must take a new base copy";

/// The standby source's durable journal identity and segment hold, in its
/// data directory (#4543). Never part of a base copy: a copy is a new
/// journal with its own identity.
pub const SOURCE_STATE_NAME: &str = "standby-source.json";
/// Where [`SOURCE_STATE_NAME`] is staged before its atomic rename.
pub const SOURCE_STATE_STAGING_NAME: &str = "standby-source.json.tmp";

/// The hold budget configured on the source.
pub fn hold_budget_from_env() -> u64 {
    std::env::var(HOLD_BUDGET_ENV)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(DEFAULT_HOLD_BUDGET_BYTES)
}

/// One tail response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TailBatch {
    /// The source's journal head (events durably written).
    pub head: u64,
    /// Bytes of the source's journal and documents after the standby's
    /// position: the lag in bytes, and what the hold keeps.
    pub lag_bytes: u64,
    /// The export batches the records form, in order: `(end_position,
    /// now_ms)`. The first starts right after the requested position.
    pub batches: Vec<(u64, u64)>,
    /// The journal records, one JSON line each (the source's journal
    /// encoding), so the standby decodes them with its own build.
    pub records: Vec<String>,
    /// The document changes to apply before the records; `None` when the
    /// source keeps no `local` document store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub documents: Option<DocumentBatch>,
}

/// The most document changes one tail response carries.
pub const DOCUMENTS_MAX: usize = 256;

/// The document changes of one tail response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentBatch {
    /// The source's newest document change.
    pub head: u64,
    /// The changes right after the requested one, in order.
    pub changes: Vec<DocumentChange>,
}

/// One change of the source's document store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentChange {
    /// Its number: consecutive within one source process.
    pub seq: u64,
    /// The source's journal head when the change was made.
    pub at: u64,
    pub id: String,
    /// The document stored under `id`, or `None` when it was removed.
    pub put: Option<DocumentPut>,
}

/// A stored document; its content is fetched by the change's number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentPut {
    /// The metadata file, byte for byte.
    pub meta: String,
    /// The size of the content.
    pub bytes: u64,
}

/// Why the standby stops the tail.
#[derive(Debug)]
pub enum TailError {
    /// A record names an event variant this build does not know. The tail
    /// stops and the standby may not go live; nothing is skipped.
    UnknownVariant {
        /// The record's position.
        position: u64,
        /// The decoder's typed error.
        error: EventDecodeError,
    },
    /// A record that does not decode at all.
    Malformed {
        /// The record's position.
        position: u64,
        /// The decoder's error.
        error: EventDecodeError,
    },
    /// The batches do not tile the records.
    Inconsistent(String),
}

impl std::fmt::Display for TailError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownVariant { position, error } => write!(
                f,
                "standby tail stopped at position {position}: this release cannot decode the \
                 source's event ({error}); it never skips an event, so it cannot follow or go \
                 live until it runs a release that knows it"
            ),
            Self::Malformed { position, error } => {
                write!(f, "standby tail stopped at position {position}: {error}")
            }
            Self::Inconsistent(msg) => write!(f, "standby tail: {msg}"),
        }
    }
}

impl std::error::Error for TailError {}

/// Decodes the records of a tail that starts after `after`, with this
/// build's decoder. The first record that does not decode stops it.
pub fn decode_tail(after: u64, records: &[String]) -> Result<Vec<Record>, TailError> {
    let mut out = Vec::with_capacity(records.len());
    for (i, line) in records.iter().enumerate() {
        let position = after.saturating_add(i as u64).saturating_add(1);
        match decode_record_json(line) {
            Ok(r) => out.push(r),
            Err(error @ EventDecodeError::UnknownVariant { .. }) => {
                return Err(TailError::UnknownVariant { position, error });
            }
            Err(error) => return Err(TailError::Malformed { position, error }),
        }
    }
    Ok(out)
}

/// Encodes records as the source's journal lines.
pub fn encode_tail(records: &[Record]) -> io::Result<Vec<String>> {
    records
        .iter()
        .map(|r| encode_record_json(&r.event, r.operation_reference).map_err(io::Error::other))
        .collect()
}

/// Splits `n` records that start after `after` into the export batches that
/// end at `ends`: `(start, end)` index ranges into the records. `None` when
/// the batches do not tile the records exactly (an end out of order, past
/// the records, or the last one short of them). Pure and total.
pub fn split_batches(after: u64, ends: &[u64], n: usize) -> Option<Vec<(usize, usize)>> {
    let mut out = Vec::with_capacity(ends.len());
    let mut prev: usize = 0;
    let mut i = 0;
    while i < ends.len() {
        let rel = ends.get(i)?.checked_sub(after)?;
        let rel = usize::try_from(rel).ok()?;
        if rel <= prev || rel > n {
            return None;
        }
        out.push((prev, rel));
        prev = rel;
        i += 1;
    }
    if prev != n {
        return None;
    }
    Some(out)
}

/// Selects what one tail response carries: how many of the export batches
/// that end at `ends`, and how many of the document changes made at
/// `positions` (ascending, all after the standby's own change). The changes
/// are those at or below the end of the selected batches, so the standby's
/// documents and events are at one position. When more than `max` are due,
/// batches are held back until the rest was delivered: an event is never
/// sent before a document it may refer to. Pure and total.
pub fn select_documents(after: u64, ends: &[u64], positions: &[u64], max: usize) -> (usize, usize) {
    let mut due = 0;
    while positions.get(due).is_some_and(|p| *p <= after) {
        due += 1;
    }
    if due > max {
        return (0, max);
    }
    let mut selected = (0, due);
    let mut i = 0;
    while i < ends.len() {
        let end = ends.get(i).copied().unwrap_or(0);
        while positions.get(due).is_some_and(|p| *p <= end) {
            due += 1;
        }
        i += 1;
        if due > max {
            // The first batch alone needs more than one response: send what
            // fits of its documents, and no event yet.
            return if selected.0 == 0 { (0, max) } else { selected };
        }
        selected = (i, due);
    }
    selected
}

/// The source's decision for a standby at `acked`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldDecision {
    /// Keep every sealed segment that ends after `floor` out of compaction.
    Hold {
        /// The highest position compaction may cover.
        floor: u64,
        /// Bytes held (sealed segments after `floor` plus the active one).
        held_bytes: u64,
    },
    /// The standby is past the budget: release the hold. It must take a new
    /// base copy.
    Release {
        /// Bytes the hold would have kept.
        held_bytes: u64,
    },
}

/// Decides the hold for a standby acknowledged at `acked`: the sealed
/// segments end at `seg_ends` and weigh `seg_bytes` (same order), the active
/// segment weighs `active_bytes`. Every segment that ends after `acked`
/// counts. Past `budget`, release. Pure and total (saturating sums, checked
/// indexing).
pub fn decide_hold(
    acked: u64,
    seg_ends: &[u64],
    seg_bytes: &[u64],
    active_bytes: u64,
    budget: u64,
) -> HoldDecision {
    let mut held = active_bytes;
    let mut i = 0;
    while i < seg_ends.len() {
        if seg_ends.get(i).is_some_and(|e| *e > acked) {
            let b = seg_bytes.get(i).copied().unwrap_or(0);
            held = held.saturating_add(b);
        }
        i += 1;
    }
    if held > budget {
        HoldDecision::Release { held_bytes: held }
    } else {
        HoldDecision::Hold {
            floor: acked,
            held_bytes: held,
        }
    }
}

/// Gathers [`decide_hold`]'s inputs from the live log: each sealed segment's
/// end and size, and the size of what is not registered as sealed yet: the
/// active segment, and one that is being sealed (#5070).
pub fn hold_inputs(shared: &SegShared) -> (Vec<u64>, Vec<u64>, u64) {
    let (sealed, active) = {
        let sealed = shared.sealed.lock().unwrap_or_else(|e| e.into_inner());
        (sealed.clone(), shared.unregistered_bytes(&sealed))
    };
    let mut ends = Vec::with_capacity(sealed.len());
    let mut bytes = Vec::with_capacity(sealed.len());
    for s in &sealed {
        ends.push(s.end);
        bytes.push(fs::metadata(&s.path).map_or(0, |m| m.len()));
    }
    (ends, bytes, active)
}

/// [`decide_hold`] over the live log and the `document_bytes` held for the
/// standby (#4454): one budget for both.
pub fn decide_hold_now(
    shared: &SegShared,
    acked: u64,
    document_bytes: u64,
    budget: u64,
) -> HoldDecision {
    let (ends, bytes, active) = hold_inputs(shared);
    let unsegmented = active.saturating_add(document_bytes);
    decide_hold(acked, &ends, &bytes, unsegmented, budget)
}

/// How long a tail read waits for a seal in progress before the standby is
/// told to ask again (#4489).
pub const SEAL_WAIT: Duration = Duration::from_secs(5);

/// Reads the source's journal records at positions `[after, end)`, all of
/// them projected and so already appended, waiting up to `wait` for a seal
/// in progress. The error kinds decide what becomes of the hold (#4489):
/// `NotFound` means the prefix is compacted and cannot come back, so the
/// standby needs a new base copy; `Interrupted` means the seal is still
/// running, so nothing is lost and the hold stays.
pub fn read_tail_records(
    shared: &SegShared,
    after: u64,
    end: u64,
    wait: Duration,
) -> io::Result<Vec<Record>> {
    let mut records = Vec::new();
    let mut from = after;
    let deadline = Instant::now() + wait;
    while from < end {
        match seglog::read_records_chunk(shared, from, end) {
            Ok(chunk) => {
                from += chunk.len() as u64;
                records.extend(chunk);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(records)
}

/// Opens the active segment of the standby's recovered journal and makes what
/// it holds durable. A predecessor killed between the write and the fsync of
/// [`append_records`] leaves records that recovery reads back from the page
/// cache, and with nothing new to append no later fsync covers them. A
/// go-live counts on every recovered record, so an error must stop it.
pub fn open_durable(shared: Arc<SegShared>) -> io::Result<ActiveSegment> {
    let mut seg = ActiveSegment::open(shared)?;
    if hooked("standby-journal-unsynced") {
        return Err(io::Error::other("test hook: the journal sync failed"));
    }
    seg.fsync()?;
    Ok(seg)
}

/// Appends `records` to the standby's own journal and makes them durable
/// before anything applies them (journal first), sealing the segment past
/// its size like the server's writer does.
pub fn append_records(seg: &mut ActiveSegment, records: &[Record]) -> io::Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    let mut buf = Vec::new();
    for line in encode_tail(records)? {
        buf.extend_from_slice(line.as_bytes());
        buf.push(b'\n');
    }
    seg.write_all(&buf, records.len() as u64)?;
    seg.fsync()?;
    seg.maybe_seal()?;
    Ok(())
}

/// Writes a snapshot at the standby's own position and compacts the journal
/// before it, like the server's periodic checkpoint. A start then replays only
/// what follows, not everything since the base copy (#4537). `engine` has
/// applied the whole journal. Events the read model has not projected (from
/// `projected` on) stay in the journal; `projected` must be durable there
/// (`ReadStore::sync_exported_position`), or a power loss drops both copies.
/// It fails when a segment that the snapshot and the read model both cover is
/// still in the journal, for example because the disk is too full to archive
/// it: a go-live would replay it inside the write pause.
///
/// The snapshot lacks the completed instances that the engine dropped, so
/// `archived` must return only once the read model's terminal archive has them
/// (#4520). It runs before the snapshot is written, again before that replaces
/// the previous one, and again before the journal is compacted, because the
/// archive can be replaced in between. Its error ends the checkpoint.
pub fn checkpoint(
    seg: &mut ActiveSegment,
    engine: &nanobpmn_engine_core::Engine,
    projected: u64,
    mut archived: impl FnMut() -> io::Result<()>,
) -> io::Result<()> {
    archived()?;
    let position = seg.seal()?.end;
    let shared = Arc::clone(seg.shared());
    if crate::basecopy::latest_snapshot_covered(&shared.dir)? < position {
        seglog::write_snapshot_admitted(&shared.dir, engine.snapshot(), position, &mut archived)?;
    }
    let watermark = position.min(projected);
    archived()?;
    seglog::compact(&shared, watermark);
    // The files, not the count: compaction goes on when one cannot be deleted.
    // They tile the journal up to `position`, and go oldest first.
    let left = seglog::list_sealed(&shared.dir)?;
    if let Some((_, path)) = left.first() {
        let end = left.get(1).map_or(position, |(start, _)| *start);
        if end <= watermark {
            return Err(io::Error::other(format!(
                "{} is covered up to {watermark} but was not compacted (see the log)",
                path.display()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// `decide_hold` never panics, and releases exactly when the held bytes
    /// exceed the budget; a hold never floors above the acknowledged position.
    #[kani::proof]
    #[kani::unwind(4)]
    fn decide_hold_is_total_and_bounded() {
        let ends: [u64; 3] = kani::any();
        let bytes: [u64; 3] = kani::any();
        let acked: u64 = kani::any();
        let active: u64 = kani::any();
        let budget: u64 = kani::any();
        match decide_hold(acked, &ends, &bytes, active, budget) {
            HoldDecision::Hold { floor, held_bytes } => {
                assert!(floor == acked);
                assert!(held_bytes <= budget);
            }
            HoldDecision::Release { held_bytes } => {
                kani::cover!(true, "release reached");
                assert!(held_bytes > budget);
            }
        }
    }

    /// `split_batches` never panics, and its ranges tile `0..n` in order.
    #[kani::proof]
    #[kani::unwind(4)]
    fn split_batches_tiles() {
        let ends: [u64; 3] = kani::any();
        let after: u64 = kani::any();
        let n: usize = kani::any();
        kani::assume(n < 8);
        if let Some(r) = split_batches(after, &ends, n) {
            kani::cover!(true, "a tiling exists");
            assert!(r.len() == 3);
            assert!(r[0].0 == 0 && r[2].1 == n);
            assert!(r[0].1 == r[1].0 && r[1].1 == r[2].0);
        }
    }
    /// `select_documents` never panics or passes its limits, never selects a
    /// batch before a document change due at its end, and always progresses.
    #[kani::proof]
    #[kani::unwind(5)]
    fn select_documents_never_sends_an_event_before_its_documents() {
        let ends: [u64; 2] = kani::any();
        let at: [u64; 3] = kani::any();
        let after: u64 = kani::any();
        let max: usize = kani::any();
        kani::assume(after < ends[0] && ends[0] < ends[1]);
        kani::assume(at[0] <= at[1] && at[1] <= at[2]);
        kani::assume(max > 0);
        let (batches, docs) = select_documents(after, &ends, &at, max);
        assert!(batches <= 2 && docs <= 3 && docs <= max);
        assert!(batches > 0 || docs > 0);
        if batches > 0 {
            let end = ends[batches - 1];
            assert!(docs == 3 || at[docs] > end);
            assert!(docs == 0 || at[docs - 1] <= end);
        }
        kani::cover!(batches == 0, "every event waits for documents");
        kani::cover!(batches == 1 && docs > 0, "one batch waits for documents");
    }
}
