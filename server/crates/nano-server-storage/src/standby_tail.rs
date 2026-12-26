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
//! The deciding parts ([`decide_hold`], [`split_batches`]) are pure kernels
//! over plain slices; the collectors ([`hold_inputs`]) gather them.

use std::fs;
use std::io;

use nanobpmn_engine_core::{EventDecodeError, Record, decode_record_json, encode_record_json};
use serde::{Deserialize, Serialize};

use crate::seglog::{ActiveSegment, SegShared};

/// The default byte budget of the segment hold: four default segments.
pub const DEFAULT_HOLD_BUDGET_BYTES: u64 = 512 * 1024 * 1024;
/// Overrides [`DEFAULT_HOLD_BUDGET_BYTES`] on the source.
pub const HOLD_BUDGET_ENV: &str = "NANOBPMN_STANDBY_HOLD_BYTES";
/// The marker the source answers with (HTTP 410) when the standby must take
/// a new base copy: its position is behind the budget, below the retained
/// log, or before the source recorded projection times.
pub const RECOPY_REQUIRED: &str = "standby must take a new base copy";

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
    /// Bytes of the source's journal after the standby's position: the lag
    /// in bytes, and what the hold keeps.
    pub lag_bytes: u64,
    /// The export batches the records form, in order: `(end_position,
    /// now_ms)`. The first starts right after the requested position.
    pub batches: Vec<(u64, u64)>,
    /// The journal records, one JSON line each (the source's journal
    /// encoding), so the standby decodes them with its own build.
    pub records: Vec<String>,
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
/// end and size, and the active segment's size.
pub fn hold_inputs(shared: &SegShared) -> (Vec<u64>, Vec<u64>, u64) {
    let sealed = shared
        .sealed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let mut ends = Vec::with_capacity(sealed.len());
    let mut bytes = Vec::with_capacity(sealed.len());
    for s in &sealed {
        ends.push(s.end);
        bytes.push(fs::metadata(&s.path).map_or(0, |m| m.len()));
    }
    let active = fs::metadata(&shared.active_path).map_or(0, |m| m.len());
    (ends, bytes, active)
}

/// [`decide_hold`] over the live log.
pub fn decide_hold_now(shared: &SegShared, acked: u64, budget: u64) -> HoldDecision {
    let (ends, bytes, active) = hold_inputs(shared);
    decide_hold(acked, &ends, &bytes, active, budget)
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
}
