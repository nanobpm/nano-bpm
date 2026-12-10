//! The per-command fan-out bound as a pure kernel (#2578).
//!
//! `MAX_ACTIVATIONS_PER_COMMAND` bounds the activations of one call tree, not
//! the number of instances a single command touches. A command that fans out
//! across instances (`BroadcastSignal`, `TriggerTimers`, `ExpireJobs*`,
//! `CancelInstance`, `ActivateJobs*`) would otherwise do work proportional to
//! the partition's state in one command and stall the partition.
//!
//! Two shapes, both deciding over a slice of candidate keys sorted ascending:
//!
//! - **Truncation** (`ActivateJobs*`, `ExpireJobs*`, `TriggerTimers`): take at
//!   most `cap` candidates; the rest stays due and is picked up by the next
//!   tick (Zeebe's batched job-timeout and due-date checkers).
//! - **Continuation** (`BroadcastSignal`, `CancelInstance`): take the next
//!   chunk after a `cursor` (exclusive) and at or below a `watermark`
//!   (inclusive, the snapshot bound), and say whether a further chunk remains.
//!
//! This module is the *decision* half: the engine gathers and sorts the keys,
//! calls the kernel and emits the events. Keep it dependency-free and in the
//! subset Aeneas extracts (see AGENTS.md, "Write Provable Code").

/// Items one fan-out command processes at most. Large enough that every
/// realistic tick or broadcast fits in one command (so small partitions see
/// exactly the pre-#2578 behaviour), small enough that a pathological
/// backlog (a million overdue timers or subscribers) is cut into commands
/// that each finish in well under a second of engine time.
pub const MAX_FANOUT_PER_COMMAND: usize = 10_000;

/// One chunk of a fan-out over a sorted key slice.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Chunk {
    /// Index of the first key of the chunk.
    pub start: usize,
    /// Index one past the last key of the chunk (`start <= end`).
    pub end: usize,
    /// The cursor for the next chunk (the last key taken) when eligible keys
    /// remain after this chunk, `None` when the fan-out is done.
    pub next_cursor: Option<u64>,
}

/// Plans the next chunk over `keys` (sorted ascending, as the collector
/// builds them): the keys strictly above `cursor` (all when `None`) and at or
/// below `watermark` (all when `None`), at most `cap` of them. A zero `cap`
/// is treated as one, so a chain always makes progress. Total: no panic, no
/// overflow, no unchecked indexing.
pub fn plan_chunk(keys: &[u64], cursor: Option<u64>, watermark: Option<u64>, cap: usize) -> Chunk {
    let cap = if cap == 0 { 1 } else { cap };
    let mut start = 0;
    if let Some(c) = cursor {
        while start < keys.len() {
            match keys.get(start) {
                Some(k) if *k <= c => start += 1,
                _ => break,
            }
        }
    }
    // Eligible keys end at the watermark.
    let mut limit = start;
    while limit < keys.len() {
        match keys.get(limit) {
            Some(k) if watermark.is_none_or(|w| *k <= w) => limit += 1,
            _ => break,
        }
    }
    let available = limit.saturating_sub(start);
    let take = if available > cap { cap } else { available };
    let end = start.saturating_add(take);
    let next_cursor = if end < limit && end > start {
        keys.get(end - 1).copied()
    } else {
        None
    };
    Chunk {
        start,
        end,
        next_cursor,
    }
}

/// How many of `len` candidates a truncating fan-out processes under `cap`
/// (zero treated as one, like [`plan_chunk`]). Total.
pub fn truncate(len: usize, cap: usize) -> usize {
    let cap = if cap == 0 { 1 } else { cap };
    if len > cap {
        cap
    } else {
        len
    }
}

/// How many records a capped collector reads to decide whether `remaining`
/// budget covers them: one past the budget, so "more than fits" is visible
/// without counting the whole backlog (#2663). Saturating; total.
pub fn probe_limit(remaining: usize) -> usize {
    remaining.saturating_add(1)
}

/// Charges `count` records against `remaining` budget: the budget left when
/// they all fit, `None` when they exceed it. Total.
pub fn charge(remaining: usize, count: usize) -> Option<usize> {
    remaining.checked_sub(count)
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
