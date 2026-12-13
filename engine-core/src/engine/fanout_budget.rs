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

/// How many of the leading items a byte-bounded continuation (#2584) takes,
/// given each candidate's own upper bound on its emitted bytes (`costs`, in
/// chunk order): the longest prefix of at most `cap` items whose summed cost
/// fits `budget` — but never fewer than one, so a chain always makes progress
/// (one item whose output alone exceeds the budget still goes alone, in its
/// own command). Costs are per item, so a recipient whose state amplifies its
/// output (a large torn-down scope, many output mappings) is charged for it.
/// A zero `cap` is treated as one; an empty `costs` yields one. Total: no
/// panic, no overflow, no unchecked indexing.
pub fn fit_prefix(costs: &[u64], cap: usize, budget: u64) -> usize {
    let cap = if cap == 0 { 1 } else { cap };
    let mut n = 0usize;
    let mut spent = 0u64;
    while n < costs.len() && n < cap {
        let cost = match costs.get(n) {
            Some(c) => *c,
            None => break,
        };
        let next = spent.saturating_add(cost);
        if n > 0 && next > budget {
            break;
        }
        spent = next;
        n += 1;
    }
    if n == 0 {
        1
    } else {
        n
    }
}

/// An upper bound on the journal bytes one signal recipient emits (#2584),
/// for a payload whose serialized size is at most `payload` bytes: `copies`
/// payload copies plus a fixed `overhead`. Saturating; total.
pub fn recipient_bytes(payload: u64, copies: u64, overhead: u64) -> u64 {
    payload.saturating_mul(copies).saturating_add(overhead)
}

/// The state-dependent upper bound on one signal recipient's journal bytes
/// (#2584 review): [`recipient_bytes`] with `copies` raised by
/// `copies_per_mapping` for each of the receiving elements' `mappings`
/// (each can copy the whole payload, plus the existing `mapping_view`
/// variables a mapping or a dotted target reads, into its own target) and
/// `overhead`
/// raised by `per_torn_down` for each of the `torn_down` element instances
/// an interrupting trigger terminates. Saturating; total.
#[allow(clippy::too_many_arguments)]
pub fn signal_recipient_bytes(
    payload: u64,
    base_copies: u64,
    mappings: u64,
    copies_per_mapping: u64,
    mapping_view: u64,
    base_overhead: u64,
    torn_down: u64,
    per_torn_down: u64,
) -> u64 {
    let per_mapping = payload
        .saturating_add(mapping_view)
        .saturating_mul(copies_per_mapping);
    let overhead = base_overhead.saturating_add(torn_down.saturating_mul(per_torn_down));
    recipient_bytes(payload, base_copies, overhead)
        .saturating_add(mappings.saturating_mul(per_mapping))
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

/// How many sources one `TriggerTimers` tick shares its fan-out budget
/// across (#2662): in-instance timers, start timers, buffered-message expiry
/// and deferred-start expiry, in that order.
pub const TICK_SOURCES: usize = 4;

/// The effective per-tick budget for a configured fan-out `cap` (#2662):
/// `max(cap, TICK_SOURCES)`, so one tick can always give every source with
/// demand at least one grant and no source can starve another. Total.
pub fn tick_budget(cap: usize) -> usize {
    if cap < TICK_SOURCES {
        TICK_SOURCES
    } else {
        cap
    }
}

/// Splits one fan-out budget across the
/// [`TICK_SOURCES`] sources of a tick, given how many items each has due
/// (`demand`, each already capped by the collector). Deterministic
/// water-filling (#2662):
///
/// - the effective budget is [`tick_budget`]`(cap)` = `max(cap, TICK_SOURCES)`: a configured cap
///   below [`TICK_SOURCES`] (including zero) is raised to it, so the tick
///   can always give every source with demand at least one grant.
///   Starvation is impossible by construction, with no replicated cursor;
///   the tick fans out at most `max(cap, TICK_SOURCES)` items;
/// - grants never exceed a source's demand, and every unit of budget a
///   source cannot use passes to the others, so the grants sum to
///   `min(max(cap, TICK_SOURCES), total demand)`;
/// - each source with demand gets an equal share first (at least one); the
///   indivisible remainder goes round-robin starting at source
///   `rotate % TICK_SOURCES`. The caller passes [`oldest_source`] (the source
///   holding the oldest due item), derived from replicated state, never from
///   the clock or the target's word size.
///
/// Total: no panic, no overflow, no unchecked indexing. Each round either
/// fully satisfies at least one source or exhausts the budget, so at most
/// `TICK_SOURCES + 1` rounds run.
pub fn share_tick_budget(
    demand: [usize; TICK_SOURCES],
    cap: usize,
    rotate: usize,
) -> [usize; TICK_SOURCES] {
    let mut grant = [0usize; TICK_SOURCES];
    let mut remaining = tick_budget(cap);
    let mut round = 0;
    while round <= TICK_SOURCES && remaining > 0 {
        let mut active = 0usize;
        let mut i = 0;
        while i < TICK_SOURCES {
            if grant[i] < demand[i] {
                active += 1;
            }
            i += 1;
        }
        if active == 0 {
            break;
        }
        let share = remaining / active;
        if share == 0 {
            // Fewer units than hungry sources: one each, round-robin from
            // the rotation offset.
            let mut step = 0;
            while step < TICK_SOURCES && remaining > 0 {
                let j = (rotate % TICK_SOURCES + step) % TICK_SOURCES;
                if grant[j] < demand[j] {
                    grant[j] += 1;
                    remaining -= 1;
                }
                step += 1;
            }
            break;
        }
        let mut k = 0;
        while k < TICK_SOURCES {
            let want = demand[k].saturating_sub(grant[k]);
            let give = if want < share { want } else { share };
            grant[k] = grant[k].saturating_add(give);
            remaining = remaining.saturating_sub(give);
            k += 1;
        }
        round += 1;
    }
    grant
}

/// The source whose oldest due item is the oldest overall (#2662), given
/// each source's oldest due timestamp (`None` = nothing due). Ties go to the
/// lower source index; no source due gives `0`. Total.
pub fn oldest_source(heads: [Option<u64>; TICK_SOURCES]) -> usize {
    let mut best = 0usize;
    let mut best_at: Option<u64> = None;
    let mut i = 0;
    while i < TICK_SOURCES {
        if let Some(at) = heads[i] {
            let older = match best_at {
                Some(b) => at < b,
                None => true,
            };
            if older {
                best = i;
                best_at = Some(at);
            }
        }
        i += 1;
    }
    best
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
