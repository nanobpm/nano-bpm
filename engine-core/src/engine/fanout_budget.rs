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

/// Whether a byte-bounded broadcast chunk (#2584) admits its next recipient,
/// given the journal bytes the command has MEASURABLY emitted so far
/// (`spent`, every earlier recipient fully drained), the emitted-bytes
/// `budget`, and how many recipients it has delivered. Admits while the
/// budget is not yet reached, and always the first recipient so a chain
/// makes progress (one recipient whose own output exceeds the budget still
/// goes, alone). A chunk therefore emits at most `budget` plus its last
/// recipient's output. Total.
pub fn admit_recipient(spent: u64, budget: u64, delivered: usize) -> bool {
    delivered == 0 || spent < budget
}

/// What a byte-bounded broadcast chunk does with an interrupting recipient
/// whose trigger tears down call-activity descendants (#3049).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RecipientTeardown {
    /// The teardown fits what the chunk has left: deliver as usual.
    Deliver,
    /// It does not fit what is left, but would fit a fresh chunk: end this
    /// chunk and retry the recipient first in the next one.
    Defer,
    /// It exceeds a whole chunk on its own: tear the descendants down through
    /// their own chunked-cancel continuations first, and retry the recipient
    /// once what is left of them fits.
    ChunkTeardown,
}

/// Decides [`RecipientTeardown`] from the measured journal bytes the
/// recipient's call-activity descendant teardown would emit (`teardown`),
/// the bytes the chunk has already spent and the chunk `budget`. A recipient
/// whose teardown fits what is left is delivered; the first recipient of a
/// chunk is otherwise chunked (it would never fit), a later one deferred to
/// a fresh chunk. Total.
pub fn plan_recipient_teardown(
    teardown: u64,
    spent: u64,
    budget: u64,
    delivered: usize,
) -> RecipientTeardown {
    if teardown == 0 || teardown <= budget.saturating_sub(spent) {
        RecipientTeardown::Deliver
    } else if delivered > 0 && teardown <= budget {
        RecipientTeardown::Defer
    } else {
        RecipientTeardown::ChunkTeardown
    }
}

/// Whether a chunk registers one more call-activity teardown continuation
/// (#3589) costing `cost` bytes, after registering `registered` of them in
/// this command having spent `spent` of `budget`, `delivered` recipients
/// before it, under a fan-out `cap` (zero treated as one) shared by the
/// delivered recipients and the registrations. The first
/// registration of a chunk that has delivered nothing always goes, so the
/// teardown progresses; every other one must fit the cap and what is left
/// of the budget. Total.
pub fn admit_registration(
    spent: u64,
    cost: u64,
    budget: u64,
    registered: usize,
    delivered: usize,
    cap: usize,
) -> bool {
    let cap = if cap == 0 { 1 } else { cap };
    // Delivered recipients and registrations share the per-command cap.
    if registered.saturating_add(delivered) >= cap {
        false
    } else if registered == 0 && delivered == 0 {
        true
    } else {
        spent.saturating_add(cost) <= budget
    }
}

/// Whether a byte-bounded chunked-cancel chunk emits one more record whose
/// emission costs `cost` bytes, having spent `spent` of `budget` on
/// `emitted` records (#3589). The first record always goes, so the chunk
/// progresses. Total.
pub fn admit_record(spent: u64, cost: u64, budget: u64, emitted: usize) -> bool {
    emitted == 0 || spent.saturating_add(cost) <= budget
}

/// Whether a chunked-cancel chunk starts one more `canceling` listener
/// chain, having spent `spent` bytes on `emitted` records under `budget`
/// (`None`: not byte-bounded) (#3589). A chain start's output is only known
/// once it runs, so it is admitted while the chunk is below the budget.
/// Total.
pub fn admit_listener_start(spent: u64, budget: Option<u64>, emitted: usize) -> bool {
    match budget {
        None => true,
        Some(budget) => emitted == 0 || spent < budget,
    }
}

/// How many of a scope-teardown chunk's members (#3559) to terminate, given
/// each member's measured teardown bytes in emission order (`member_bytes`)
/// and the chunk `budget`: the longest prefix whose total fits the budget,
/// and always at least the first member (progress: one member whose own
/// teardown exceeds the budget still goes, alone). Zero only when there is
/// no member. Total.
/// The engine walks members one at a time through
/// [`scope_teardown_member_fits`]; this whole-chunk form is its specification
/// for the tests and proofs.
#[cfg(any(test, kani))]
pub fn plan_scope_teardown_chunk(member_bytes: &[u64], budget: u64) -> usize {
    let mut spent: u64 = 0;
    let mut taken: usize = 0;
    let mut i: usize = 0;
    while i < member_bytes.len() {
        let bytes = match member_bytes.get(i) {
            Some(b) => *b,
            None => return taken,
        };
        if !scope_teardown_member_fits(spent, bytes, budget, taken) {
            return taken;
        }
        spent = spent.saturating_add(bytes);
        taken = taken.saturating_add(1);
        i = i.saturating_add(1);
    }
    taken
}

/// The per-member step of [`plan_scope_teardown_chunk`] (#3559): whether a
/// member whose teardown measures `bytes` joins a chunk that has already
/// `taken` members and `spent` bytes. The first member always goes
/// (progress); a later one only while the total fits `budget` (an
/// overflowing total fits no budget). Lets the engine walk members one at a
/// time, materializing nothing past the first that does not fit. Total.
pub fn scope_teardown_member_fits(spent: u64, bytes: u64, budget: u64, taken: usize) -> bool {
    if taken == 0 {
        return true;
    }
    matches!(spent.checked_add(bytes), Some(t) if t <= budget)
}

/// Whether a scope-teardown announcement stage (#3698) journals one more
/// container's `ElementTerminating`, whose emission plus its entry in the
/// stage's continuation record costs `cost` bytes, having spent `spent`
/// (the record's fixed part included) on `taken` containers under
/// `budget`. With `must_progress` (a `ContinueFanout` chunk that only
/// announces) the first container always goes, so the chain progresses;
/// otherwise (the stage riding on the command that starts the teardown)
/// every container must fit what is left. An overflowing total fits no
/// budget. Total.
pub fn admit_announcement(
    spent: u64,
    cost: u64,
    budget: u64,
    taken: usize,
    must_progress: bool,
) -> bool {
    if taken == 0 && must_progress {
        return true;
    }
    matches!(spent.checked_add(cost), Some(t) if t <= budget)
}

/// How many of a finished scope teardown's leftover announcement stages
/// (#4055) one command clears, given each stage's
/// `FanoutContinuationCleared` emission bytes in clearing order
/// (`clear_bytes`) and the chunk `budget`: the longest prefix whose total
/// fits the budget, and always at least the first stage (progress: a chain
/// of chunks clears every stage). Zero only when there is no stage. Total:
/// an overflowing total fits no budget.
pub fn plan_stage_clear(clear_bytes: &[u64], budget: u64) -> usize {
    let mut spent: u64 = 0;
    let mut taken: usize = 0;
    let mut i: usize = 0;
    while i < clear_bytes.len() {
        let bytes = match clear_bytes.get(i) {
            Some(b) => *b,
            None => return taken,
        };
        let fits = match spent.checked_add(bytes) {
            Some(total) => total <= budget,
            None => false,
        };
        if taken > 0 && !fits {
            return taken;
        }
        spent = spent.saturating_add(bytes);
        taken = taken.saturating_add(1);
        i = i.saturating_add(1);
    }
    taken
}

/// Whether a broadcast chunk starts a scope teardown whose fixed metadata
/// (continuation record and replay fence) costs `metadata` bytes, having
/// spent `spent` of `budget` on `delivered` recipients before it (#4034
/// review). The first recipient of a chunk always starts it, so the
/// teardown progresses; a later one must fit what is left. Total.
pub fn admit_teardown_start(spent: u64, metadata: u64, budget: u64, delivered: usize) -> bool {
    if delivered == 0 {
        return true;
    }
    matches!(spent.checked_add(metadata), Some(t) if t <= budget)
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
