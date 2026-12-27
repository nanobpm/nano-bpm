//! Kani harness for the fan-out kernel (#2578). Run with
//! `formal/kani/check.sh fanout_chunk_is_bounded_and_progresses`.

use super::{
    admit_announcement, admit_listener_start, admit_recipient, admit_record, admit_registration,
    admit_teardown_start, plan_chunk, plan_recipient_teardown, plan_scope_teardown_chunk,
    plan_stage_clear, truncate, RecipientTeardown,
};

/// For any ascending key set of up to 4 keys and any cursor, watermark and
/// cap, `plan_chunk` is total, stays in bounds, takes at most `cap` (at least
/// one when any key is eligible), takes only keys strictly above the cursor
/// and at or below the watermark, and returns a cursor exactly when an
/// eligible key remains — the property that makes every chain finite and
/// gap-free.
#[kani::proof]
#[kani::unwind(6)]
fn fanout_chunk_is_bounded_and_progresses() {
    let len: usize = kani::any();
    kani::assume(len <= 4);
    let mut keys = [0u64; 4];
    let mut i = 0;
    while i < 4 {
        keys[i] = kani::any();
        if i > 0 {
            kani::assume(keys[i] > keys[i - 1]);
        }
        i += 1;
    }
    let keys = &keys[..len];
    let cursor: Option<u64> = kani::any();
    let watermark: Option<u64> = kani::any();
    let cap: usize = kani::any();
    kani::assume(cap <= 5);
    let c = plan_chunk(keys, cursor, watermark, cap);
    assert!(c.start <= c.end && c.end <= len);
    assert!(c.end - c.start <= cap.max(1));
    let eligible = |k: u64| cursor.is_none_or(|cu| k > cu) && watermark.is_none_or(|w| k <= w);
    let mut j = 0;
    let mut remaining = 0usize;
    while j < len {
        if j >= c.start && j < c.end {
            assert!(eligible(keys[j]));
        } else if j >= c.end && eligible(keys[j]) {
            remaining += 1;
        }
        j += 1;
    }
    if c.start < len && eligible(keys[c.start]) {
        assert!(c.end > c.start);
    }
    assert_eq!(c.next_cursor.is_some(), remaining > 0);
    if let Some(next) = c.next_cursor {
        assert_eq!(next, keys[c.end - 1]);
    }
    assert!(truncate(len, cap) <= cap.max(1));
    kani::cover!(c.next_cursor.is_some() && c.end > c.start);
}

/// #2663: counting a collector only up to `probe_limit(remaining)` decides
/// the same fit as the full count, and `charge` never underflows. Run with
/// `formal/kani/check.sh fanout_capped_charge_matches_full_count`.
#[kani::proof]
fn fanout_capped_charge_matches_full_count() {
    use super::{charge, probe_limit};
    let remaining: usize = kani::any();
    let full: usize = kani::any();
    let limit = probe_limit(remaining);
    let capped = if full < limit { full } else { limit };
    let decided = charge(remaining, capped);
    assert_eq!(decided.is_some(), full <= remaining);
    if let Some(left) = decided {
        assert_eq!(left, remaining - full);
    }
    kani::cover!(decided.is_none() && remaining > 0);
}

/// #2662: for any demands and caps, `share_tick_budget` is total, never
/// grants more than a source's demand, and grants exactly
/// `min(max(cap, TICK_SOURCES), total demand)`: one shared budget per tick,
/// and every source with demand gets at least one grant (no starvation).
#[kani::proof]
#[kani::unwind(7)]
fn tick_budget_is_shared_and_bounded() {
    use super::{share_tick_budget, TICK_SOURCES};
    let mut demand = [0usize; TICK_SOURCES];
    let mut i = 0;
    while i < TICK_SOURCES {
        demand[i] = kani::any();
        kani::assume(demand[i] <= 8);
        i += 1;
    }
    let cap: usize = kani::any();
    kani::assume(cap <= 12);
    let rotate: usize = kani::any();
    let g = share_tick_budget(demand, cap, rotate);
    let mut sum = 0usize;
    let mut total = 0usize;
    let mut j = 0;
    while j < TICK_SOURCES {
        assert!(g[j] <= demand[j]);
        sum += g[j];
        total += demand[j];
        j += 1;
    }
    let budget = if cap < TICK_SOURCES {
        TICK_SOURCES
    } else {
        cap
    };
    assert_eq!(sum, if total < budget { total } else { budget });
    let mut k = 0;
    while k < TICK_SOURCES {
        assert!(demand[k] == 0 || g[k] >= 1);
        k += 1;
    }
    kani::cover!(sum == budget && g[0] < demand[0] && g[3] > 0);
}

/// #2584: the byte-bounded admission kernel is total, always admits a
/// chunk's first recipient (progress), and admits a later one only while the
/// measured bytes are below the budget — so a chunk's measured output never
/// exceeds the budget plus its last recipient's. Run with
/// `formal/kani/check.sh fanout_byte_cap_fits_the_budget`.
#[kani::proof]
fn fanout_byte_cap_fits_the_budget() {
    let spent: u64 = kani::any();
    let budget: u64 = kani::any();
    let delivered: usize = kani::any();
    let admitted = admit_recipient(spent, budget, delivered);
    if delivered == 0 {
        assert!(admitted);
    } else {
        assert!(admitted == (spent < budget));
    }
    kani::cover!(delivered > 0 && !admitted);
}

/// #3049: `plan_recipient_teardown` is total, delivers exactly when the
/// teardown fits what the chunk has left, defers only a later recipient whose
/// teardown fits a fresh chunk, and otherwise chunks it, so a chunk never
/// takes a teardown past its budget and a deferred recipient always fits the
/// next chunk.
#[kani::proof]
fn recipient_teardown_never_exceeds_the_budget() {
    let teardown: u64 = kani::any();
    let spent: u64 = kani::any();
    let budget: u64 = kani::any();
    let delivered: usize = kani::any();
    let plan = plan_recipient_teardown(teardown, spent, budget, delivered);
    let left = budget.saturating_sub(spent);
    match plan {
        RecipientTeardown::Deliver => assert!(teardown == 0 || teardown <= left),
        RecipientTeardown::Defer => assert!(delivered > 0 && teardown > left && teardown <= budget),
        RecipientTeardown::ChunkTeardown => assert!(teardown > left && teardown > 0),
    }
    kani::cover!(plan == RecipientTeardown::ChunkTeardown && delivered == 0);
    kani::cover!(plan == RecipientTeardown::Defer);
}

/// #3589: the byte-bounded teardown admission kernels are total, never let a
/// later registration, record or listener start past the budget (or a
/// registration past the cap), and always admit a chunk's first unit, so a
/// chain of chunks progresses.
#[kani::proof]
fn teardown_admission_is_bounded_and_progresses() {
    let spent: u64 = kani::any();
    let cost: u64 = kani::any();
    let budget: u64 = kani::any();
    let count: usize = kani::any();
    let delivered: usize = kani::any();
    let cap: usize = kani::any();
    let registers = admit_registration(spent, cost, budget, count, delivered, cap);
    if registers && !(count == 0 && delivered == 0) {
        assert!(spent.saturating_add(cost) <= budget);
    }
    if registers {
        assert!(count.saturating_add(delivered) < cap.max(1));
    }
    if count == 0 && delivered == 0 {
        assert!(registers);
    }
    let records = admit_record(spent, cost, budget, count);
    assert!(count == 0 || !records || spent.saturating_add(cost) <= budget);
    assert!(count != 0 || records);
    let starts = admit_listener_start(spent, Some(budget), count);
    assert!(count == 0 || !starts || spent < budget);
    assert!(admit_listener_start(spent, None, count));
    kani::cover!(count > 0 && !records);
    kani::cover!(count > 0 && registers);
}

/// #3559: `plan_scope_teardown_chunk` is total, takes at least one member
/// when there is one (progress), and takes more than one only while their
/// total fits the budget, so a scope-teardown chunk exceeds the budget only
/// by a single oversized member. Bounded to 3 members.
#[kani::proof]
#[kani::unwind(5)]
fn scope_teardown_chunk_fits_the_budget() {
    let len: usize = kani::any();
    kani::assume(len <= 3);
    let bytes: [u64; 3] = [kani::any(), kani::any(), kani::any()];
    let members = &bytes[..len];
    let budget: u64 = kani::any();
    let taken = plan_scope_teardown_chunk(members, budget);
    assert!(taken <= len);
    assert!(len == 0 || taken >= 1);
    if taken > 1 {
        let mut total: u128 = 0;
        for b in &members[..taken] {
            total += u128::from(*b);
        }
        assert!(total <= u128::from(budget));
    }
    if taken < len {
        let mut total: u128 = 0;
        for b in &members[..=taken] {
            total += u128::from(*b);
        }
        assert!(total > u128::from(budget));
    }
    kani::cover!(taken > 1 && taken < len);
}

/// #3698: `admit_announcement` is total, never admits a container past the
/// budget except the first of a chunk that must progress, and always admits
/// that one, so an announcement stage exceeds the budget only by a single
/// oversized container.
#[kani::proof]
fn announcement_stage_fits_the_budget() {
    let spent: u64 = kani::any();
    let cost: u64 = kani::any();
    let budget: u64 = kani::any();
    let taken: usize = kani::any();
    let must_progress: bool = kani::any();
    let admits = admit_announcement(spent, cost, budget, taken, must_progress);
    if admits && !(taken == 0 && must_progress) {
        assert!(u128::from(spent) + u128::from(cost) <= u128::from(budget));
    }
    if taken == 0 && must_progress {
        assert!(admits);
    }
    kani::cover!(taken > 0 && !admits);
    kani::cover!(!must_progress && taken == 0 && !admits);
}

/// #4034 review: `admit_teardown_start` is total, always lets the first
/// recipient of a chunk start its scope teardown, and otherwise admits the
/// start only when its fixed metadata fits what the chunk has left.
#[kani::proof]
fn teardown_start_metadata_fits_the_budget() {
    let spent: u64 = kani::any();
    let metadata: u64 = kani::any();
    let budget: u64 = kani::any();
    let delivered: usize = kani::any();
    let admits = admit_teardown_start(spent, metadata, budget, delivered);
    if delivered == 0 {
        assert!(admits);
    } else {
        assert!(admits == matches!(spent.checked_add(metadata), Some(t) if t <= budget));
    }
    kani::cover!(delivered > 0 && !admits);
    kani::cover!(delivered > 0 && admits);
}

/// #4055: `plan_stage_clear` is total, clears at least one leftover
/// announcement stage whenever any is left (so the chain of chunks ends),
/// never more than there are, and exceeds the budget only with a single
/// oversized first stage.
#[kani::proof]
#[kani::unwind(5)]
fn stage_clear_fits_the_budget_and_progresses() {
    let len: usize = kani::any();
    kani::assume(len <= 4);
    let mut bytes = [0u64; 4];
    let mut i = 0;
    while i < 4 {
        bytes[i] = kani::any();
        i += 1;
    }
    let bytes = &bytes[..len];
    let budget: u64 = kani::any();
    let n = plan_stage_clear(bytes, budget);
    assert!(n <= len);
    assert!(len == 0 || n >= 1);
    if n > 1 {
        let mut total: u128 = 0;
        let mut j = 0;
        while j < n {
            total += u128::from(bytes[j]);
            j += 1;
        }
        assert!(total <= u128::from(budget));
    }
    if n < len && n > 0 {
        let mut total: u128 = 0;
        let mut j = 0;
        while j <= n {
            total += u128::from(bytes[j]);
            j += 1;
        }
        assert!(total > u128::from(budget));
    }
    kani::cover!(n > 1 && n < len);
}
