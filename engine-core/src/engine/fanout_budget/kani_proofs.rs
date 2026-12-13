//! Kani harness for the fan-out kernel (#2578). Run with
//! `formal/kani/check.sh fanout_chunk_is_bounded_and_progresses`.

use super::{fit_prefix, plan_chunk, truncate};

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

/// #2584: for any up-to-3 per-item byte bounds, count cap and byte budget,
/// `fit_prefix` is total, takes at least one item and at most `cap`, takes
/// more than one item only when their summed bounds fit the budget, and stops
/// only at the cap, the end, or the first item that would overflow it. Run
/// with `formal/kani/check.sh fanout_byte_cap_fits_the_budget`.
#[kani::proof]
#[kani::unwind(5)]
fn fanout_byte_cap_fits_the_budget() {
    let len: usize = kani::any();
    kani::assume(len <= 3);
    let all: [u64; 3] = kani::any();
    let costs = &all[..len];
    let cap: usize = kani::any();
    let budget: u64 = kani::any();
    let n = fit_prefix(costs, cap, budget);
    assert!(n >= 1 && n <= cap.max(1));
    let mut sum: u128 = 0;
    let mut i = 0;
    while i < n && i < len {
        sum += all[i] as u128;
        i += 1;
    }
    if n > 1 {
        assert!(n <= len);
        // `u64::MAX` is the unbounded sentinel: the kernel's saturating sum
        // never exceeds it, so only a finite budget bounds the true sum.
        if budget < u64::MAX {
            assert!(sum <= budget as u128);
        }
    }
    if n < len && n < cap.max(1) {
        assert!(sum + all[n] as u128 > budget as u128);
    }
    kani::cover!(n > 1 && n < len && n < cap);
}
