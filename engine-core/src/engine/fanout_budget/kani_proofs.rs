//! Kani harness for the fan-out kernel (#2578). Run with
//! `formal/kani/check.sh fanout_chunk_is_bounded_and_progresses`.

use super::{plan_chunk, truncate};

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
