use super::{
    admit_listener_start, admit_recipient, admit_record, admit_registration, admit_teardown_start,
    plan_chunk, share_tick_budget, truncate, Chunk, TICK_SOURCES,
};

/// Reference: the chunk spelled out with iterator adaptors, over the same
/// inputs, so the indexed kernel is pinned to the obvious definition.
fn reference(keys: &[u64], cursor: Option<u64>, watermark: Option<u64>, cap: usize) -> Chunk {
    let cap = cap.max(1);
    let start = keys
        .iter()
        .position(|k| cursor.is_none_or(|c| *k > c))
        .unwrap_or(keys.len());
    let limit = start
        + keys[start..]
            .iter()
            .take_while(|k| watermark.is_none_or(|w| **k <= w))
            .count();
    let end = start + (limit - start).min(cap);
    let next_cursor = (end < limit && end > start).then(|| keys[end - 1]);
    Chunk {
        start,
        end,
        next_cursor,
    }
}

/// Exhaustive over every ascending key set drawn from 0..6, every cursor,
/// watermark and cap up to the bound.
#[test]
fn plan_chunk_matches_reference_exhaustively() {
    for mask in 0u32..(1 << 6) {
        let keys: Vec<u64> = (0..6u64).filter(|k| mask & (1 << k) != 0).collect();
        let opts = || std::iter::once(None).chain((0..7u64).map(Some));
        for cursor in opts() {
            for watermark in opts() {
                for cap in 0..5 {
                    assert_eq!(
                        plan_chunk(&keys, cursor, watermark, cap),
                        reference(&keys, cursor, watermark, cap),
                        "keys {keys:?} cursor {cursor:?} watermark {watermark:?} cap {cap}"
                    );
                }
            }
        }
    }
}

/// Following the cursor chain visits every eligible key exactly once, in
/// order, in chunks of at most `cap`.
#[test]
fn chain_visits_every_eligible_key_once() {
    let keys: Vec<u64> = (1..=23).collect();
    for cap in 1..8 {
        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let c = plan_chunk(&keys, cursor, Some(20), cap);
            assert!(c.end - c.start <= cap);
            seen.extend_from_slice(&keys[c.start..c.end]);
            match c.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert_eq!(seen, (1..=20).collect::<Vec<_>>());
    }
}

#[test]
fn truncate_caps_and_never_stalls() {
    assert_eq!(truncate(5, 3), 3);
    assert_eq!(truncate(2, 3), 2);
    assert_eq!(truncate(5, 0), 1);
    assert_eq!(truncate(0, 0), 0);
}

/// `probe_limit`/`charge` (#2663) against the obvious definition: a capped
/// count of `probe_limit(r)` records exceeds `r` exactly when the uncapped
/// count does, so the early-stopping check decides like a full count.
#[test]
fn capped_charge_decides_like_a_full_count() {
    use super::{charge, probe_limit};
    for remaining in 0usize..8 {
        for full in 0usize..12 {
            let capped = full.min(probe_limit(remaining));
            let decided = charge(remaining, capped);
            if full <= remaining {
                assert_eq!(decided, Some(remaining - full));
            } else {
                assert_eq!(decided, None);
            }
        }
    }
    assert_eq!(probe_limit(usize::MAX), usize::MAX);
}

/// #2662: exhaustive over demands 0..=6 per source, caps 0..=9 and every
/// rotation: grants never exceed demand, sum to exactly
/// `min(max(cap,1), total demand)` (one shared budget, none wasted), are
/// max-min fair (no source is held below another's grant while it still has
/// demand, beyond the one indivisible unit), and give every hungry source at
/// least one unit when the budget covers them all.
#[test]
fn share_tick_budget_is_bounded_work_conserving_and_fair() {
    let mut demand = [0usize; TICK_SOURCES];
    loop {
        for cap in 0..=9usize {
            for rotate in 0..TICK_SOURCES {
                let g = share_tick_budget(demand, cap, rotate);
                let budget = cap.max(TICK_SOURCES);
                let total: usize = demand.iter().sum();
                assert_eq!(
                    g.iter().sum::<usize>(),
                    budget.min(total),
                    "{demand:?} {cap}"
                );
                let hungry = demand.iter().filter(|d| **d > 0).count();
                for i in 0..TICK_SOURCES {
                    assert!(g[i] <= demand[i]);
                    if g[i] < demand[i] {
                        for j in 0..TICK_SOURCES {
                            assert!(g[j] <= g[i] + 1, "{demand:?} {cap} {g:?}");
                        }
                    }
                    if demand[i] > 0 {
                        assert!(budget >= hungry);
                        assert!(g[i] >= 1, "starved: {demand:?} {cap} {g:?}");
                    }
                }
            }
        }
        let mut i = 0;
        while i < TICK_SOURCES && demand[i] == 6 {
            demand[i] = 0;
            i += 1;
        }
        if i == TICK_SOURCES {
            break;
        }
        demand[i] += 1;
    }
}

/// #2662 review: a cap below `TICK_SOURCES` (0..=3) is clamped up, so every
/// source with demand progresses on every tick, whatever the rotation:
/// starvation is impossible by construction.
#[test]
fn share_tick_budget_clamps_small_caps_so_every_source_progresses() {
    for cap in 0..TICK_SOURCES {
        for rotate in 0..TICK_SOURCES {
            assert_eq!(share_tick_budget([5, 5, 5, 5], cap, rotate), [1, 1, 1, 1]);
            assert_eq!(
                share_tick_budget([5, 0, 5, 5], cap, rotate)
                    .iter()
                    .filter(|g| **g >= 1)
                    .count(),
                3
            );
        }
    }
}

/// #2662: above the clamp, the indivisible remainder goes round-robin from
/// the rotation offset.
#[test]
fn share_tick_budget_rotates_the_remainder() {
    let demand = [5, 5, 5, 5];
    for rotate in 0..TICK_SOURCES {
        let g = share_tick_budget(demand, 5, rotate);
        let mut want = [1; TICK_SOURCES];
        want[rotate] = 2;
        assert_eq!(g, want);
    }
}

/// #2662 review: the rotation is the source with the oldest due item, ties
/// to the lower index, and `0` when nothing is due.
#[test]
fn oldest_source_picks_the_oldest_head() {
    use super::oldest_source;
    assert_eq!(oldest_source([None, None, None, None]), 0);
    assert_eq!(oldest_source([Some(9), Some(3), Some(7), None]), 1);
    assert_eq!(oldest_source([None, None, None, Some(u64::MAX)]), 3);
    assert_eq!(oldest_source([Some(5), None, Some(5), Some(5)]), 0);
    assert_eq!(oldest_source([None, Some(4), Some(2), Some(2)]), 2);
}

/// #2584: a chunk admits its first recipient unconditionally and every
/// later one only while the measured bytes are below the budget.
#[test]
fn admit_recipient_progresses_and_stops_at_the_budget() {
    for spent in [0u64, 1, 9, 10, 11, u64::MAX] {
        for budget in [0u64, 10, u64::MAX] {
            assert!(admit_recipient(spent, budget, 0));
            for delivered in [1usize, 2, usize::MAX] {
                assert_eq!(admit_recipient(spent, budget, delivered), spent < budget);
            }
        }
    }
}

/// #3049: exhaustive over boundary values — a recipient's call-activity
/// teardown is delivered when it fits what the chunk has left, deferred to a
/// fresh chunk when only that fits, and chunked through continuations when it
/// exceeds a whole chunk.
#[test]
fn plan_recipient_teardown_fits_defers_or_chunks() {
    use super::{plan_recipient_teardown, RecipientTeardown as R};
    let values = [0u64, 1, 9, 10, 11, u64::MAX];
    for teardown in values {
        for spent in values {
            for budget in values {
                for delivered in [0usize, 1, usize::MAX] {
                    let left = budget.saturating_sub(spent);
                    let expected = if teardown == 0 || teardown <= left {
                        R::Deliver
                    } else if delivered > 0 && teardown <= budget {
                        R::Defer
                    } else {
                        R::ChunkTeardown
                    };
                    assert_eq!(
                        plan_recipient_teardown(teardown, spent, budget, delivered),
                        expected
                    );
                }
            }
        }
    }
    assert_eq!(plan_recipient_teardown(11, 0, 10, 0), R::ChunkTeardown);
    assert_eq!(plan_recipient_teardown(5, 6, 10, 1), R::Defer);
    assert_eq!(plan_recipient_teardown(4, 6, 10, 1), R::Deliver);
}

/// #3589: teardown registration, record and listener-start admission.
#[test]
fn teardown_admission_kernels() {
    // The first registration of an empty chunk always goes.
    assert!(admit_registration(u64::MAX, u64::MAX, 0, 0, 0, 0));
    // Later ones must fit the budget and the cap.
    assert!(admit_registration(10, 5, 15, 1, 0, 4));
    assert!(!admit_registration(10, 6, 15, 1, 0, 4));
    assert!(!admit_registration(0, 1, 15, 4, 0, 4));
    // A chunk that already delivered must fit.
    assert!(!admit_registration(10, 6, 15, 0, 1, 4));
    // Delivered recipients share the cap with registrations: 3 delivered
    // under cap 4 leaves room for exactly one registration.
    assert!(admit_registration(0, 1, 100, 0, 3, 4));
    assert!(!admit_registration(0, 1, 100, 1, 3, 4));
    assert!(!admit_registration(0, 1, 100, 0, 4, 4));
    assert!(admit_record(u64::MAX, u64::MAX, 0, 0));
    assert!(admit_record(10, 5, 15, 3));
    assert!(!admit_record(10, 6, 15, 3));
    assert!(admit_listener_start(u64::MAX, None, 3));
    assert!(admit_listener_start(14, Some(15), 3));
    assert!(!admit_listener_start(15, Some(15), 3));
    assert!(admit_listener_start(15, Some(15), 0));
}

#[test]
fn plan_scope_teardown_chunk_takes_the_fitting_prefix_and_always_one() {
    use super::plan_scope_teardown_chunk as plan;
    assert_eq!(plan(&[], 10), 0);
    assert_eq!(plan(&[11], 10), 1);
    assert_eq!(plan(&[4, 6, 1], 10), 2);
    assert_eq!(plan(&[4, 6, 0], 10), 3);
    assert_eq!(plan(&[11, 1], 10), 1);
    assert_eq!(plan(&[u64::MAX, u64::MAX], u64::MAX), 1);
    // Exhaustive over a small domain: the prefix is maximal and fits.
    let values = [0u64, 1, 5, 10, 11];
    for a in values {
        for b in values {
            for c in values {
                for budget in values {
                    let bytes = [a, b, c];
                    let taken = plan(&bytes, budget);
                    assert!(taken >= 1);
                    let sum = |n: usize| bytes[..n].iter().sum::<u64>();
                    if taken > 1 {
                        assert!(sum(taken) <= budget);
                    }
                    if taken < 3 {
                        assert!(sum(taken + 1) > budget);
                    }
                }
            }
        }
    }
}

/// #3698: an announcement stage admits containers while they fit, always
/// the first of a chunk that must progress, never one past the budget
/// otherwise, and treats an overflowing total as not fitting.
#[test]
fn admit_announcement_fits_or_progresses() {
    use super::admit_announcement as admit;
    assert!(admit(0, 11, 10, 0, true));
    assert!(!admit(0, 11, 10, 0, false));
    assert!(admit(4, 6, 10, 1, true));
    assert!(!admit(5, 6, 10, 1, true));
    assert!(!admit(u64::MAX, 1, u64::MAX, 1, false));
    let values = [0u64, 1, 5, 10, 11, u64::MAX];
    for spent in values {
        for cost in values {
            for budget in values {
                for taken in [0usize, 1, 2] {
                    for must in [false, true] {
                        let fits = u128::from(spent) + u128::from(cost) <= u128::from(budget);
                        let expected = (taken == 0 && must) || fits;
                        assert_eq!(admit(spent, cost, budget, taken, must), expected);
                    }
                }
            }
        }
    }
}

#[test]
fn admit_teardown_start_lets_the_first_recipient_go_and_bounds_later_ones() {
    assert!(admit_teardown_start(0, u64::MAX, 10, 0));
    assert!(admit_teardown_start(4, 6, 10, 1));
    assert!(!admit_teardown_start(5, 6, 10, 1));
    assert!(!admit_teardown_start(u64::MAX, 1, u64::MAX, 2));
}

/// #4055: `plan_stage_clear` clears the longest prefix that fits the
/// budget, at least one stage when any is left, and matches the exhaustive
/// specification over small inputs.
#[test]
fn plan_stage_clear_fits_or_progresses() {
    use super::plan_stage_clear as plan;
    assert_eq!(plan(&[], 10), 0);
    assert_eq!(plan(&[11], 10), 1);
    assert_eq!(plan(&[4, 6, 1], 10), 2);
    assert_eq!(plan(&[u64::MAX, 1], u64::MAX), 1);
    let values = [0u64, 1, 5, 10, u64::MAX];
    for a in values {
        for b in values {
            for c in values {
                for budget in values {
                    let bytes = [a, b, c];
                    let mut expected = 0usize;
                    let mut total: u128 = 0;
                    for (i, x) in bytes.iter().enumerate() {
                        total += u128::from(*x);
                        if i > 0 && total > u128::from(budget) {
                            break;
                        }
                        expected = i + 1;
                    }
                    assert_eq!(plan(&bytes, budget), expected, "{bytes:?} {budget}");
                }
            }
        }
    }
}
