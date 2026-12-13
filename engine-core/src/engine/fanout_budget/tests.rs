use super::{
    fit_prefix, plan_chunk, recipient_bytes, share_tick_budget, signal_recipient_bytes, truncate,
    Chunk, TICK_SOURCES,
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

/// #2584: the byte-fitted prefix never exceeds the count cap, never drops
/// below one, and never admits more items than fit the budget (unless one
/// alone) — exhaustively over every cost vector of up to 4 items from 0..6.
#[test]
fn fit_prefix_matches_reference_exhaustively() {
    fn reference(costs: &[u64], cap: usize, budget: u64) -> usize {
        let cap = cap.max(1);
        let mut best = 1;
        for n in 1..=costs.len().min(cap) {
            if costs[..n].iter().sum::<u64>() <= budget {
                best = n;
            }
        }
        best
    }
    let mut costs = Vec::new();
    for len in 0..=4usize {
        for code in 0..6usize.pow(len as u32) {
            costs.clear();
            let mut c = code;
            for _ in 0..len {
                costs.push((c % 6) as u64);
                c /= 6;
            }
            for cap in 0usize..6 {
                for budget in 0u64..20 {
                    let got = fit_prefix(&costs, cap, budget);
                    assert_eq!(
                        got,
                        reference(&costs, cap, budget),
                        "costs {costs:?} cap {cap} budget {budget}"
                    );
                }
            }
        }
    }
    assert_eq!(fit_prefix(&[u64::MAX, u64::MAX], 10, u64::MAX), 2);
    assert_eq!(fit_prefix(&[u64::MAX, 1], 10, u64::MAX - 1), 1);
}

/// #2584 review: per-mapping copies and per-torn-down overhead scale the
/// recipient bound, saturating.
#[test]
fn signal_recipient_bytes_scales_with_state() {
    assert_eq!(signal_recipient_bytes(10, 3, 0, 2, 1000, 5, 0, 7), 35);
    assert_eq!(
        signal_recipient_bytes(10, 3, 4, 2, 0, 5, 3, 7),
        10 * 11 + 5 + 21
    );
    // Existing variables a mapping reads are charged per mapping copy,
    // even for an empty payload (#2584 review).
    assert_eq!(
        signal_recipient_bytes(0, 3, 2, 2, 100, 5, 0, 7),
        2 * 2 * 100 + 5
    );
    assert_eq!(
        signal_recipient_bytes(u64::MAX, 1, u64::MAX, 2, 0, 0, u64::MAX, 2),
        u64::MAX
    );
}

#[test]
fn recipient_bytes_saturates() {
    assert_eq!(recipient_bytes(10, 3, 5), 35);
    assert_eq!(recipient_bytes(u64::MAX, 2, 1), u64::MAX);
}
