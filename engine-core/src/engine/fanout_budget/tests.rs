use super::{plan_chunk, truncate, Chunk};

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
