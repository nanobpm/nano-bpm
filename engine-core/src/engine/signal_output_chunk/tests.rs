use super::{chunk_count, chunk_end};

/// Exhaustive up to a bound: every chunk takes at least one record, fits
/// the budget unless it is a single record, and is maximal (the next record
/// would not fit), so the chunks partition the records.
#[test]
fn chunks_fit_progress_and_partition() {
    let values = [0u64, 1, 2, 3, 5];
    for len in 0..=4usize {
        let mut idx = vec![0usize; len];
        loop {
            let sizes: Vec<u64> = idx.iter().map(|i| values[*i]).collect();
            for budget in 0..=6u64 {
                let mut start = 0;
                let mut chunks = 0;
                while start < sizes.len() {
                    let end = chunk_end(&sizes, start, budget);
                    assert!(end > start, "progress");
                    let total: u64 = sizes[start..end].iter().sum();
                    assert!(end - start == 1 || total <= budget, "fits");
                    if end < sizes.len() {
                        assert!(total + sizes[end] > budget, "maximal");
                    }
                    start = end;
                    chunks += 1;
                }
                assert_eq!(chunk_count(&sizes, budget), chunks);
                assert_eq!(chunk_end(&sizes, sizes.len(), budget), sizes.len());
            }
            // Next combination.
            let mut i = 0;
            while i < len {
                idx[i] += 1;
                if idx[i] < values.len() {
                    break;
                }
                idx[i] = 0;
                i += 1;
            }
            if i == len {
                break;
            }
        }
    }
}

#[test]
fn an_oversized_record_goes_alone() {
    assert_eq!(chunk_end(&[10, 1, 1], 0, 5), 1);
    assert_eq!(chunk_end(&[10, 1, 1], 1, 5), 3);
    assert_eq!(chunk_count(&[10, 1, 1], 5), 2);
    assert_eq!(chunk_end(&[1, 2], 7, 5), 2);
}
