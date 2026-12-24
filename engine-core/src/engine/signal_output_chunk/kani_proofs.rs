//! Kani harness for the staged signal output chunk kernel (#3611). Run with
//! `formal/kani/check.sh signal_output_chunk_fits_and_progresses`.

use super::chunk_end;

/// For up to 3 records of any size, any start and any budget, `chunk_end`
/// never panics, stays in bounds, takes at least one record when any
/// remains, and takes several only while their total fits the budget.
#[kani::proof]
#[kani::unwind(5)]
fn signal_output_chunk_fits_and_progresses() {
    let len: usize = kani::any();
    kani::assume(len <= 3);
    let sizes_all: [u64; 3] = [kani::any(), kani::any(), kani::any()];
    // Record sizes are journal bytes: far below a saturating sum.
    kani::assume(sizes_all[0] <= u64::from(u32::MAX));
    kani::assume(sizes_all[1] <= u64::from(u32::MAX));
    kani::assume(sizes_all[2] <= u64::from(u32::MAX));
    let sizes = &sizes_all[..len];
    let start: usize = kani::any();
    let budget: u64 = kani::any();
    let end = chunk_end(sizes, start, budget);
    assert!(end <= len);
    if start < len {
        assert!(end > start);
        if end - start > 1 {
            let mut total: u128 = 0;
            let mut i = start;
            while i < end {
                total += sizes[i] as u128;
                i += 1;
            }
            assert!(total <= budget as u128);
        }
        kani::cover!(end - start > 1 && end < len, "a partial multi-record chunk");
    } else {
        assert!(end == len);
    }
}
