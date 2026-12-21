//! How a staged signal recipient output is cut into journal chunks (#3611),
//! as a pure kernel.
//!
//! A signal recipient whose output-mapping writes alone exceed the
//! per-command byte budget stages them across commands
//! (`Event::SignalOutputStaged`), one chunk per command, and commits them
//! with one small marker. The collector measures each staged record's
//! journal bytes; this kernel decides where each chunk ends. Keep it
//! dependency-free and in the subset Aeneas extracts (see AGENTS.md, "Write
//! Provable Code").

/// The end (exclusive) of the chunk starting at `start` over records of
/// `sizes` journal bytes: the longest run whose total fits `budget`, and at
/// least one record when any remains, so a record larger than the budget
/// goes alone and the staging always progresses. Returns `start` (clamped
/// to `sizes.len()`) when nothing remains. Total: no panic, no overflow, no
/// unchecked indexing.
pub fn chunk_end(sizes: &[u64], start: usize, budget: u64) -> usize {
    let len = sizes.len();
    if start >= len {
        return len;
    }
    let mut end = start;
    let mut spent: u64 = 0;
    while end < len {
        let size = match sizes.get(end) {
            Some(s) => *s,
            None => break,
        };
        let total = spent.saturating_add(size);
        if end > start && total > budget {
            break;
        }
        spent = total;
        end += 1;
    }
    end
}

#[cfg(test)]
/// The number of chunks [`chunk_end`] cuts `sizes` into under `budget`.
/// Total: each step advances by at least one record.
pub fn chunk_count(sizes: &[u64], budget: u64) -> usize {
    let mut start = 0usize;
    let mut chunks = 0usize;
    while start < sizes.len() {
        start = chunk_end(sizes, start, budget);
        chunks = chunks.saturating_add(1);
    }
    chunks
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
