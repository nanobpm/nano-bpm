//! How one job activation is spread over several job sources (#4585).
//!
//! Jobs of a type can sit on any partition, so an activation has two duties:
//!
//! * **Never over-lease.** A job leased but not delivered stays locked until its
//!   lease expires, so the shares asked for at once must sum to the demand.
//! * **Never miss a job.** An activation that comes back short must have asked
//!   every partition. With less demand than partitions, one fan-out leaves some
//!   unasked; [`activate_across`] therefore asks again until the demand is met
//!   or every partition has run dry.
//!
//! [`RotationCursor`] picks where a pass starts, so that partitions which all
//! have jobs are served evenly.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};

/// Picks the source a pass starts from, spreading passes over all sources.
///
/// One cursor is shared by unrelated callers (every job type, every worker), so
/// a plain `counter % n` is not enough: a caller that sees every `n`th tick,
/// because the others' probes fall into a regular pattern, would start at the
/// same source forever and starve the rest. The counter is therefore mixed
/// before the reduction, which breaks any such resonance.
#[derive(Debug, Default)]
pub struct RotationCursor(AtomicU64);

impl RotationCursor {
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    /// The next start index in `0..n` (`0` when there is nothing to choose).
    pub fn next(&self, n: usize) -> usize {
        if n <= 1 {
            return 0;
        }
        (mix(self.0.fetch_add(1, Ordering::Relaxed)) % n as u64) as usize
    }
}

/// SplitMix64: a cheap bijection whose output bits all depend on every input bit.
const fn mix(tick: u64) -> u64 {
    let z = tick.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Splits `want` evenly over the sources that are not `dry`, as
/// `(source, share)` pairs in rotated order from `start`. The remainder goes to
/// the first sources in that order and zero shares are left out, so the shares
/// sum to exactly `want` (or the list is empty when every source is dry).
fn shares(want: usize, start: usize, dry: &[bool]) -> Vec<(usize, usize)> {
    let n = dry.len();
    let live = dry.iter().filter(|d| !**d).count();
    if live == 0 {
        return Vec::new();
    }
    let (base, rem) = (want / live, want % live);
    (0..n)
        .map(|off| start.wrapping_add(off) % n)
        .filter(|&source| dry.get(source) == Some(&false))
        .enumerate()
        .map(|(rank, source)| (source, base + usize::from(rank < rem)))
        .filter(|&(_, share)| share > 0)
        .collect()
}

/// Activates up to `want` jobs across `sources` partitions, starting at `start`.
///
/// `activate(source, share)` leases at most `share` jobs on one partition. Each
/// round asks for exactly the outstanding demand, concurrently; a partition that
/// returns less than its share has run dry and is not asked again. So the result
/// is short of `want` only if every partition ran dry, and never exceeds it.
/// Every round meets the demand or retires a partition, so there are at most
/// `sources` rounds.
pub async fn activate_across<T, F, Fut>(
    sources: usize,
    start: usize,
    want: usize,
    activate: F,
) -> Vec<T>
where
    F: Fn(usize, usize) -> Fut,
    Fut: Future<Output = Vec<T>>,
{
    let mut dry = vec![false; sources];
    let mut jobs = Vec::new();
    loop {
        let round = shares(want.saturating_sub(jobs.len()), start, &dry);
        if round.is_empty() {
            return jobs;
        }
        let batches = futures_util::future::join_all(
            round.iter().map(|&(source, share)| activate(source, share)),
        )
        .await;
        for ((source, share), batch) in round.into_iter().zip(batches) {
            if batch.len() < share
                && let Some(dry) = dry.get_mut(source)
            {
                *dry = true;
            }
            jobs.extend(batch);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    /// Every small backlog distribution, demand and start: the activation
    /// returns exactly what is available up to the demand, and never asks for
    /// more than the outstanding demand at once (no over-lease).
    #[test]
    fn an_activation_is_short_only_when_every_partition_is_dry() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for n in 0..=4usize {
            for code in 0..4usize.pow(n as u32) {
                let backlog: Vec<usize> = (0..n).map(|i| code / 4usize.pow(i as u32) % 4).collect();
                for want in 0..=6usize {
                    for start in 0..n.max(1) {
                        let left = RefCell::new(backlog.clone());
                        let leased = RefCell::new(0usize);
                        let jobs = rt.block_on(activate_across(n, start, want, |source, share| {
                            let mut left = left.borrow_mut();
                            let take = share.min(left[source]);
                            left[source] -= take;
                            *leased.borrow_mut() += take;
                            async move { vec![source; take] }
                        }));
                        let available: usize = backlog.iter().sum();
                        let case = format!("backlog {backlog:?}, want {want}, start {start}");
                        assert_eq!(jobs.len(), want.min(available), "{case}");
                        assert_eq!(jobs.len(), *leased.borrow(), "{case}");
                    }
                }
            }
        }
    }

    #[test]
    fn shares_sum_to_the_demand_and_skip_dry_sources() {
        assert_eq!(shares(1, 1, &[false; 3]), vec![(1, 1)]);
        assert_eq!(shares(5, 2, &[false; 3]), vec![(2, 2), (0, 2), (1, 1)]);
        assert_eq!(shares(3, 0, &[true, false, false]), vec![(1, 2), (2, 1)]);
        assert_eq!(shares(3, 0, &[true, true]), vec![]);
        assert_eq!(shares(0, 0, &[false]), vec![]);
        assert_eq!(shares(4, 0, &[]), vec![]);
    }

    /// A caller that sees only every `stride`th tick still starts at every
    /// source. A plain round-robin fails this whenever `stride` and `n` share a
    /// factor.
    #[test]
    fn a_strided_caller_still_starts_everywhere() {
        for n in 1..=8usize {
            for stride in 1..=16usize {
                for phase in 0..stride {
                    let cursor = RotationCursor::new();
                    let mut hits = vec![0usize; n];
                    for tick in 0..stride * 400 {
                        let start = cursor.next(n);
                        if tick % stride == phase {
                            hits[start] += 1;
                        }
                    }
                    // At least a quarter of an even share each.
                    assert!(
                        hits.iter().all(|&h| h * n * 4 >= 400),
                        "n {n}, stride {stride}, phase {phase}: {hits:?}"
                    );
                }
            }
        }
    }
}
