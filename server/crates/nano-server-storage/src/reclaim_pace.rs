//! Pacing kernel for the var-spill background freelist reclaimer (#4048).
//!
//! After a large drain the SQLite freelist can be gigabytes. Draining it with
//! back-to-back `incremental_vacuum` passes held a core at 90–100% for minutes
//! (mostly SQLite `allocateBtreePage`), taking CPU from the engine during a
//! drain and burning a core once idle. This kernel decides how long the reclaim
//! thread rests after each pass so that:
//!
//! * **Duty cycle is bounded.** After a pass that took `elapsed_ms`, the thread
//!   rests at least `elapsed_ms * (100 - duty_pct) / duty_pct`, so reclaim uses at
//!   most `duty_pct`% of one core on average, however large the freelist.
//! * **Cost is guarded.** A pass that freed nothing, or whose cost per freed MiB
//!   exceeds `max_ms_per_mib`, is *unproductive*; consecutive unproductive passes
//!   back off exponentially up to `max_backoff_ms`, so a reclaim that cannot make
//!   progress (a reader blocking the checkpoint, a pathological freelist) stops
//!   spinning instead of re-running forever.
//! * **Progress is eventual.** A productive pass resets the back-off, so the
//!   freelist is still returned to the OS, just at a bounded rate.
//!
//! The kernel is pure and total (no I/O, clock, panics or unchecked arithmetic),
//! so it can be tested exhaustively and model-checked in isolation.

/// Pacing parameters. All values are plain integers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PaceConfig {
    /// Max share of one core (percent, 1..=100) reclaim may use on average.
    pub duty_pct: u64,
    /// A pass costing more than this many ms per freed MiB is unproductive.
    pub max_ms_per_mib: u64,
    /// Rest after the first unproductive pass; doubles per consecutive one.
    pub base_backoff_ms: u64,
    /// Upper bound for the unproductive back-off.
    pub max_backoff_ms: u64,
}

/// Production pacing: at most a quarter of one core; a pass must free a MiB per
/// 200 ms of work to count as productive; back-off from 1 s up to 5 min.
pub const DEFAULT_PACE: PaceConfig = PaceConfig {
    duty_pct: 25,
    max_ms_per_mib: 200,
    base_backoff_ms: 1_000,
    max_backoff_ms: 300_000,
};

/// Decision after one reclaim pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PaceDecision {
    /// How long to rest before the next pass may start.
    pub rest_ms: u64,
    /// Consecutive unproductive passes, carried into the next call.
    pub unproductive: u32,
}

impl PaceDecision {
    /// The rest the worker applies: exactly `rest_ms`. The kernel already caps
    /// only the unproductive back-off; the duty-cycle rest is never capped, or a
    /// long pass would exceed `duty_pct`.
    pub fn rest(self) -> std::time::Duration {
        std::time::Duration::from_millis(self.rest_ms)
    }
}

const MIB: u64 = 1024 * 1024;

/// Whether a pass that took `elapsed_ms` and freed `freed_bytes` was worth its cost.
pub fn productive(cfg: PaceConfig, elapsed_ms: u64, freed_bytes: u64) -> bool {
    if freed_bytes == 0 {
        return false;
    }
    // elapsed_ms / (freed_bytes / MIB) <= max_ms_per_mib, without division by zero
    // or overflow: elapsed_ms * MIB <= max_ms_per_mib * freed_bytes.
    let cost = (elapsed_ms as u128).saturating_mul(MIB as u128);
    let budget = (cfg.max_ms_per_mib as u128).saturating_mul(freed_bytes as u128);
    cost <= budget
}

/// Decides the rest after a pass. `unproductive` is the running count returned by
/// the previous call (0 initially).
pub fn after_pass(
    cfg: PaceConfig,
    elapsed_ms: u64,
    freed_bytes: u64,
    unproductive: u32,
) -> PaceDecision {
    let duty = cfg.duty_pct.clamp(1, 100);
    let duty_rest = elapsed_ms.saturating_mul(100 - duty) / duty;
    if productive(cfg, elapsed_ms, freed_bytes) {
        return PaceDecision {
            rest_ms: duty_rest,
            unproductive: 0,
        };
    }
    let n = unproductive.saturating_add(1);
    let shift = if n > 32 { 32 } else { n - 1 };
    let backoff = cfg
        .base_backoff_ms
        .saturating_mul(1u64 << shift)
        .min(cfg.max_backoff_ms);
    PaceDecision {
        rest_ms: duty_rest.max(backoff),
        unproductive: n,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn productive_pass_rests_to_keep_duty_cycle() {
        let d = after_pass(DEFAULT_PACE, 1_000, 256 * MIB, 3);
        assert_eq!(
            d,
            PaceDecision {
                rest_ms: 3_000,
                unproductive: 0
            }
        );
    }

    #[test]
    fn long_pass_duty_rest_is_not_capped_by_backoff_max() {
        // 120 s productive pass at 25% duty needs 360 s rest (> 300 s backoff cap).
        let d = after_pass(DEFAULT_PACE, 120_000, u64::MAX / 2, 0);
        assert_eq!(d.rest(), std::time::Duration::from_secs(360));
        // Same for an unproductive long pass.
        let d = after_pass(DEFAULT_PACE, 120_000, 0, 10);
        assert_eq!(d.rest(), std::time::Duration::from_secs(360));
    }

    #[test]
    fn duty_cycle_bound_holds_exhaustively() {
        // Busy / (busy + rest) <= duty for every productive pass up to a bound.
        for elapsed in 0..2_000u64 {
            let d = after_pass(DEFAULT_PACE, elapsed, u64::MAX / 2, 0);
            assert!(elapsed * 100 <= DEFAULT_PACE.duty_pct * (elapsed + d.rest_ms) + 100);
        }
    }

    #[test]
    fn no_progress_backs_off_exponentially_to_cap() {
        let mut n = 0;
        let mut rests = vec![];
        for _ in 0..20 {
            let d = after_pass(DEFAULT_PACE, 10, 0, n);
            n = d.unproductive;
            rests.push(d.rest_ms);
        }
        assert_eq!(&rests[..4], &[1_000, 2_000, 4_000, 8_000]);
        assert_eq!(*rests.last().unwrap(), DEFAULT_PACE.max_backoff_ms);
        assert!(rests.windows(2).all(|w| w[0] <= w[1]));
    }

    #[test]
    fn costly_pass_is_unproductive() {
        // 1 s to free 1 MiB exceeds 200 ms/MiB.
        assert!(!productive(DEFAULT_PACE, 1_000, MIB));
        assert!(productive(DEFAULT_PACE, 200, MIB));
        let d = after_pass(DEFAULT_PACE, 1_000, MIB, 0);
        assert_eq!(d.unproductive, 1);
        assert_eq!(d.rest_ms, 3_000);
    }

    #[test]
    fn total_on_extreme_inputs() {
        for cfg in [
            DEFAULT_PACE,
            PaceConfig {
                duty_pct: 0,
                max_ms_per_mib: 0,
                base_backoff_ms: u64::MAX,
                max_backoff_ms: u64::MAX,
            },
            PaceConfig {
                duty_pct: 500,
                max_ms_per_mib: u64::MAX,
                base_backoff_ms: 0,
                max_backoff_ms: 0,
            },
        ] {
            for e in [0, 1, u64::MAX] {
                for f in [0, 1, u64::MAX] {
                    for u in [0, 1, 40, u32::MAX] {
                        let _ = after_pass(cfg, e, f, u);
                    }
                }
            }
        }
    }
}
