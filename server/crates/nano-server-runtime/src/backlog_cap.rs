//! The one derivation of the active-backlog admission caps (#4353).
//!
//! Two thresholds bound the node's backlog: the **servo setpoint** the
//! completion-paced credit servo bands against, and the **shed cap** at which
//! creates are rejected. Both are a minimum over several terms, clamped to
//! `[floor, ceiling]`. [`resolve`] computes that minimum *and* names the term
//! that bound it, so a shed message, a log line or a metric can never blame a
//! term the decision did not use.
//!
//! Pure: the caller gathers the live signals.

/// The term that decided an active-backlog cap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BacklogCapTerm {
    /// The operator's fixed cap (`NANOBPMN_ADMISSION_MAX_BACKLOG=<n>`).
    Fixed,
    /// The self-optimizing governor: its live output, or its ceiling.
    Auto,
    /// The resident-memory headroom left below the watermark.
    Memory,
    /// The recovery admission throttle ([`crate::recovery_throttle`]).
    Recovery,
}

impl BacklogCapTerm {
    /// Every term, for publishing a one-hot gauge.
    pub const ALL: [Self; 4] = [Self::Fixed, Self::Auto, Self::Memory, Self::Recovery];

    /// The `term` metric label.
    pub fn label(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Auto => "auto",
            Self::Memory => "memory",
            Self::Recovery => "recovery",
        }
    }
}

/// A resolved cap and the term that bound it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BacklogCap {
    pub cap: usize,
    pub term: BacklogCapTerm,
}

/// The inputs of one cap. An absent term is `None` and never binds.
#[derive(Clone, Copy, Debug)]
pub struct BacklogCapInputs {
    /// Whether the configured bounds belong to the auto governor (else they are
    /// the operator's fixed cap).
    pub auto: bool,
    /// Lower bound: no term pulls the cap below this.
    pub floor: usize,
    /// Upper bound; `0` = the active-backlog cap is off.
    pub ceiling: usize,
    /// The governor's live output (or the fixed cap).
    pub latency: Option<usize>,
    /// The memory backstop, from [`memory_backstop`].
    pub memory: Option<usize>,
    /// The recovery throttle's cap.
    pub recovery: Option<usize>,
}

/// The backlog `count` at which resident memory would reach `watermark`: `count`
/// plus the nominal instances that fit in the free headroom. `None` when the
/// watermark is off.
///
/// `count` must be the same quantity the resulting cap is compared against.
/// Mixing two counts turns the cap into "free memory, expressed as instances"
/// and trips it at an arbitrary backlog with memory still free (#4353).
pub fn memory_backstop(
    count: usize,
    watermark: u64,
    resident: u64,
    bytes_per_instance: u64,
) -> Option<usize> {
    if watermark == 0 {
        return None;
    }
    let headroom = watermark
        .saturating_sub(resident)
        .checked_div(bytes_per_instance)
        .unwrap_or(0);
    Some(count.saturating_add(usize::try_from(headroom).unwrap_or(usize::MAX)))
}

/// Resolves a cap to its value and binding term; `None` = no cap.
///
/// With the general cap off (`ceiling == 0`) only the recovery term applies: it
/// is a liveness rail, honoured even then. When memory ties with the configured
/// cap, memory is named, since raising the configured cap would change nothing.
pub fn resolve(i: BacklogCapInputs) -> Option<BacklogCap> {
    if i.ceiling == 0 {
        return i.recovery.map(|cap| BacklogCap {
            cap,
            term: BacklogCapTerm::Recovery,
        });
    }
    let mut cap = i.latency.unwrap_or(i.ceiling).min(i.ceiling);
    let mut term = if i.auto {
        BacklogCapTerm::Auto
    } else {
        BacklogCapTerm::Fixed
    };
    if let Some(memory) = i.memory
        && memory <= cap
    {
        cap = memory;
        term = BacklogCapTerm::Memory;
    }
    if let Some(recovery) = i.recovery
        && recovery < cap
    {
        cap = recovery;
        term = BacklogCapTerm::Recovery;
    }
    Some(BacklogCap {
        cap: cap.max(i.floor).min(i.ceiling),
        term,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const INPUTS: BacklogCapInputs = BacklogCapInputs {
        auto: false,
        floor: 10,
        ceiling: 100,
        latency: None,
        memory: None,
        recovery: None,
    };

    fn resolved(i: BacklogCapInputs) -> (usize, BacklogCapTerm) {
        let c = resolve(i).expect("a cap");
        (c.cap, c.term)
    }

    #[test]
    fn each_term_is_named_when_it_binds() {
        assert_eq!(resolved(INPUTS), (100, BacklogCapTerm::Fixed));
        let auto = BacklogCapInputs {
            auto: true,
            latency: Some(60),
            ..INPUTS
        };
        assert_eq!(resolved(auto), (60, BacklogCapTerm::Auto));
        let memory = BacklogCapInputs {
            memory: Some(50),
            ..auto
        };
        assert_eq!(resolved(memory), (50, BacklogCapTerm::Memory));
        let recovery = BacklogCapInputs {
            recovery: Some(40),
            ..memory
        };
        assert_eq!(resolved(recovery), (40, BacklogCapTerm::Recovery));
    }

    #[test]
    fn the_cap_is_the_clamped_minimum_of_the_terms() {
        // Exhaustive over a small grid: the value is the plain clamped minimum,
        // and the named term is one that attains the unclamped minimum.
        let grid = [None, Some(0), Some(5), Some(50), Some(100), Some(500)];
        for auto in [false, true] {
            for latency in grid {
                for memory in grid {
                    for recovery in grid {
                        let i = BacklogCapInputs {
                            auto,
                            latency,
                            memory,
                            recovery,
                            ..INPUTS
                        };
                        let (cap, term) = resolved(i);
                        let configured = latency.unwrap_or(100).min(100);
                        let min = configured
                            .min(memory.unwrap_or(usize::MAX))
                            .min(recovery.unwrap_or(usize::MAX));
                        assert_eq!(cap, min.clamp(10, 100), "{i:?}");
                        let named = match term {
                            BacklogCapTerm::Fixed => (!auto).then_some(configured),
                            BacklogCapTerm::Auto => auto.then_some(configured),
                            BacklogCapTerm::Memory => memory,
                            BacklogCapTerm::Recovery => recovery,
                        };
                        assert_eq!(named, Some(min), "{i:?} named {term:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_disabled_cap_leaves_only_the_recovery_term() {
        let off = BacklogCapInputs {
            ceiling: 0,
            floor: 0,
            memory: Some(5),
            ..INPUTS
        };
        assert_eq!(resolve(off), None);
        let recovering = BacklogCapInputs {
            recovery: Some(7),
            ..off
        };
        assert_eq!(resolved(recovering), (7, BacklogCapTerm::Recovery));
    }

    #[test]
    fn the_memory_backstop_only_reaches_the_count_when_headroom_is_gone() {
        assert_eq!(memory_backstop(9, 0, 1 << 40, 16), None);
        assert_eq!(memory_backstop(9, 1_600, 0, 16), Some(109));
        assert_eq!(memory_backstop(9, 1_600, 1_600, 16), Some(9));
        assert_eq!(memory_backstop(9, 1_600, 9_999, 16), Some(9));
        assert_eq!(
            memory_backstop(usize::MAX, u64::MAX, 0, 1),
            Some(usize::MAX)
        );
        for count in [0, 1, 748_219] {
            let cap = memory_backstop(count, 1_600, 1_500, 16);
            assert!(cap.is_some_and(|c| c > count), "headroom left: no shed");
        }
    }
}
