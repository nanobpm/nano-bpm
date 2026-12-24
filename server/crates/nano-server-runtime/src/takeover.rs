//! The one takeover decision (ADR 0074 sections 5 and 7, #4328).
//!
//! "Become the leader" has two triggers and one kernel:
//!
//! - [`TakeoverTrigger::Planned`]: a standby's planned go-live. The source is
//!   reachable and durably fenced at the handover position `F` for this
//!   standby, and the standby has applied and fsynced through `F`.
//! - [`TakeoverTrigger::Disaster`]: an observer promotion (ADR 0072). Every
//!   witness (voter or current-lineage incumbent) is unreachable.
//!
//! Both end in the same steps (write the lineage marker, raise the epoch,
//! refuse old leaders at boot); this module only decides, so it has no I/O
//! and is total. [`crate::observer_promotion::decide_promotion`] is the
//! `Disaster` input of [`decide_takeover`].
//!
//! The module also models the go-live state table S0..S4 and its crash rules
//! as pure transitions ([`source_step`], [`standby_step`]). The rule that keeps
//! two leaders impossible: a standby leads automatically only with a
//! **recorded proof** of the source's durable fence, never from `applied(F)`
//! alone, because `applied(F)` proves only S2 on the standby, not S3 on the
//! source. No fence file I/O lives here; the server gathers the phases from
//! `handover.json` (a later slice).

use crate::observer_promotion::PromotionRefusal;

/// What asks this node to become the leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TakeoverTrigger<'a> {
    /// Planned go-live of a standby (ADR 0074 section 5).
    Planned {
        /// The standby holds (and has durably recorded) the source's
        /// `fenced(F, this standby)` reply: proof of S3 on the source.
        fence_proof: bool,
        /// The standby has applied and fsynced through `F` (S2).
        applied_through_fence: bool,
        /// Partitions to take over.
        num_partitions: u64,
    },
    /// Disaster promotion of an observer (ADR 0072): what `decide_promotion`
    /// checks. `witness_reachable[i]` is whether `witness_ids[i]` answers; a
    /// missing flag counts as reachable (fail closed).
    Disaster {
        /// This node is an observer.
        is_observer: bool,
        /// The nodes whose reachability gates the promotion.
        witness_ids: &'a [u32],
        /// Reachability per witness.
        witness_reachable: &'a [bool],
        /// Partitions to take over.
        num_partitions: u64,
    },
}

/// Why a takeover was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TakeoverRefusal {
    /// A disaster promotion refusal (unchanged from ADR 0072).
    Promotion(PromotionRefusal),
    /// Planned: no recorded proof that the source durably fenced itself for
    /// this standby. `applied(F)` alone never leads.
    NoFenceProof,
    /// Planned: the standby has not applied through the fence position.
    NotAppliedThroughFence,
}

impl std::fmt::Display for TakeoverRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Promotion(r) => r.fmt(f),
            Self::NoFenceProof => write!(
                f,
                "no recorded proof that the source is durably fenced for this standby; the \
                 standby stays non-serving"
            ),
            Self::NotAppliedThroughFence => {
                write!(f, "this standby has not applied through the fence position")
            }
        }
    }
}

/// Decides whether this node may become the leader. Returns the number of
/// partitions to take over, or why not.
pub fn decide_takeover(trigger: TakeoverTrigger<'_>) -> Result<u64, TakeoverRefusal> {
    match trigger {
        TakeoverTrigger::Planned {
            fence_proof,
            applied_through_fence,
            num_partitions,
        } => {
            if !applied_through_fence {
                return Err(TakeoverRefusal::NotAppliedThroughFence);
            }
            if !fence_proof {
                return Err(TakeoverRefusal::NoFenceProof);
            }
            if num_partitions == 0 {
                return Err(TakeoverRefusal::Promotion(PromotionRefusal::NoPartitions));
            }
            Ok(num_partitions)
        }
        TakeoverTrigger::Disaster {
            is_observer,
            witness_ids,
            witness_reachable,
            num_partitions,
        } => {
            if !is_observer {
                return Err(TakeoverRefusal::Promotion(PromotionRefusal::NotAnObserver));
            }
            let mut i = 0usize;
            while i < witness_ids.len() {
                let reachable = match witness_reachable.get(i) {
                    Some(r) => *r,
                    None => true,
                };
                if reachable {
                    let id = match witness_ids.get(i) {
                        Some(id) => *id,
                        None => 0,
                    };
                    return Err(TakeoverRefusal::Promotion(
                        PromotionRefusal::VoterReachable(id),
                    ));
                }
                i += 1;
            }
            if num_partitions == 0 {
                return Err(TakeoverRefusal::Promotion(PromotionRefusal::NoPartitions));
            }
            Ok(num_partitions)
        }
    }
}

/// The source's handover phase, as recorded (or not) in its `handover.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SourcePhase {
    /// S0: serves writes.
    Serving,
    /// S1: refuses new writes, has stopped ticking, records `F`. Not durable:
    /// a crash returns the source to `Serving`.
    Draining,
    /// S3/S4: durably fenced at `F` for one standby (the commit point). Never
    /// leads again without an explicit operator command (not modelled).
    Fenced,
}

/// What happens to the source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceAction {
    /// The operator starts the go-live (S0 -> S1).
    BeginDrain,
    /// The standby's `applied(F)` arrived: write the fence durably (S1 -> S3).
    Fence,
    /// The go-live timed out before the fence: resume writes (S1 -> S0).
    Abort,
    /// Crash and restart: only the durable fence survives.
    Restart,
}

/// One source transition. A disallowed action leaves the phase unchanged.
pub fn source_step(phase: SourcePhase, action: SourceAction) -> SourcePhase {
    match (phase, action) {
        (SourcePhase::Serving, SourceAction::BeginDrain) => SourcePhase::Draining,
        (SourcePhase::Draining, SourceAction::Fence) => SourcePhase::Fenced,
        (SourcePhase::Draining, SourceAction::Abort) => SourcePhase::Serving,
        (SourcePhase::Fenced, _) => SourcePhase::Fenced,
        (_, SourceAction::Restart) => SourcePhase::Serving,
        (p, _) => p,
    }
}

/// Whether the source may serve (or resume serving without an operator).
pub fn source_may_lead(phase: SourcePhase) -> bool {
    phase != SourcePhase::Fenced
}

/// The standby's handover phase, as recorded in its `handover.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StandbyPhase {
    /// S0/S1: applies the tail.
    Tailing,
    /// S2: applied and fsynced through `F`, replied `applied(F)`.
    Applied,
    /// S3 seen: holds and has durably recorded `fenced(F, this standby)`.
    FenceProof,
    /// S4: wrote `leading(F)`, ticks and accepts writes.
    Leading,
}

/// What happens to the standby.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StandbyAction {
    /// It applied and fsynced through the source's final position `F`.
    ApplyThroughFence,
    /// The source's `fenced(F, this standby)` reply arrived: record it.
    RecordFenceProof,
    /// Try to lead (through [`decide_takeover`]).
    Lead,
    /// It saw the source serve again (aborted go-live): back to tailing.
    SourceResumed,
    /// Crash and restart: every recorded phase survives.
    Restart,
}

/// One standby transition. A disallowed action leaves the phase unchanged.
pub fn standby_step(
    phase: StandbyPhase,
    action: StandbyAction,
    num_partitions: u64,
) -> StandbyPhase {
    match (phase, action) {
        (StandbyPhase::Tailing, StandbyAction::ApplyThroughFence) => StandbyPhase::Applied,
        (StandbyPhase::Applied, StandbyAction::RecordFenceProof) => StandbyPhase::FenceProof,
        (StandbyPhase::Applied, StandbyAction::SourceResumed) => StandbyPhase::Tailing,
        (StandbyPhase::Applied | StandbyPhase::FenceProof, StandbyAction::Lead) => {
            let planned = TakeoverTrigger::Planned {
                fence_proof: phase == StandbyPhase::FenceProof,
                applied_through_fence: true,
                num_partitions,
            };
            match decide_takeover(planned) {
                Ok(_) => StandbyPhase::Leading,
                Err(_) => phase,
            }
        }
        (p, _) => p,
    }
}

/// Whether the standby serves.
pub fn standby_may_lead(phase: StandbyPhase) -> bool {
    phase == StandbyPhase::Leading
}

/// A closed model of one go-live with an unreliable network, shared by the
/// exhaustive test and the Kani harness. Not production code.
#[cfg(any(test, kani))]
pub(crate) mod model {
    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(crate) struct System {
        pub source: SourcePhase,
        pub standby: StandbyPhase,
        /// `Draining` announced to the standby (it may apply through `F`).
        pub drain_msg: bool,
        /// `applied(F)` in flight to the source.
        pub applied_msg: bool,
        /// `fenced(F, standby)` in flight to the standby.
        pub fenced_msg: bool,
    }

    pub(crate) const INITIAL: System = System {
        source: SourcePhase::Serving,
        standby: StandbyPhase::Tailing,
        drain_msg: false,
        applied_msg: false,
        fenced_msg: false,
    };

    /// Number of distinct system steps.
    pub(crate) const STEPS: u8 = 12;

    /// Applies step `k` (0..STEPS). Messages may be lost or arrive late.
    pub(crate) fn step(s: System, k: u8) -> System {
        let mut n = s;
        match k {
            0 => {
                n.source = source_step(s.source, SourceAction::BeginDrain);
                if n.source == SourcePhase::Draining && s.source == SourcePhase::Serving {
                    n.drain_msg = true;
                }
            }
            1 if s.applied_msg => {
                n.applied_msg = false;
                let before = s.source;
                n.source = source_step(s.source, SourceAction::Fence);
                if before == SourcePhase::Draining && n.source == SourcePhase::Fenced {
                    n.fenced_msg = true;
                }
            }
            2 => {
                n.source = source_step(s.source, SourceAction::Abort);
            }
            3 => {
                n.source = source_step(s.source, SourceAction::Restart);
            }
            // A fenced source answers a re-asking standby again.
            4 if s.source == SourcePhase::Fenced => n.fenced_msg = true,
            5 if s.drain_msg => {
                n.drain_msg = false;
                n.standby = standby_step(s.standby, StandbyAction::ApplyThroughFence, 1);
                if n.standby == StandbyPhase::Applied && s.standby == StandbyPhase::Tailing {
                    n.applied_msg = true;
                }
            }
            // The standby re-sends `applied(F)` while it waits.
            6 if s.standby == StandbyPhase::Applied => n.applied_msg = true,
            7 if s.fenced_msg => {
                n.fenced_msg = false;
                n.standby = standby_step(s.standby, StandbyAction::RecordFenceProof, 1);
            }
            8 => n.standby = standby_step(s.standby, StandbyAction::Lead, 1),
            9 if s.source == SourcePhase::Serving => {
                n.standby = standby_step(s.standby, StandbyAction::SourceResumed, 1);
            }
            10 => n.standby = standby_step(s.standby, StandbyAction::Restart, 1),
            // Lose any in-flight message.
            11 => {
                n.drain_msg = false;
                n.applied_msg = false;
                n.fenced_msg = false;
            }
            _ => {}
        }
        n
    }

    /// The inductive invariant: a fence proof (held, in flight or acted on)
    /// exists only once the source is durably fenced. It implies [`safe`].
    pub(crate) fn inv(s: System) -> bool {
        let proof_exists = s.fenced_msg
            || s.standby == StandbyPhase::FenceProof
            || s.standby == StandbyPhase::Leading;
        !proof_exists || s.source == SourcePhase::Fenced
    }

    /// Never two nodes able to lead.
    pub(crate) fn safe(s: System) -> bool {
        !(source_may_lead(s.source) && standby_may_lead(s.standby))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::model::{INITIAL, STEPS, System, inv, safe, step};
    use super::*;
    use crate::observer_promotion::decide_promotion;

    /// `decide_promotion` exactly as it was before #4328, kept as the
    /// equivalence oracle.
    fn legacy_decide_promotion(
        is_observer: bool,
        voter_ids: &[u32],
        voter_reachable: &[bool],
        num_partitions: u64,
    ) -> Result<u64, PromotionRefusal> {
        if !is_observer {
            return Err(PromotionRefusal::NotAnObserver);
        }
        let mut i = 0usize;
        while i < voter_ids.len() {
            let reachable = match voter_reachable.get(i) {
                Some(r) => *r,
                None => true,
            };
            if reachable {
                return Err(PromotionRefusal::VoterReachable(voter_ids[i]));
            }
            i += 1;
        }
        if num_partitions == 0 {
            return Err(PromotionRefusal::NoPartitions);
        }
        Ok(num_partitions)
    }

    /// Equivalence over every input up to the bound: up to 4 witnesses (ids
    /// distinct and repeated), every reachability vector of length 0..=5
    /// (shorter, equal and longer than the witness list), both roles, and
    /// 0..=3 partitions plus `u64::MAX`.
    #[test]
    fn disaster_takeover_equals_legacy_decide_promotion() {
        let id_lists: [&[u32]; 7] = [
            &[],
            &[7],
            &[0, 1],
            &[3, 3],
            &[0, 1, 2],
            &[0, 1, 2, 3],
            &[u32::MAX, 0, 5, 9],
        ];
        let mut checked = 0u32;
        for ids in id_lists {
            for len in 0usize..=5 {
                for mask in 0u32..(1u32 << len) {
                    let reach: Vec<bool> = (0..len).map(|b| mask & (1 << b) != 0).collect();
                    for obs in [false, true] {
                        for n in [0u64, 1, 2, 3, u64::MAX] {
                            let want = legacy_decide_promotion(obs, ids, &reach, n);
                            assert_eq!(decide_promotion(obs, ids, &reach, n), want);
                            let via_kernel = decide_takeover(TakeoverTrigger::Disaster {
                                is_observer: obs,
                                witness_ids: ids,
                                witness_reachable: &reach,
                                num_partitions: n,
                            });
                            assert_eq!(via_kernel, want.map_err(TakeoverRefusal::Promotion));
                            checked += 1;
                        }
                    }
                }
            }
        }
        assert!(checked > 0);
    }

    #[test]
    fn applied_without_fence_proof_stays_non_serving() {
        assert_eq!(
            decide_takeover(TakeoverTrigger::Planned {
                fence_proof: false,
                applied_through_fence: true,
                num_partitions: 1,
            }),
            Err(TakeoverRefusal::NoFenceProof)
        );
        // Lead, restart, lead again: still not serving without the proof.
        let mut p = StandbyPhase::Applied;
        for a in [
            StandbyAction::Lead,
            StandbyAction::Restart,
            StandbyAction::Lead,
        ] {
            p = standby_step(p, a, 1);
            assert!(!standby_may_lead(p));
        }
        assert_eq!(p, StandbyPhase::Applied);
    }

    #[test]
    fn planned_takeover_is_exact() {
        for proof in [false, true] {
            for applied in [false, true] {
                for n in [0u64, 1, 4] {
                    let r = decide_takeover(TakeoverTrigger::Planned {
                        fence_proof: proof,
                        applied_through_fence: applied,
                        num_partitions: n,
                    });
                    assert_eq!(r.is_ok(), proof && applied && n > 0);
                    if let Ok(k) = r {
                        assert_eq!(k, n);
                    }
                }
            }
        }
    }

    #[test]
    fn crash_rules_follow_the_state_table() {
        // Source: draining is not durable, the fence is.
        assert_eq!(
            source_step(SourcePhase::Draining, SourceAction::Restart),
            SourcePhase::Serving
        );
        assert_eq!(
            source_step(SourcePhase::Fenced, SourceAction::Restart),
            SourcePhase::Fenced
        );
        assert_eq!(
            source_step(SourcePhase::Fenced, SourceAction::Abort),
            SourcePhase::Fenced
        );
        // Abort only before the fence; fence only while draining.
        assert_eq!(
            source_step(SourcePhase::Serving, SourceAction::Fence),
            SourcePhase::Serving
        );
        // Standby: recorded phases survive a restart; a proof leads.
        for p in [
            StandbyPhase::Tailing,
            StandbyPhase::Applied,
            StandbyPhase::FenceProof,
            StandbyPhase::Leading,
        ] {
            assert_eq!(standby_step(p, StandbyAction::Restart, 1), p);
        }
        assert_eq!(
            standby_step(StandbyPhase::FenceProof, StandbyAction::Lead, 1),
            StandbyPhase::Leading
        );
        // Tailing never leads.
        assert_eq!(
            standby_step(StandbyPhase::Tailing, StandbyAction::Lead, 1),
            StandbyPhase::Tailing
        );
    }

    /// Exhaustive search of every reachable state of the go-live model
    /// (crashes, restarts, aborts, lost, duplicated and late messages): never
    /// two nodes able to lead, and the handover can complete.
    #[test]
    fn no_reachable_state_has_two_leaders() {
        let mut seen: HashSet<System> = HashSet::new();
        let mut frontier = vec![INITIAL];
        seen.insert(INITIAL);
        let mut handed_over = false;
        while let Some(s) = frontier.pop() {
            assert!(safe(s), "two leaders in {s:?}");
            assert!(inv(s), "invariant broken in {s:?}");
            if s.standby == StandbyPhase::Leading {
                handed_over = true;
            }
            for k in 0..STEPS {
                let n = step(s, k);
                if seen.insert(n) {
                    frontier.push(n);
                }
            }
        }
        assert!(handed_over, "the go-live must be able to complete");
        // Applied with the source still able to lead is reachable, and safe
        // only because applied(F) alone does not lead.
        assert!(
            seen.iter()
                .any(|s| s.standby == StandbyPhase::Applied && source_may_lead(s.source))
        );
    }
}

#[cfg(kani)]
mod proofs {
    use super::model::{INITIAL, STEPS, System, inv, safe, step};
    use super::*;

    fn any_source() -> SourcePhase {
        match kani::any::<u8>() % 3 {
            0 => SourcePhase::Serving,
            1 => SourcePhase::Draining,
            _ => SourcePhase::Fenced,
        }
    }

    fn any_standby() -> StandbyPhase {
        match kani::any::<u8>() % 4 {
            0 => StandbyPhase::Tailing,
            1 => StandbyPhase::Applied,
            2 => StandbyPhase::FenceProof,
            _ => StandbyPhase::Leading,
        }
    }

    /// No reachable state of the go-live model has two nodes able to lead,
    /// over traces of any length (crash and restart of either side, aborts,
    /// lost, re-sent and late messages): the initial state satisfies `inv`,
    /// every step from ANY state satisfying `inv` keeps it, and `inv` implies
    /// `safe`. One symbolic step, no loops.
    #[kani::proof]
    fn takeover_never_two_leaders() {
        assert!(inv(INITIAL));
        let s = System {
            source: any_source(),
            standby: any_standby(),
            drain_msg: kani::any(),
            applied_msg: kani::any(),
            fenced_msg: kani::any(),
        };
        kani::assume(inv(s));
        assert!(safe(s));
        let k: u8 = kani::any();
        kani::assume(k < STEPS);
        let n = step(s, k);
        assert!(inv(n));
        kani::cover!(s.standby == StandbyPhase::FenceProof && n.standby == StandbyPhase::Leading);
        kani::cover!(
            s.standby == StandbyPhase::Applied && n.standby == StandbyPhase::Applied && k == 8
        );
    }
    /// `decide_takeover` is total, and a planned takeover succeeds exactly
    /// with both the fence proof and the applied position.
    #[kani::proof]
    #[kani::unwind(4)]
    fn decide_takeover_planned_needs_fence_proof() {
        let proof: bool = kani::any();
        let applied: bool = kani::any();
        let n: u64 = kani::any();
        let r = decide_takeover(TakeoverTrigger::Planned {
            fence_proof: proof,
            applied_through_fence: applied,
            num_partitions: n,
        });
        assert!(r.is_ok() == (proof && applied && n > 0));
        let ids = [kani::any::<u32>(), kani::any::<u32>()];
        let reach = [kani::any::<bool>()];
        let _ = decide_takeover(TakeoverTrigger::Disaster {
            is_observer: kani::any(),
            witness_ids: &ids,
            witness_reachable: &reach,
            num_partitions: n,
        });
        kani::cover!(applied && !proof);
    }
}
