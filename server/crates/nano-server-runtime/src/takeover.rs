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
    /// leads again without the rollback of section 8 ([`SourceAction::Resume`]).
    Fenced,
}

/// What happens to the source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceAction {
    /// The operator starts the go-live (S0 -> S1).
    BeginDrain,
    /// An `applied(F)` arrived: write the fence durably (S1 -> S3) only when
    /// it acknowledges THIS drain attempt's `F` (`ack_current`). A stale
    /// acknowledgement from an aborted attempt (an older, smaller `F`) never
    /// fences.
    Fence {
        /// The acknowledgement names the current attempt's fence position.
        ack_current: bool,
    },
    /// The go-live timed out before the fence: resume writes (S1 -> S0).
    Abort,
    /// The operator brings the new leader's durable release of the lead: serve
    /// again only when it releases THIS fence (`release_current`). A release
    /// of an earlier handover never lifts a later fence.
    Resume {
        /// The release names the attempt this source is fenced for.
        release_current: bool,
    },
    /// Crash and restart: only the durable fence survives.
    Restart,
}

/// One source transition. A disallowed action leaves the phase unchanged.
pub fn source_step(phase: SourcePhase, action: SourceAction) -> SourcePhase {
    match (phase, action) {
        (SourcePhase::Serving, SourceAction::BeginDrain) => SourcePhase::Draining,
        (SourcePhase::Draining, SourceAction::Fence { ack_current: true }) => SourcePhase::Fenced,
        (SourcePhase::Draining, SourceAction::Abort) => SourcePhase::Serving,
        (
            SourcePhase::Fenced,
            SourceAction::Resume {
                release_current: true,
            },
        ) => SourcePhase::Serving,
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
    /// Section 8: gave the lead back before it wrote anything. Final: this
    /// data directory never leads again.
    RolledBack,
}

/// What happens to the standby.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StandbyAction {
    /// It applied and fsynced through the source's final position `F` (also
    /// from `Applied`, when a new drain attempt announces a later `F`).
    ApplyThroughFence,
    /// The source's `fenced(F, this standby)` reply arrived: record it only
    /// when its `F` is the one this standby applied through (`matches_applied`).
    RecordFenceProof {
        /// The reply's fence position equals the standby's applied position.
        matches_applied: bool,
    },
    /// Try to lead (through [`decide_takeover`]).
    Lead,
    /// The operator rolls back: durably give the lead up, only while the
    /// journal still ends at `F` and no job was handed out (`no_writes`).
    Release {
        /// Nothing was journaled after the fence position, and no soft lock,
        /// which the journal does not show, was given.
        no_writes: bool,
    },
    /// It saw the source serve again (aborted go-live): back to tailing.
    SourceResumed,
    /// Crash and restart (ADR 0074 section 5): before the fence proof the
    /// standby restarts in `Tailing`; the recorded proof and `Leading` survive.
    Restart,
}

/// One standby transition. A disallowed action leaves the phase unchanged.
pub fn standby_step(
    phase: StandbyPhase,
    action: StandbyAction,
    num_partitions: u64,
) -> StandbyPhase {
    match (phase, action) {
        (StandbyPhase::Tailing | StandbyPhase::Applied, StandbyAction::ApplyThroughFence) => {
            StandbyPhase::Applied
        }
        (
            StandbyPhase::Applied,
            StandbyAction::RecordFenceProof {
                matches_applied: true,
            },
        ) => StandbyPhase::FenceProof,
        (StandbyPhase::Applied, StandbyAction::SourceResumed | StandbyAction::Restart) => {
            StandbyPhase::Tailing
        }
        (StandbyPhase::Leading, StandbyAction::Release { no_writes: true }) => {
            StandbyPhase::RolledBack
        }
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

    /// The highest drain attempt modelled (attempts are numbered 1..=MAX;
    /// 0 is "none"). Each attempt has a larger fence position `F`.
    pub(crate) const MAX_ATTEMPT: u8 = 3;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(crate) struct System {
        pub source: SourcePhase,
        pub standby: StandbyPhase,
        /// The source's current (or last) drain attempt; its `F`.
        pub attempt: u8,
        /// The attempt whose `F` the standby applied through (0: none).
        pub applied_at: u8,
        /// `Draining(F of attempt)` announced to the standby (0: none).
        pub drain_msg: u8,
        /// `applied(F of attempt)` in flight to the source (0: none).
        pub applied_msg: u8,
        /// `fenced(F of attempt, standby)` in flight to the standby (0: none).
        pub fenced_msg: u8,
    }

    pub(crate) const INITIAL: System = System {
        source: SourcePhase::Serving,
        standby: StandbyPhase::Tailing,
        attempt: 0,
        applied_at: 0,
        drain_msg: 0,
        applied_msg: 0,
        fenced_msg: 0,
    };

    /// Number of distinct system steps.
    pub(crate) const STEPS: u8 = 15;

    /// Applies step `k` (0..STEPS). Messages may be lost, re-sent or arrive
    /// late, including after the attempt they belong to was aborted.
    pub(crate) fn step(s: System, k: u8) -> System {
        let mut n = s;
        match k {
            0 if s.attempt < MAX_ATTEMPT => {
                n.source = source_step(s.source, SourceAction::BeginDrain);
                if n.source == SourcePhase::Draining && s.source == SourcePhase::Serving {
                    n.attempt = s.attempt.saturating_add(1);
                    n.drain_msg = n.attempt;
                }
            }
            1 if s.applied_msg != 0 => {
                n.applied_msg = 0;
                let before = s.source;
                n.source = source_step(
                    s.source,
                    SourceAction::Fence {
                        ack_current: s.applied_msg == s.attempt,
                    },
                );
                if before == SourcePhase::Draining && n.source == SourcePhase::Fenced {
                    n.fenced_msg = s.attempt;
                }
            }
            2 => n.source = source_step(s.source, SourceAction::Abort),
            3 => n.source = source_step(s.source, SourceAction::Restart),
            // A fenced source answers a re-asking standby again.
            4 if s.source == SourcePhase::Fenced => n.fenced_msg = s.attempt,
            5 if s.drain_msg != 0 => {
                n.drain_msg = 0;
                n.standby = standby_step(s.standby, StandbyAction::ApplyThroughFence, 1);
                if n.standby == StandbyPhase::Applied {
                    n.applied_at = s.drain_msg;
                    n.applied_msg = s.drain_msg;
                }
            }
            // The standby re-sends `applied(F)` while it waits.
            6 if s.standby == StandbyPhase::Applied => n.applied_msg = s.applied_at,
            7 if s.fenced_msg != 0 => {
                n.fenced_msg = 0;
                n.standby = standby_step(
                    s.standby,
                    StandbyAction::RecordFenceProof {
                        matches_applied: s.fenced_msg == s.applied_at,
                    },
                    1,
                );
            }
            8 => n.standby = standby_step(s.standby, StandbyAction::Lead, 1),
            9 if s.source == SourcePhase::Serving => {
                n.standby = standby_step(s.standby, StandbyAction::SourceResumed, 1);
            }
            10 => n.standby = standby_step(s.standby, StandbyAction::Restart, 1),
            // Lose any in-flight message.
            11 => {
                n.drain_msg = 0;
                n.applied_msg = 0;
                n.fenced_msg = 0;
            }
            // A draining or fenced source re-announces its `F`: after a
            // standby restart past the fence, the standby re-applies through
            // `F` and re-asks for the fence proof.
            12 if s.source != SourcePhase::Serving => n.drain_msg = s.attempt,
            13 => {
                n.standby = standby_step(s.standby, StandbyAction::Release { no_writes: true }, 1);
            }
            // The operator carries the release to the source, any time later
            // and any number of times.
            14 if s.standby == StandbyPhase::RolledBack => {
                n.source = source_step(
                    s.source,
                    SourceAction::Resume {
                        release_current: s.applied_at == s.attempt,
                    },
                );
            }
            _ => {}
        }
        if n.standby == StandbyPhase::Tailing {
            n.applied_at = 0;
        }
        n
    }

    /// The inductive invariant. Messages only name attempts that exist, and a
    /// fence proof (in flight, held or acted on) exists only once the source
    /// is durably fenced at the SAME attempt's `F` the standby applied.
    /// It implies [`safe`].
    pub(crate) fn inv(s: System) -> bool {
        if s.attempt > MAX_ATTEMPT
            || s.drain_msg > s.attempt
            || s.applied_msg > s.attempt
            || s.applied_at > s.attempt
        {
            return false;
        }
        let applied = matches!(
            s.standby,
            StandbyPhase::Applied
                | StandbyPhase::FenceProof
                | StandbyPhase::Leading
                | StandbyPhase::RolledBack
        );
        if applied != (s.applied_at != 0) {
            return false;
        }
        // A reply can outlive its fence only past a rollback, which is final.
        if s.fenced_msg != 0
            && s.standby != StandbyPhase::RolledBack
            && !(s.source == SourcePhase::Fenced && s.fenced_msg == s.attempt)
        {
            return false;
        }
        let proof_held = matches!(s.standby, StandbyPhase::FenceProof | StandbyPhase::Leading);
        !proof_held || (s.source == SourcePhase::Fenced && s.applied_at == s.attempt)
    }

    /// Never two nodes able to lead, and a leading standby applied through
    /// the fence the source actually wrote.
    pub(crate) fn safe(s: System) -> bool {
        !(source_may_lead(s.source) && standby_may_lead(s.standby))
            && (!standby_may_lead(s.standby) || s.applied_at == s.attempt)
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
        // Lead, restart, lead again: still not serving without the proof,
        // and the restart before the fence returns to Tailing (ADR 0074 s5).
        let mut p = StandbyPhase::Applied;
        for a in [
            StandbyAction::Lead,
            StandbyAction::Restart,
            StandbyAction::Lead,
        ] {
            p = standby_step(p, a, 1);
            assert!(!standby_may_lead(p));
        }
        assert_eq!(p, StandbyPhase::Tailing);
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
            source_step(
                SourcePhase::Serving,
                SourceAction::Fence { ack_current: true }
            ),
            SourcePhase::Serving
        );
        // A stale acknowledgement never fences.
        assert_eq!(
            source_step(
                SourcePhase::Draining,
                SourceAction::Fence { ack_current: false }
            ),
            SourcePhase::Draining
        );
        assert_eq!(
            standby_step(
                StandbyPhase::Applied,
                StandbyAction::RecordFenceProof {
                    matches_applied: false
                },
                1
            ),
            StandbyPhase::Applied
        );
        // Standby: before the fence proof a restart returns to Tailing
        // (ADR 0074 section 5); the proof and Leading survive.
        assert_eq!(
            standby_step(StandbyPhase::Applied, StandbyAction::Restart, 1),
            StandbyPhase::Tailing
        );
        for p in [
            StandbyPhase::Tailing,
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

    /// Copilot's trace `[0, 5, 2, 0, 1, 7, 8]`: apply at F1, abort, drain
    /// again (F2), then the stale `applied(F1)` arrives. It must not fence,
    /// so the standby never leads on F1.
    #[test]
    fn stale_ack_from_aborted_attempt_never_fences() {
        let mut s = INITIAL;
        for k in [0u8, 5, 2, 0, 1, 7, 8] {
            s = step(s, k);
            assert!(safe(s) && inv(s), "{s:?}");
        }
        assert_eq!(s.source, SourcePhase::Draining);
        assert_ne!(s.standby, StandbyPhase::Leading);
        // Re-applying through F2 then completes the handover.
        for k in [12u8, 5, 1, 7, 8] {
            s = step(s, k);
        }
        assert_eq!(s.standby, StandbyPhase::Leading);
        assert_eq!(s.applied_at, s.attempt);
    }

    /// A standby that crashes after `applied(F)` but before the fence
    /// restarts in Tailing; a re-announce lets the go-live finish.
    #[test]
    fn standby_restart_before_fence_retails() {
        let mut s = INITIAL;
        for k in [0u8, 5, 10] {
            s = step(s, k);
        }
        assert_eq!(s.standby, StandbyPhase::Tailing);
        for k in [11u8, 12, 5, 1, 7, 8] {
            s = step(s, k);
        }
        assert_eq!(s.standby, StandbyPhase::Leading);
    }

    /// Copilot's trace `[0, 5, 1, 10]`: drain, apply, fence, then the standby
    /// restarts before recording the proof. The fenced source re-announces
    /// `F`, so the standby re-applies and the go-live still completes.
    #[test]
    fn standby_restart_after_fence_completes() {
        let mut s = INITIAL;
        for k in [0u8, 5, 1, 10] {
            s = step(s, k);
        }
        assert_eq!(s.source, SourcePhase::Fenced);
        assert_eq!(s.standby, StandbyPhase::Tailing);
        for k in [11u8, 12, 5, 4, 7, 8] {
            s = step(s, k);
        }
        assert_eq!(s.standby, StandbyPhase::Leading);
    }

    /// Section 8: a rollback ends with exactly the source leading, whatever
    /// crashes in between, and an old release never lifts a later fence.
    #[test]
    fn no_write_rollback_returns_the_lead_once() {
        let mut s = INITIAL;
        for k in [0u8, 5, 1, 7, 8, 13] {
            s = step(s, k);
        }
        assert!(!source_may_lead(s.source) && !standby_may_lead(s.standby));
        // Both sides restart between the release and the resume.
        for k in [3u8, 10, 8, 4, 7, 14] {
            s = step(s, k);
            assert!(safe(s) && inv(s), "{s:?}");
        }
        assert_eq!(s.source, SourcePhase::Serving);
        assert_eq!(step(s, 8).standby, StandbyPhase::RolledBack);
        // Fenced again for another attempt: the old release is refused.
        s.source = SourcePhase::Fenced;
        s.attempt = 2;
        assert_eq!(step(s, 14).source, SourcePhase::Fenced);
        // With writes after F there is no rollback.
        assert_eq!(
            standby_step(
                StandbyPhase::Leading,
                StandbyAction::Release { no_writes: false },
                1
            ),
            StandbyPhase::Leading
        );
    }

    /// Liveness over the whole model: from every reachable state whose
    /// source is draining or fenced, some continuation reaches `Leading`. A
    /// state from which the go-live is stuck (no crash window may wedge it)
    /// fails here.
    #[test]
    fn every_draining_or_fenced_state_can_complete() {
        let mut seen: HashSet<System> = HashSet::new();
        let mut frontier = vec![INITIAL];
        seen.insert(INITIAL);
        while let Some(s) = frontier.pop() {
            for k in 0..STEPS {
                let n = step(s, k);
                if seen.insert(n) {
                    frontier.push(n);
                }
            }
        }
        for s0 in seen.iter().copied() {
            // A rolled-back standby is out: another one takes the next go-live.
            if s0.source == SourcePhase::Serving || s0.standby == StandbyPhase::RolledBack {
                continue;
            }
            let mut reach: HashSet<System> = HashSet::new();
            let mut stack = vec![s0];
            reach.insert(s0);
            let mut done = false;
            while let Some(s) = stack.pop() {
                if s.standby == StandbyPhase::Leading {
                    done = true;
                    break;
                }
                for k in 0..STEPS {
                    let n = step(s, k);
                    if reach.insert(n) {
                        stack.push(n);
                    }
                }
            }
            assert!(done, "go-live cannot complete from {s0:?}");
        }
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
        match kani::any::<u8>() % 5 {
            0 => StandbyPhase::Tailing,
            1 => StandbyPhase::Applied,
            2 => StandbyPhase::FenceProof,
            3 => StandbyPhase::Leading,
            _ => StandbyPhase::RolledBack,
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
            attempt: kani::any(),
            applied_at: kani::any(),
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
        kani::cover!(
            k == 14 && n.source == SourcePhase::Serving && s.source == SourcePhase::Fenced
        );
        kani::cover!(k == 1 && s.applied_msg != 0 && s.applied_msg != s.attempt);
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
