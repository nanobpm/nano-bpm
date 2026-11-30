//! Stranded-completion repair decision as a pure kernel (#2087).
//!
//! The safety net behind the call-activity completion cascade: a token that
//! reaches a plain none end event must be completion-guaranteed, and a
//! call-activity child's completion must release its parent. #2087 observed
//! both halves silently lost (a child parked ACTIVE on its end event, a parent
//! parked forever on its call activity — no job, incident or subscription for
//! anything to act on). The host periodically asks the engine for repair
//! candidates and replays the lost step through a journaled command.
//!
//! The *gathering* half — reading the instance, classifying its tokens'
//! element kinds, looking the parent's call activity and its live children up
//! — stays in `Engine::stranded_completion_repair`. This module only decides.
//! Keep it dependency-free and in the subset Aeneas extracts (AGENTS.md,
//! "Write Provable Code").

/// The lifecycle of the instance under inspection, as the kernel needs it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Lifecycle {
    /// Running (not suspended, not terminating).
    Active,
    /// Completed normally (its terminal record is applied).
    Completed,
    /// Anything else (suspended, terminating, terminated, …): never repaired.
    Other,
}

/// What the collector learned about one instance.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Facts {
    pub lifecycle: Lifecycle,
    /// Active element instances (tokens) of the instance.
    pub tokens: usize,
    /// How many of those tokens sit on a plain none end event.
    pub plain_end_tokens: usize,
    /// The instance owns work that legitimately parks an end event (a job —
    /// e.g. an end-event execution listener — or an open incident).
    pub owns_work: bool,
    /// The instance is a call-activity child whose parent is resident, active
    /// and still holds the calling call-activity token.
    pub parent_call_parked: bool,
    /// Live (active / terminating / suspended) children parked on that same
    /// call-activity token.
    pub live_children_on_call: usize,
    /// The parent's call-activity token itself owns work that legitimately
    /// parks it after the child completed (an open incident — e.g. a failed
    /// output mapping — or a pending job such as an end execution listener).
    pub parent_call_owns_work: bool,
    /// The instance's last journaled step completed a plain root-scope end
    /// event (#2165): with no tokens left, nothing was cut away but the
    /// instance's own completion.
    pub last_step_completed_end: bool,
}

/// The repair to replay, if any.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Repair {
    /// Nothing is stranded.
    None,
    /// Every token sits on a plain end event with nothing pending: complete
    /// them (the ordinary completion sweep then finishes the instance and
    /// releases its parent).
    CompleteEndEvents,
    /// The child completed but its parent's call activity was never released:
    /// release it.
    ReleaseParent,
    /// No tokens are left and the last step completed a plain end event, but
    /// the instance's own completion was lost (#2165): complete it (closing
    /// its subscriptions and releasing its parent).
    CompleteInstance,
}

/// Decides the repair for one instance. Total: no panics, no arithmetic.
pub fn decide(f: Facts) -> Repair {
    match f.lifecycle {
        Lifecycle::Active => {
            if f.owns_work {
                Repair::None
            } else if f.tokens > 0 && f.plain_end_tokens == f.tokens {
                Repair::CompleteEndEvents
            } else if f.tokens == 0 && f.last_step_completed_end {
                Repair::CompleteInstance
            } else {
                Repair::None
            }
        }
        Lifecycle::Completed => {
            if f.parent_call_parked && f.live_children_on_call == 0 && !f.parent_call_owns_work {
                Repair::ReleaseParent
            } else {
                Repair::None
            }
        }
        Lifecycle::Other => Repair::None,
    }
}

#[cfg(kani)]
mod kani_proofs;
#[cfg(test)]
mod tests;
