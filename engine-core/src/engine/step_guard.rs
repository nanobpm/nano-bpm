//! The queued-step liveness guard as a pure kernel (#2107).
//!
//! This is the *decision* half of [`Engine::step_targets_dead_scope`](super::Engine):
//! whether a queued [`Step`](super::Step) must be dropped because a teardown
//! removed what it targets. The *gathering* half (which keys a step variant
//! targets, the instance/scope/element-instance/owner lookups and the
//! torn-down-scope set) stays in the engine method, which reduces every lookup
//! to the flags below. Among others this decides Zeebe's `ACTIVATE_ELEMENT`
//! guard for a called child process
//! (`ProcessInstanceStateTransitionGuard.hasActiveFlowScopeInstance`): the call
//! activity must still be active and not torn down.
//!
//! Keep this module dependency-free and in the subset Aeneas extracts (see
//! AGENTS.md, "Write Provable Code").

/// A target the step may depend on, reduced to flags by the collector.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Target {
    /// The step variant does not check this target.
    Unchecked,
    /// The target is checked and is still live.
    Live,
    /// The target is checked and teardown removed it (or decided to).
    Dead,
}

/// What the guard needs to decide whether a queued step is stale.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct StepLiveness {
    /// The step's process instance still exists.
    pub instance_present: bool,
    /// The step's process instance is terminated.
    pub instance_terminated: bool,
    /// The activation scope (root scope reduces to [`Target::Unchecked`]).
    pub scope: Target,
    /// The completion/re-drive element instance.
    pub element_instance: Target,
    /// The multi-instance body / ad-hoc container owner.
    pub owner: Target,
}

/// `true` when the queued step must be dropped: the instance is gone or
/// terminated, or any target the step checks is dead.
pub fn step_is_stale(s: StepLiveness) -> bool {
    if !s.instance_present || s.instance_terminated {
        return true;
    }
    s.scope == Target::Dead || s.element_instance == Target::Dead || s.owner == Target::Dead
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
