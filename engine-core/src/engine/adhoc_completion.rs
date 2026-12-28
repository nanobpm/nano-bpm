//! The ad-hoc container completion decisions as pure kernels (#4779): what a
//! drained container does next, and whether a natural completion must wait.
//!
//! This module is the *decision* half; the *gathering* half (reading the
//! container's record, jobs, incidents and the wait's activation) stays in
//! `Engine::adhoc_drained_step` and `Engine::adhoc_waits_for_tools`. Keep it
//! dependency-free and in the subset Aeneas extracts (see AGENTS.md, "Write
//! Provable Code").

/// What a container does once every tool of its turn has drained.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum DrainedStep {
    /// Complete the container.
    Complete,
    /// Re-emit the agent job, so the agent decides the next turn.
    NextTurn,
}

/// The step of a drained container. `declarative`: it has no agent to ask.
/// `marked`: its completion is recorded as due. `end_listener_open`: a live
/// `end` listener job says the same without a mark, but counts only while the
/// completion wait is active (`wait_active`), as the previous release ignores
/// it.
pub(crate) fn drained_step(
    declarative: bool,
    marked: bool,
    wait_active: bool,
    end_listener_open: bool,
) -> DrainedStep {
    if declarative || marked || (wait_active && end_listener_open) {
        DrainedStep::Complete
    } else {
        DrainedStep::NextTurn
    }
}

/// Whether a natural completion must wait for outstanding work. `paths_open`:
/// an execution path is recorded as unfinished, which always holds the
/// container. `tools_active`: a tool runs, consulted only while the completion
/// wait is active (`wait_active`). `blocked_by_incident`: an active incident
/// parks on the container, consulted only when the container tracks its
/// completion (`tracked`).
pub(crate) fn waits_for_tools(
    paths_open: bool,
    wait_active: bool,
    tools_active: bool,
    tracked: bool,
    blocked_by_incident: bool,
) -> bool {
    paths_open || (wait_active && tools_active) || (tracked && blocked_by_incident)
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
