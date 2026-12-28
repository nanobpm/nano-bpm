//! When an ad-hoc container that hosts an event sub-process may complete, as
//! pure kernels (#4717).
//!
//! This module is the *decision* half; the *gathering* half (children, jobs,
//! incidents, execution paths, halted scopes) stays in
//! `Engine::adhoc_event_host_drained` and `Engine::finalize_adhoc_container`.
//! Keep it dependency-free and in the subset Aeneas extracts (see AGENTS.md,
//! "Write Provable Code"): plain `bool` inputs, no panics, no allocation.

/// What may still drive a container that hosts an event sub-process.
///
/// Every fact but `fulfilled` only ever holds the container open, so a caller
/// may stop gathering once the facts it has (the others `false`) say it waits.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct HostFacts {
    /// The completion condition was met: no further agent turn is needed.
    pub fulfilled: bool,
    /// A tool or an event sub-process is running in the container.
    pub live_child: bool,
    /// The container's own (agent) job is open.
    pub live_agent_job: bool,
    /// The job of one of the container's listeners is open.
    pub live_listener_job: bool,
    /// An active incident is parked on the container.
    pub incident: bool,
    /// An execution path taking part in compensation is unfinished.
    pub open_path: bool,
    /// The scope is frozen by a deferred boundary or a staged teardown.
    pub halted: bool,
}

/// Whether the container has nothing left to do. An open agent job does not
/// count once the completion condition was met: the container completes without
/// another turn, and cancels it. A listener's job always does.
pub fn event_host_drained(f: HostFacts) -> bool {
    let agent_turn_pending = f.live_agent_job && !f.fulfilled;
    !f.live_child
        && !agent_turn_pending
        && !f.live_listener_job
        && !f.incident
        && !f.open_path
        && !f.halted
}

/// Whether a container whose `end` listeners finished closes now. One that
/// completes naturally waits for a tool path or an event sub-process started
/// while they ran, whose end completes it again; a cancelled one never waits.
pub fn closes_after_listeners(
    cancelled: bool,
    open_path: bool,
    live_event_subprocess: bool,
) -> bool {
    cancelled || (!open_path && !live_event_subprocess)
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
