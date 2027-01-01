//! The ad-hoc container completion decisions as pure kernels: what a drained
//! container does next, whether a natural completion must wait (#4779),
//! when a container that hosts an event sub-process may complete (#4717), how
//! cancelling the remaining instances treats `end` listeners (#4853), when a
//! refused completion records that cancellation (#4768), and what a completion
//! that waits records and which of the container's own jobs it cancels (#4826).
//!
//! This module is the *decision* half; the *gathering* half (reading the
//! container's record, children, jobs, incidents and the wait's activation)
//! stays in the `Engine` methods of `adhoc.rs`. Keep it dependency-free and in
//! the subset Aeneas extracts (see AGENTS.md, "Write Provable Code").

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

/// Whether a container completes only once nothing it started is outstanding,
/// and leaves no job of its own behind: while the completion wait is active
/// (`wait_active`), or because it takes part in compensation (`compensation`).
pub(crate) fn tracks_completion(wait_active: bool, compensation: bool) -> bool {
    wait_active || compensation
}

/// Whether a requested completion goes ahead now. One that cancels the
/// remaining instances (`cancelling`) always does. A natural one waits for an
/// active incident on the container (`blocked_by_incident`), tracked or not,
/// and for outstanding work (`tools_outstanding`, see [`waits_for_tools`]).
pub(crate) fn completes_now(
    cancelling: bool,
    blocked_by_incident: bool,
    tools_outstanding: bool,
) -> bool {
    cancelling || (!blocked_by_incident && !tools_outstanding)
}

/// Whether a natural completion that has to wait records that it is due: once
/// (`marked`: already recorded), and only while the completion wait is active
/// (`wait_active`), as the previous release cannot decode the record.
pub(crate) fn records_deferral(wait_active: bool, marked: bool) -> bool {
    wait_active && !marked
}

/// Whether a job on the container itself is cancelled when the container
/// completes or gets another job. `live`: the job is not terminal; `failed`: it
/// is parked on an incident.
///
/// Every live job is, if the container tracks its completion (`tracked`, see
/// [`tracks_completion`]) or if a cancel-remaining teardown (`cancelling`) may
/// start `end` listeners (`after_cancel`, #4853), which must not run beside
/// the agent job or an earlier listener's. Otherwise, as in the previous
/// release, only such a teardown cancels one, and only a failed job.
pub(crate) fn cancels_container_job(
    tracked: bool,
    cancelling: bool,
    after_cancel: bool,
    live: bool,
    failed: bool,
) -> bool {
    if tracked || (cancelling && after_cancel) {
        live
    } else {
        cancelling && failed
    }
}

/// What may still drive a container that hosts an event sub-process.
///
/// Every fact but `fulfilled` only ever holds the container open, so a caller
/// may stop gathering once the facts it has (the others `false`) say it waits.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) struct HostFacts {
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
    /// Outstanding work holds back any natural completion ([`waits_for_tools`]).
    pub outstanding: bool,
    /// The scope is frozen by a deferred boundary or a staged teardown.
    pub halted: bool,
}

/// Whether the container has nothing left to do. An open agent job does not
/// count once the completion condition was met: the container completes without
/// another turn, and cancels it. A listener's job always does.
pub(crate) fn event_host_drained(f: HostFacts) -> bool {
    let agent_turn_pending = f.live_agent_job && !f.fulfilled;
    !f.live_child
        && !agent_turn_pending
        && !f.live_listener_job
        && !f.incident
        && !f.outstanding
        && !f.halted
}

/// Whether a container whose `end` listeners finished closes now. One that
/// completes naturally waits for a tool ([`waits_for_tools`]) or an event
/// sub-process started while they ran, whose end completes it again; a
/// cancelled one never waits.
pub(crate) fn closes_after_listeners(
    cancelled: bool,
    tools_outstanding: bool,
    live_event_subprocess: bool,
) -> bool {
    cancelled || (!tools_outstanding && !live_event_subprocess)
}

/// Whether a completing container runs its `end` listeners (#4853). `cancelling`:
/// the completion cancels the remaining instances; it then runs them only once
/// that rule is active (`after_cancel`), as the previous release skips them.
/// `has_end_listeners`: the container declares any.
pub(crate) fn runs_end_listeners(
    cancelling: bool,
    after_cancel: bool,
    has_end_listeners: bool,
) -> bool {
    has_end_listeners && (!cancelling || after_cancel)
}

/// Whether a request to cancel the remaining instances leaves a container alone
/// (#4853): its `end` listener's job is open (`end_listener_open`) and nothing
/// is left to cancel, so the listener keeps running. Only once cancelled
/// containers run their `end` listeners (`after_cancel`); the previous release
/// cancels the listener as well.
pub(crate) fn cancel_keeps_end_listener(
    after_cancel: bool,
    end_listener_open: bool,
    tools_active: bool,
    live_event_subprocess: bool,
    blocked_by_incident: bool,
) -> bool {
    after_cancel
        && end_listener_open
        && !tools_active
        && !live_event_subprocess
        && !blocked_by_incident
}

/// Whether a nested container whose result the parent refused (`refused`)
/// records that it cancelled its remaining instances (`cancelling`), so that
/// they do not hold it open once the incident is resolved (#4768). Not after its
/// `end` listeners (`end_listeners_done`): the cancellation is recorded by then.
/// Only while the completion wait is active (`wait_active`), as the previous
/// release keeps the cancelled tools.
pub(crate) fn refusal_records_cancel(
    cancelling: bool,
    refused: bool,
    end_listeners_done: bool,
    wait_active: bool,
) -> bool {
    cancelling && refused && !end_listeners_done && wait_active
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
