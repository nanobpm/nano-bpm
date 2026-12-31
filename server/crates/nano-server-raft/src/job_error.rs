//! What a thrown BPMN business error records about its job (#4136).
//!
//! The error is readable by whoever may read the process its job ran under, so
//! the process id MUST be the one the job had when the error was applied: a
//! `pa` -> `pb` migration can commit between a read before the proposal and the
//! apply, which would show the error to a reader of the wrong process. So it is
//! read INSIDE the apply of `ThrowJobError`, just before the command settles
//! the job, and returned with the proposal's result
//! ([`crate::raft::ReplicatedItem::job_error`]). The direct (non-Raft) path
//! calls the same [`JobErrorMeta::of`] in its own apply turn.

use nanobpmn_engine_core::{Command, Key, State};
use serde::{Deserialize, Serialize};

/// The job a thrown business error settles, as of the error's apply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobErrorMeta {
    pub job_type: String,
    pub worker: Option<String>,
    /// The BPMN process id the job ran under; `None` when unknown.
    pub process_id: Option<String>,
}

impl JobErrorMeta {
    /// The metadata of job `job_key`, or `None` when `state` has no such job.
    pub fn of(state: &State, job_key: Key) -> Option<Self> {
        let job = state.jobs.get(&job_key)?;
        Some(Self {
            job_type: job.job_type.clone(),
            worker: job.worker.clone(),
            process_id: state
                .instances
                .get(&job.instance_key)
                .map(|i| i.process_id.clone()),
        })
    }

    /// The metadata of the job `command` throws an error from; `None` for
    /// every other command. Call it before `command` is applied to `state`.
    pub fn before(state: &State, command: &Command) -> Option<Self> {
        match command {
            Command::ThrowJobError { job_key, .. } => Self::of(state, *job_key),
            _ => None,
        }
    }
}
