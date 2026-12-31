//! Jobs: job creation, property updates, settlement idempotency and lease validation.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use super::resolve::JobProps;
use super::{Engine, EngineError, Step};
use crate::command::JobAttribution;
use crate::event::Event;
use crate::model::ElementKind;
use crate::state::{self, Key};

impl Engine {
    /// The worker a terminal job event attributes (#963): the replicated
    /// command's stamp when present (authoritative on every replica, including
    /// a "resolved absent" `worker: None`), else the live job's attribution for
    /// an unstamped (legacy / locally-applied) command. The single capture
    /// point for `JobCompleted` / `JobFailed` / `JobErrorThrown`.
    pub(super) fn terminal_worker(
        job: &state::Job,
        attribution: Option<&JobAttribution>,
    ) -> Option<String> {
        match attribution {
            Some(stamp) => stamp
                .worker
                .clone()
                .filter(|w| !w.is_empty() && w != LEASE_DIGEST_WORKER),
            None => job.attribution_worker(),
        }
    }

    /// Mints a fresh job for an already-active service-task element instance.
    /// Used by incident resolution to retry a parked service task: the element
    /// instance is left untouched (it stays active) and a new job is created in
    /// the `Created` (activatable) state so a worker can attempt it again. A
    /// no-op if the element is not (or is no longer) a service task.
    pub(super) fn create_job_for(
        &mut self,
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    ) -> (Vec<Event>, Vec<Step>) {
        match self.element_kind(instance_key, &element_id) {
            Some(ElementKind::ServiceTask {
                job_type, priority, ..
            }) => {
                // The element instance is already active (this is an incident
                // retry), so resolve its FEEL attributes against its own applied
                // scope view (input mappings + ancestors). A failed type/retries
                // expression raises an EXTRACT_VALUE_ERROR incident whose
                // resolution re-attempts this job creation (#1390).
                let job_vars = self.variables_for_element(instance_key, element_instance_key);
                let retries_raw = self.retries_of(instance_key, &element_id);
                let props = self.resolve_job_props(
                    &job_vars,
                    &job_type,
                    retries_raw.as_deref(),
                    priority.as_deref(),
                );
                let JobProps {
                    job_type,
                    retries,
                    priority,
                } = match props {
                    Ok(props) => props,
                    Err(failure) => {
                        let event = self.expression_incident(
                            instance_key,
                            element_instance_key,
                            element_id,
                            failure,
                            Some(state::IoMappingRedrive::JobCreation),
                        );
                        return (vec![event], Vec::new());
                    }
                };
                let job_key = self.mint_key();
                (
                    vec![Event::JobCreated {
                        job_key,
                        instance_key,
                        element_instance_key,
                        element_id,
                        job_type,
                        created_at: self.now,
                        priority,
                        retries,
                        secret_provenance: Vec::new(),
                    }],
                    Vec::new(),
                )
            }
            _ => (Vec::new(), Vec::new()),
        }
    }

    pub(super) fn update_job_properties(
        &mut self,
        log: &mut Vec<Event>,
        job_key: Key,
        retries: Option<i32>,
        timeout: Option<i64>,
        priority: Option<i32>,
        lease_token: Option<&str>,
    ) -> Result<(), EngineError> {
        let job = self
            .state
            .jobs
            .get(&job_key)
            .ok_or(EngineError::JobNotFound { job_key })?;
        // Zeebe parity (#1401): a terminal-settled job is CONSUMED, so updating
        // it is NOT_FOUND — the same rejection as for an unknown key, not the
        // INVALID_STATE of a live-but-parked job.
        if matches!(
            job.state,
            state::JobState::Completed | state::JobState::Canceled
        ) {
            return Err(EngineError::JobNotFound { job_key });
        }
        Self::validate_job_lease(job, lease_token, false)?;
        if retries.is_some_and(|value| value < 1) {
            return Err(EngineError::JobUpdateInvalid {
                job_key,
                reason: "retries must be at least 1".into(),
            });
        }
        if timeout.is_some() && (job.state != state::JobState::Activated || job.deadline.is_none())
        {
            return Err(EngineError::JobUpdateInvalid {
                job_key,
                reason: "timeout requires an active job deadline".into(),
            });
        }
        let instance_key = job.instance_key;
        // `operation_reference: None` here: `emit` derives it from the
        // command's generic reference (#1556).
        if let Some(retries) = retries {
            self.emit(
                log,
                Event::JobRetriesUpdated {
                    job_key,
                    instance_key,
                    retries,
                    operation_reference: None,
                },
            );
        }
        if let Some(timeout) = timeout {
            self.emit(
                log,
                Event::JobTimeoutUpdated {
                    job_key,
                    instance_key,
                    deadline: self.now.saturating_add_signed(timeout),
                    operation_reference: None,
                },
            );
        }
        if let Some(priority) = priority {
            self.emit(
                log,
                Event::JobPriorityUpdated {
                    job_key,
                    instance_key,
                    priority,
                    operation_reference: None,
                },
            );
        }
        Ok(())
    }

    /// Whether a settlement command is a replay of one already recorded for
    /// `job_key` (#1181): the supplied lease token — the per-activation fence,
    /// which doubles as the idempotency key — and the outcome both match a
    /// recorded settlement. A lease-less command never matches (no key).
    ///
    /// The lookup consults two records, both derived from the same replicated
    /// `JobSettlementRecorded` event:
    ///
    /// - the live job's own [`state::Job::settled_tokens`] — never evicted
    ///   while the job lives, so a retryable failure (which leaves the job
    ///   `Created` with its token) stays fenced even after the bounded ledger
    ///   aged the job's entry out;
    /// - the bounded [`state::State::settled_jobs`] ledger — the
    ///   cross-eviction record that outlives the job itself.
    ///
    /// A *different* outcome under a recorded token is NOT a replay: it is
    /// rejected via [`settlement_conflict`](Self::settlement_conflict) before
    /// the ordinary state/fence checks, because the job's post-failure state
    /// (`Created`, token retained) would otherwise let the same activation
    /// settle a second time.
    pub(super) fn is_settlement_replay(
        &self,
        job_key: Key,
        supplied: Option<&str>,
        outcome: state::JobSettlementOutcome,
    ) -> bool {
        let Some(supplied) = supplied.filter(|token| !token.is_empty()) else {
            return false;
        };
        self.known_settlement(job_key, supplied)
            .is_some_and(|s| s.outcome == outcome)
    }

    /// The settlement already recorded for `job_key` under `token`, if any —
    /// from the live job's own fence first, then the bounded ledger.
    pub(super) fn known_settlement(
        &self,
        job_key: Key,
        token: &str,
    ) -> Option<&state::JobSettlement> {
        self.state
            .jobs
            .get(&job_key)
            .and_then(|job| job.settled_tokens.iter().find(|s| s.lease_token == token))
            .or_else(|| {
                self.state
                    .settled_jobs
                    .get(&job_key)
                    .and_then(|known| known.iter().find(|s| s.lease_token == token))
            })
    }

    /// Whether `supplied` matches a settlement already recorded for `job_key`
    /// under a **different** outcome (#1181): the token settles one activation
    /// exactly once, so re-asserting it with another outcome (complete after
    /// fail, error after complete, …) is a conflict, never a replay and never a
    /// second settlement.
    pub(super) fn settlement_conflict(
        &self,
        job_key: Key,
        supplied: Option<&str>,
        outcome: state::JobSettlementOutcome,
    ) -> bool {
        let Some(supplied) = supplied.filter(|token| !token.is_empty()) else {
            return false;
        };
        self.known_settlement(job_key, supplied)
            .is_some_and(|s| s.outcome != outcome)
    }

    /// Journal a leased job's settlement into the replicated settlement ledger
    /// (#1181) just before its terminal event. Lease-less jobs record nothing,
    /// keeping their journal byte-identical.
    pub(super) fn record_settlement(
        &mut self,
        log: &mut Vec<Event>,
        job_key: Key,
        instance_key: Key,
        outcome: state::JobSettlementOutcome,
    ) {
        let Some(lease_token) = self
            .state
            .jobs
            .get(&job_key)
            .and_then(|job| job.lease_token.clone())
            .filter(|token| !token.is_empty())
        else {
            return;
        };
        self.emit(
            log,
            Event::JobSettlementRecorded {
                job_key,
                instance_key,
                outcome,
                lease_token,
            },
        );
    }

    pub(super) fn validate_job_lease(
        job: &state::Job,
        supplied: Option<&str>,
        required: bool,
    ) -> Result<(), EngineError> {
        let Some(stored) = job.lease_token.as_deref().filter(|token| !token.is_empty()) else {
            return Ok(());
        };
        let supplied = supplied.filter(|token| !token.is_empty());
        if supplied.is_none() && !required {
            return Ok(());
        }
        if supplied != Some(stored) {
            return Err(EngineError::JobLeaseMismatch { job_key: job.key });
        }
        Ok(())
    }
}

/// Synthetic worker name stamped on a job whose activation lease was recovered
/// from a soft lease digest by a newly-promoted leader (see
/// [`Engine::recover_lease`]). It marks the lease as "restored from a digest, not
/// held by a live worker connection".
/// Never a durable attribution: [`state::Job::attribution_worker`] filters it.
pub const LEASE_DIGEST_WORKER: &str = "__lease_digest__";
