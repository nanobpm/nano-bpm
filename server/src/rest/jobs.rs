//! Job REST handlers (`/v2/jobs/...`): activation, completion, failure,
//! error throw, update, batch update and the job statistics endpoints, with
//! their job-only helpers. Moved verbatim out of `main.rs` (#3380, ADR 0064);
//! the only change is `pub(crate)` on each method so `main.rs` and the
//! generated `stub_impls` can still call them. `searchJobs` lives in
//! `search/jobs.rs`.

use nano_server_runtime::activation::activate_across;
use nanobpmn_engine_core::{ActivationHold, ActivationIdentity};

use crate::*;

/// The property changes of one job update; an absent one keeps its value.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct JobChanges {
    pub(crate) retries: Option<i32>,
    pub(crate) timeout: Option<i64>,
    /// Any 32-bit integer (#4663).
    pub(crate) priority: Option<i32>,
}

/// The refusal of a priority update some member would ignore (#4663).
fn job_priority_unavailable() -> (u16, String) {
    (
        503,
        "job priority updates unavailable: a peer does not support them yet \
         (rolling upgrade in progress) or is unreachable"
            .to_string(),
    )
}

impl ServerImpl {
    pub(crate) async fn complete_job_impl(
        &self,
        path_params: &models::CompleteJobPathParams,
        body: &Option<models::JobCompletionRequest>,
    ) -> Result<apis::job::CompleteJobResponse, ()> {
        use apis::job::CompleteJobResponse as Resp;
        let lease_token = match body.as_ref().map(|body| {
            reconcile_lease_token(
                optional_lease_token(&body.job_lease_token),
                optional_lease_token(&body.lease_token),
            )
        }) {
            None | Some(Ok(None)) => None,
            Some(Ok(token)) => token,
            Some(Err(ConflictingLeaseTokens)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid data",
                    400,
                    CONFLICTING_LEASE_TOKENS_DETAIL.to_string(),
                )));
            }
        };

        let job_key: u64 = match path_params.job_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheJobWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("Job key '{}' is not a valid key.", path_params.job_key),
                )));
            }
        };

        // Variables the worker returns are merged into the instance, so they can
        // drive downstream gateway routing.
        let variables = body
            .as_ref()
            .and_then(|b| b.variables.as_ref())
            .and_then(|v| match v {
                types::Nullable::Present(map) => Some(from_object_map(map)),
                types::Nullable::Null => None,
            })
            .unwrap_or_default();

        // Optional agentic ad-hoc sub-process result (Camunda `JobResult`).
        // `None` for ordinary completions, keeping that path byte-unchanged.
        let adhoc_result = adhoc_result_from_completion(body);

        // Optional user-task-listener result (Camunda `JobResult` for user-task
        // jobs): a denial and/or corrections. `None` for ordinary completions.
        let task_result = match task_result_from_completion(body) {
            Ok(r) => r,
            Err(detail) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid data",
                    400,
                    detail,
                )));
            }
        };

        // Engine parity (`EngineError::TaskListenerJobWithVariables`): a
        // task-listener result cannot carry variables. Reject at the boundary
        // rather than silently dropping them (the command constructor forces an
        // empty map). Runs before routing so the forwarded/peer path is covered
        // too.
        if let Some((_, detail)) = reject_task_result_with_variables(&task_result, &variables) {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                "Invalid data",
                400,
                detail,
            )));
        }

        // Camunda 8.10: an optional business id assigned to the job's root
        // instance as part of the completion (length validated by the model).
        let business_id = body
            .as_ref()
            .and_then(|b| b.business_id.clone())
            .and_then(|v| match v {
                types::Nullable::Present(id) => Some(id),
                types::Nullable::Null => None,
            });

        // Cluster: if a peer owns the job's partition, forward over the command
        // stream and map its answer back (single-node always owns every key).
        if let Some(node) = self.route_by_leader(job_key) {
            let wire = body
                .as_ref()
                .and_then(|b| b.variables.as_ref())
                .and_then(|v| match v {
                    types::Nullable::Present(map) => wire_variables(Some(map)),
                    types::Nullable::Null => None,
                });
            return Ok(self
                .forward_complete_job(
                    node,
                    job_key,
                    JobCompletion {
                        lease_token,
                        variables: wire,
                        adhoc_result,
                        task_result,
                        business_id,
                    },
                )
                .await);
        }

        let command = completion_command(
            job_key,
            variables,
            adhoc_result,
            task_result,
            lease_token,
            business_id,
        );
        if self.raft_replicated() {
            let metadata = self.job_worker_metadata(job_key).await;
            // Settlement accounting + long-poll wake run once the write is
            // durable, even after a 503 reply timeout (#3270).
            let server = self.clone();
            let on_durable: JobEffects = Box::new(move |events: &[Event], _| {
                if settles_a_job(events) {
                    server.note_job_completion("rest");
                    if let Some((job_type, worker)) = metadata {
                        server
                            .job_statistics
                            .record_completed(job_type, worker, now_millis());
                    }
                }
                server.signal_jobs_available();
            });
            // REST complete is not the stream CompleteJob path: do not record the
            // stream-completion diagnostic (`record_stream_outcome = false`). #1306.
            return Ok(
                match self
                    .propose_job_command_bounded(job_key, command, false, None, Some(on_durable))
                    .await
                {
                    Ok((_, commit)) => {
                        // A success reply must imply a journaled event (#3189).
                        if let Err(problem) = await_job_command_durable(commit).await {
                            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem));
                        }
                        Resp::Status204_TheJobWasCompletedSuccessfully
                    }
                    Err((404, detail)) => Resp::Status404_TheJobWithTheGivenKeyWasNotFound(
                        rejection(ProblemKind::NotFound, detail),
                    ),
                    Err((409, detail)) => {
                        Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                            ProblemKind::InvalidState,
                            detail,
                        ))
                    }
                    Err((400, detail)) => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        detail,
                    )),
                    // Preserve the retryable 503 (handoff pause / leadership race)
                    // per spec/jobs.yaml; only genuinely untyped errors fall to 500.
                    Err((503, detail)) => Resp::Status503_TheServiceIsCurrentlyUnavailable(
                        rejection(ProblemKind::Unavailable, detail),
                    ),
                    Err((status, detail)) => {
                        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                            engine_forbidden::or_forbidden(status, detail, |d| {
                                problem("Job completion failed", 500, d)
                            }),
                        )
                    }
                },
            );
        }
        // The actor round-trip is bounded (#3438): a stalled engine actor
        // answers the retryable 503, while the detached owner keeps the apply,
        // its durability-gated routing and its effects.
        let server = self.clone();
        let result = match self
            .apply_job_command_direct_bounded(
                job_key,
                command,
                None,
                move |engine| {
                    // Capture the job's type/worker authoritatively from engine state
                    // *before* the completion drops the activation, so the
                    // job-statistics attribution is race-free (the read model is
                    // eventually consistent and may lag).
                    engine
                        .state()
                        .jobs
                        .get(&job_key)
                        .map(|j| (Some(j.job_type.clone()), j.worker.clone()))
                },
                move |engine_meta, result| {
                    let completed_meta = engine_meta.unwrap_or((None, None));
                    result.map(|(events, commit)| {
                        // Completing a job may advance the token into an
                        // off-partition message catch: route the resulting
                        // subscription open/correlate. Routing is gated on
                        // durability by its own detached task (#3270): a write
                        // that turns durable after the 503 deadline still
                        // routes (an idempotent retry emits no events, so it
                        // could not). The completion request carries no
                        // `operationReference` in the synced spec.
                        let (commit, _routing) = server.route_after_durable(&events, commit, None);
                        // Accounting and long-poll wake ride on the writer's
                        // ack, so a write durable only after the 503 deadline
                        // still settles (#3270).
                        let applied = Arc::clone(&events);
                        let commit = run_after_durable(commit, move || {
                            let events = applied;
                            // An idempotent settlement replay (#1181) settles
                            // nothing: it is answered 204 but not counted twice.
                            if settles_a_job(&events) {
                                // Record REST job completion (drain-side; also feeds the drain guard).
                                server.note_job_completion("rest");
                                // Job-statistics (epic #903 / #907): a completed job, attributed
                                // to the worker that held it (captured before the command dropped it).
                                server.job_statistics.record_completed(
                                    completed_meta
                                        .0
                                        .unwrap_or_else(|| job_completed_type_from_events(&events)),
                                    completed_meta.1,
                                    now_millis(),
                                );
                            }
                            server.observe_job_sojourn(&events, now_millis());
                            server.record_adhoc_events(&events);
                            // Completing a job may advance the token onto a following service
                            // task, creating a new activatable job: wake any long-pollers.
                            server.signal_jobs_available();
                        });
                        (events, commit)
                    })
                },
            )
            .await
        {
            Ok(result) => result,
            Err(detail) => {
                return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail.to_string(),
                )));
            }
        };
        match result {
            Ok((_events, commit)) => {
                // REST API: await durability before replying. A `204` must imply
                // a journaled event (#3189): a write whose writer vanished
                // unacknowledged is a retryable 503, never a success. (The
                // stream path, `falcon::job_command_reply`, holds the same rule.)
                if let Err(problem) = await_job_command_durable(commit).await {
                    return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem));
                }
                Ok(Resp::Status204_TheJobWasCompletedSuccessfully)
            }
            Err(EngineError::JobNotFound { job_key }) => {
                Ok(Resp::Status404_TheJobWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No job with key {job_key}."),
                )))
            }
            Err(EngineError::JobNotActive { job_key }) => Ok(
                Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                    ProblemKind::InvalidState,
                    format!("Job {job_key} is not active and cannot be completed."),
                )),
            ),
            Err(
                EngineError::JobNotActivated { job_key }
                | EngineError::JobLeaseMismatch { job_key },
            ) => Ok(
                Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                    ProblemKind::InvalidState,
                    format!("Job {job_key} has not been activated and cannot be completed."),
                )),
            ),
            Err(EngineError::AdHocUnknownElement {
                instance_key,
                element_id,
            }) => Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!(
                    "Ad-hoc sub-process in instance {instance_key} has no activatable element with id '{element_id}'."
                ),
            ))),
            Err(EngineError::AdHocActivateWithCompletion { job_key }) => {
                Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    format!(
                        "Ad-hoc agent job {job_key} cannot both assert the completion condition is fulfilled and activate elements."
                    ),
                )))
            }
            Err(e) => Ok(match business_id_rejection_status(&e) {
                Some(400) => Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid business id",
                    400,
                    e.to_string(),
                )),
                Some(_) => Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(
                    rejection(ProblemKind::InvalidState, e.to_string()),
                ),
                None => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    engine_problem(&e, "Internal error"),
                ),
            }),
        }
    }

    pub(crate) async fn fail_job_impl(
        &self,
        path_params: &models::FailJobPathParams,
        body: &Option<models::JobFailRequest>,
    ) -> Result<apis::job::FailJobResponse, ()> {
        use apis::job::FailJobResponse as Resp;
        let lease_token = match body.as_ref().map(|body| {
            reconcile_lease_token(
                optional_lease_token(&body.job_lease_token),
                optional_lease_token(&body.lease_token),
            )
        }) {
            None | Some(Ok(None)) => None,
            Some(Ok(token)) => token,
            Some(Err(ConflictingLeaseTokens)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid data",
                    400,
                    CONFLICTING_LEASE_TOKENS_DETAIL.to_string(),
                )));
            }
        };

        let job_key: u64 = match path_params.job_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheJobWithTheGivenJobKeyIsNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!("Job key '{}' is not a valid key.", path_params.job_key),
                    ),
                ));
            }
        };

        let retries = body.as_ref().and_then(|b| b.retries).unwrap_or(0);
        let error_message = body
            .as_ref()
            .and_then(|b| b.error_message.clone())
            .unwrap_or_default();
        // Camunda 8 v2 `retryBackOff` (#933): absent = 0 (retryable now);
        // negatives are clamped to 0 by `Command::fail_job_with_backoff`.
        let retry_back_off = body.as_ref().and_then(|b| b.retry_back_off).unwrap_or(0);
        // Camunda `JobFailRequest.variables` (#2614): instantiated at the local
        // scope of the job's element instance. Empty for a bare failure.
        let body_variables = body.as_ref().and_then(|b| b.variables.as_ref());
        let variables = body_variables.map(from_object_map).unwrap_or_default();
        // A failure payload nested past the stored-depth bound is invalid input
        // on every path (direct, Raft, peer-forward): refuse it with a 400
        // here, before routing, so no path maps the engine's refusal to a 500
        // (#2614 review; same pre-check as signal broadcast, #2390).
        if Command::fail_job_with_variables(job_key, retries, String::new(), 0, variables.clone())
            .payload_value_too_deep()
        {
            let e = EngineError::ValueTooDeep {
                max: nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH,
            };
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                e.to_string(),
            )));
        }

        if let Err((_, detail)) = self
            .fail_job_variables_cluster_ready(!variables.is_empty())
            .await
        {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                detail,
            )));
        }

        if let Some(node) = self.route_by_leader(job_key) {
            return Ok(self
                .forward_fail_job(
                    node,
                    job_key,
                    lease_token,
                    retries,
                    error_message,
                    retry_back_off,
                    wire_variables(body_variables),
                )
                .await);
        }
        if self.raft_replicated() {
            let metadata = self.job_worker_metadata(job_key).await;
            // Settlement accounting + long-poll wakes run once the write is
            // durable, even after a 503 reply timeout (#3270).
            let server = self.clone();
            let on_durable: JobEffects = Box::new(move |events: &[Event], _| {
                if settles_a_job(events) {
                    server.note_job_completion("rest");
                    if let Some((job_type, worker)) = metadata {
                        server
                            .job_statistics
                            .record_failed(job_type, worker, now_millis());
                    }
                }
                server.signal_jobs_available();
                for delay in backoff_wake_delays_remaining(events, now_millis()) {
                    server.signal_jobs_available_in(delay);
                }
            });
            let command = job_command_with_lease(
                Command::fail_job_with_variables(
                    job_key,
                    retries,
                    error_message,
                    retry_back_off,
                    variables,
                ),
                lease_token,
            );
            // REST fail is not the stream CompleteJob path (`record_stream_outcome = false`). #1306.
            return Ok(
                match self
                    .propose_job_command_bounded(job_key, command, false, None, Some(on_durable))
                    .await
                {
                    Ok((_, commit)) => {
                        // A success reply must imply a journaled event (#3189).
                        if let Err(problem) = await_job_command_durable(commit).await {
                            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem));
                        }
                        Resp::Status204_TheJobIsFailed
                    }
                    Err((404, detail)) => Resp::Status404_TheJobWithTheGivenJobKeyIsNotFound(
                        rejection(ProblemKind::NotFound, detail),
                    ),
                    Err((409, detail)) => Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongState(
                        rejection(ProblemKind::InvalidState, detail),
                    ),
                    // Preserve the retryable 503 (handoff pause / leadership race)
                    // per spec/jobs.yaml; only genuinely untyped errors fall to 500.
                    Err((503, detail)) => Resp::Status503_TheServiceIsCurrentlyUnavailable(
                        rejection(ProblemKind::Unavailable, detail),
                    ),
                    Err((status, detail)) => {
                        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                            engine_forbidden::or_forbidden(status, detail, |d| {
                                problem("Job failure failed", 500, d)
                            }),
                        )
                    }
                },
            );
        }

        // The actor round-trip is bounded (#3438): a stalled engine actor
        // answers the retryable 503, while the detached owner keeps the apply
        // and its effects.
        let server = self.clone();
        let result = match self
            .apply_job_command_direct_bounded(
                job_key,
                job_command_with_lease(
                    Command::fail_job_with_variables(
                        job_key,
                        retries,
                        error_message,
                        retry_back_off,
                        variables,
                    ),
                    lease_token,
                ),
                None,
                move |engine| {
                    engine
                        .state()
                        .jobs
                        .get(&job_key)
                        .map(|j| (Some(j.job_type.clone()), j.worker.clone()))
                },
                move |engine_meta, result| {
                    let failed_meta = engine_meta.unwrap_or((None, None));
                    result.map(|(events, commit)| {
                        let applied = Arc::clone(&events);
                        let commit = run_after_durable(commit, move || {
                            let events = applied;
                            // An idempotent settlement replay (#1181) settles nothing.
                            let settled = settles_a_job(&events);
                            // Record REST job completion (fail also completes the job
                            // lifecycle; drain-side, so it feeds the drain guard too).
                            if settled {
                                server.note_job_completion("rest");
                            }
                            // Job-statistics (epic #903 / #907): a failed job, attributed to
                            // the worker that held it (captured before the command dropped it).
                            if let Some(job_type) = failed_meta.0.filter(|_| settled) {
                                server.job_statistics.record_failed(
                                    job_type,
                                    failed_meta.1,
                                    now_millis(),
                                );
                            }
                            // Failing with retries left returns the job to the activatable
                            // pool, so wake any long-pollers — again once a `retryBackOff`
                            // has elapsed (#933).
                            server.signal_jobs_available();
                            for delay in backoff_wake_delays_remaining(&events, now_millis()) {
                                server.signal_jobs_available_in(delay);
                            }
                        });
                        (events, commit)
                    })
                },
            )
            .await
        {
            Ok(result) => result,
            Err(detail) => {
                return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail.to_string(),
                )));
            }
        };
        match result {
            Ok((_events, commit)) => {
                // A success reply must imply a journaled event (#3189).
                if let Err(problem) = await_job_command_durable(commit).await {
                    return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem));
                }
                Ok(Resp::Status204_TheJobIsFailed)
            }
            Err(EngineError::JobNotFound { job_key }) => {
                Ok(Resp::Status404_TheJobWithTheGivenJobKeyIsNotFound(
                    rejection(ProblemKind::NotFound, format!("No job with key {job_key}.")),
                ))
            }
            Err(EngineError::JobNotActive { job_key }) => Ok(
                Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongState(rejection(
                    ProblemKind::InvalidState,
                    format!("Job {job_key} cannot be failed in its current state."),
                )),
            ),
            Err(
                EngineError::JobNotActivated { job_key }
                | EngineError::JobLeaseMismatch { job_key },
            ) => Ok(Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongState(
                rejection(
                    ProblemKind::InvalidState,
                    format!("Job {job_key} has not been activated and cannot be failed."),
                ),
            )),
            Err(e) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(engine_problem(
                    &e,
                    "Internal error",
                )),
            ),
        }
    }

    pub(crate) async fn throw_job_error_impl(
        &self,
        path_params: &models::ThrowJobErrorPathParams,
        body: &models::JobErrorRequest,
    ) -> Result<apis::job::ThrowJobErrorResponse, ()> {
        use apis::job::ThrowJobErrorResponse as Resp;
        let lease_token = match reconcile_lease_token(
            optional_lease_token(&body.job_lease_token),
            optional_lease_token(&body.lease_token),
        ) {
            Ok(token) => token,
            Err(ConflictingLeaseTokens) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid data",
                    400,
                    CONFLICTING_LEASE_TOKENS_DETAIL.to_string(),
                )));
            }
        };

        let job_key: u64 = match path_params.job_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheJobWithTheGivenKeyWasNotFoundOrIsNotActivated(rejection(
                        ProblemKind::NotFound,
                        format!("Job key '{}' is not a valid key.", path_params.job_key),
                    )),
                );
            }
        };

        let error_message = match body.error_message.as_ref() {
            Some(types::Nullable::Present(msg)) => msg.clone(),
            _ => String::new(),
        };
        let body_error_code = body.error_code.clone();

        // Variables instantiated at the local scope of the error catch event
        // (Camunda `JobErrorRequest.variables`). Empty for the common bare
        // error-throw, keeping that path unchanged.
        let variables = match body.variables.as_ref() {
            Some(types::Nullable::Present(map)) => from_object_map(map),
            _ => std::collections::BTreeMap::new(),
        };

        if let Some(node) = self.route_by_leader(job_key) {
            let wire = match body.variables.as_ref() {
                Some(types::Nullable::Present(map)) => wire_variables(Some(map)),
                _ => None,
            };
            return Ok(self
                .forward_throw_error(
                    node,
                    job_key,
                    lease_token,
                    body_error_code,
                    error_message,
                    wire,
                )
                .await);
        }

        let stat_error_code = body_error_code.clone();
        let stat_error_message = error_message.clone();
        if self.raft_replicated() {
            // Settlement accounting + long-poll wake run once the write is
            // durable, even after a 503 reply timeout (#3270).
            let server = self.clone();
            let on_durable: JobEffects = Box::new(move |events: &[Event], job_error| {
                if settles_a_job(events) {
                    server.note_job_completion("rest");
                    // Read by the apply itself, so a migration committed
                    // meanwhile cannot misattribute the error (#4136).
                    if let Some(meta) = job_error {
                        server.job_statistics.record_error(
                            meta,
                            stat_error_code,
                            stat_error_message,
                            now_millis(),
                        );
                    }
                }
                server.signal_jobs_available();
            });
            let command = job_command_with_lease(
                Command::throw_job_error_with(job_key, body_error_code, error_message, variables),
                lease_token,
            );
            // REST throw-error is not the stream CompleteJob path (`record_stream_outcome = false`). #1306.
            return Ok(
                match self
                    .propose_job_command_bounded(job_key, command, false, None, Some(on_durable))
                    .await
                {
                    Ok((_, commit)) => {
                        // A success reply must imply a journaled event (#3189).
                        if let Err(problem) = await_job_command_durable(commit).await {
                            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem));
                        }
                        Resp::Status204_AnErrorIsThrownForTheJob
                    }
                    Err((404, detail)) => {
                        Resp::Status404_TheJobWithTheGivenKeyWasNotFoundOrIsNotActivated(rejection(
                            ProblemKind::NotFound,
                            detail,
                        ))
                    }
                    Err((409, detail)) => {
                        Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                            ProblemKind::InvalidState,
                            detail,
                        ))
                    }
                    // Preserve the retryable 503 (handoff pause / leadership race)
                    // per spec/jobs.yaml; only genuinely untyped errors fall to 500.
                    Err((503, detail)) => Resp::Status503_TheServiceIsCurrentlyUnavailable(
                        rejection(ProblemKind::Unavailable, detail),
                    ),
                    Err((status, detail)) => {
                        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                            engine_forbidden::or_forbidden(status, detail, |d| {
                                problem("Job error failed", 500, d)
                            }),
                        )
                    }
                },
            );
        }
        // The actor round-trip is bounded (#3438): a stalled engine actor
        // answers the retryable 503, while the detached owner keeps the apply
        // and its effects.
        let server = self.clone();
        let result = match self
            .apply_job_command_direct_bounded(
                job_key,
                job_command_with_lease(
                    Command::throw_job_error_with(
                        job_key,
                        body_error_code,
                        error_message,
                        variables,
                    ),
                    lease_token,
                ),
                None,
                move |engine| JobErrorMeta::of(engine.state(), job_key),
                move |engine_meta, result| {
                    result.map(|(events, commit)| {
                        let applied = Arc::clone(&events);
                        let commit = run_after_durable(commit, move || {
                            let events = applied;
                            // Job-statistics (epic #903 / #907): a thrown BPMN business
                            // error, feeding `/v2/jobs/statistics/errors`, attributed to the
                            // worker that held the job (captured before the command dropped
                            // it). An idempotent settlement replay (#1181) settles nothing.
                            if let Some(meta) = engine_meta.filter(|_| settles_a_job(&events)) {
                                server.job_statistics.record_error(
                                    meta,
                                    stat_error_code,
                                    stat_error_message,
                                    now_millis(),
                                );
                            }
                            // A caught error can route the token onto a following service
                            // task, creating a new activatable job: wake any long-pollers.
                            server.signal_jobs_available();
                        });
                        (events, commit)
                    })
                },
            )
            .await
        {
            Ok(result) => result,
            Err(detail) => {
                return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail.to_string(),
                )));
            }
        };
        match result {
            Ok((_events, commit)) => {
                // A success reply must imply a journaled event (#3189).
                if let Err(problem) = await_job_command_durable(commit).await {
                    return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem));
                }
                Ok(Resp::Status204_AnErrorIsThrownForTheJob)
            }
            Err(EngineError::JobNotFound { job_key }) => Ok(
                Resp::Status404_TheJobWithTheGivenKeyWasNotFoundOrIsNotActivated(rejection(
                    ProblemKind::NotFound,
                    format!("No job with key {job_key}."),
                )),
            ),
            Err(
                e @ (EngineError::JobLeaseMismatch { .. }
                | EngineError::JobKindCannotThrowError { .. }),
            ) => Ok(
                Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                    ProblemKind::InvalidState,
                    e.to_string(),
                )),
            ),
            Err(EngineError::JobNotActivated { job_key }) => Ok(
                Resp::Status404_TheJobWithTheGivenKeyWasNotFoundOrIsNotActivated(rejection(
                    ProblemKind::NotFound,
                    format!("Job {job_key} has not been activated and cannot throw an error."),
                )),
            ),
            Err(EngineError::JobNotActive { job_key }) => Ok(
                Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                    ProblemKind::InvalidState,
                    format!("Job {job_key} is not active and cannot throw an error."),
                )),
            ),
            Err(e) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(engine_problem(
                    &e,
                    "Internal error",
                )),
            ),
        }
    }

    // --- Job-statistics & batch-update (epic #903, sub-issue #907) ------------
    //
    // These aggregate over the job/read-model state like the other `search_*`
    // handlers: `created` counts come from the read model's `jobs.created_at_ms`
    // column, while `completed`/`failed`/thrown-error counts come from the
    // append-only `JobStatisticsState` log recorded at the lifecycle handlers
    // (the read model discards a job's worker on completion, so those metrics
    // can't be derived from it).

    /// The `created` aggregates of the jobs created within `[from_ms, to_ms]`
    /// whose type is `job_type` (any when `None`), grouped as `grouping` says
    /// (#3949): SQL aggregates on a blocking worker, never a row visit, so no
    /// row budget applies. Empty for a caller who may not read job metrics
    /// (#4136). The outer `Err(())` only if the worker failed.
    async fn created_job_stats(
        &self,
        from_ms: u64,
        to_ms: u64,
        job_type: Option<String>,
        grouping: nanobpmn_read_model::query::resources::jobs::CreatedJobGrouping,
    ) -> Result<
        Result<
            Vec<nanobpmn_read_model::query::resources::jobs::CreatedJobAgg>,
            models::ProblemDetail,
        >,
        (),
    > {
        if !self.job_metrics_readable().await {
            return Ok(Ok(Vec::new()));
        }
        self.run_bulk_job_read(move |server| {
            server
                .created_job_aggregates(from_ms, to_ms, job_type.as_deref(), grouping)
                .map_err(|e| problem("Job statistics read failed", 500, e.to_string()))
        })
        .await
    }

    pub(crate) async fn update_jobs_batch_operation_impl(
        &self,
        body: &models::JobBatchUpdateRequest,
    ) -> Result<apis::job::UpdateJobsBatchOperationResponse, ()> {
        use apis::job::UpdateJobsBatchOperationResponse as Resp;

        let changeset = &body.changeset;
        let priority = match changeset.priority.as_ref() {
            Some(types::Nullable::Present(p)) => Some(*p),
            _ => None,
        };
        let retries = match changeset.retries.as_ref() {
            Some(types::Nullable::Present(r)) => Some(*r),
            _ => None,
        };
        let timeout = match changeset.timeout.as_ref() {
            Some(types::Nullable::Present(t)) => Some(*t),
            _ => None,
        };

        if priority.is_none() && retries.is_none() && timeout.is_none() {
            return Ok(Resp::Status400_TheJobBatchUpdateOperationFailed(problem(
                "Invalid changeset",
                400,
                "The changeset must set at least one of `priority`, `retries` or `timeout`."
                    .to_string(),
            )));
        }
        // The upstream `JobChangeset` types retries/timeout as signed integers,
        // so a negative value reaches the handler and must be rejected here.
        if let Some(r) = retries
            && r < 0
        {
            return Ok(Resp::Status400_TheJobBatchUpdateOperationFailed(problem(
                "Invalid retries",
                400,
                format!("Job retries must not be negative, got {r}."),
            )));
        }
        if let Some(t) = timeout
            && t < 0
        {
            return Ok(Resp::Status400_TheJobBatchUpdateOperationFailed(problem(
                "Invalid timeout",
                400,
                format!("Job timeout must not be negative, got {t}."),
            )));
        }

        // The filter selects which jobs are MUTATED, so it fails closed: an
        // empty filter (the spec requires at least one dimension) or a
        // dimension `job_matches_filter` does not evaluate is a 400, never a
        // silently widened selection that updates jobs the caller excluded.
        if let Err(detail) = validate_job_batch_filter(&body.filter) {
            return Ok(Resp::Status400_TheJobBatchUpdateOperationFailed(problem(
                "Invalid filter",
                400,
                detail,
            )));
        }

        // Execute the batch (#1863): every job the filter matches (the same
        // algebra as `POST /v2/jobs/search`) gets the changeset applied through
        // the single-job `update_job_core`, via the shared batch seam, with the
        // request's `operationReference` stamped on every per-item record.
        let op_type = models::BatchOperationTypeEnum::UpdateJob;
        // A bounded, filter-compiled read (#3949 A): the filter's pushdown
        // (the same compilation `POST /v2/jobs/search` uses) narrows in SQL,
        // and `job_matches_filter` decides whatever stays residual.
        let filter = body.filter.clone();
        let read = self
            .run_bulk_job_read(move |server| {
                let mut jobs: Vec<BatchItem> = Vec::new();
                if let Some(pushdown) = crate::search::jobs::job_pushdown(&filter) {
                    let matches = |job: &readstore::JobRow| job_matches_filter(&filter, job);
                    server.for_each_matching_job(
                        pushdown.predicates,
                        pushdown.exact,
                        &matches,
                        &mut |job| {
                            jobs.push(BatchItem {
                                item_key: job.key,
                                process_instance_key: Some(job.instance_key),
                            })
                        },
                    )?;
                }
                Ok(jobs)
            })
            .await?;
        let mut jobs = match read {
            Ok(jobs) => jobs,
            Err(e) => {
                let problem =
                    match crate::search::jobs::bulk_read_problem(e, "this job batch update") {
                        Ok(p) => Resp::Status400_TheJobBatchUpdateOperationFailed(p),
                        Err(p) => {
                            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)
                        }
                    };
                return Ok(problem);
            }
        };
        jobs.sort_unstable_by_key(|item| item.item_key);
        let operation_reference = body.operation_reference;
        let key =
            self.drive_process_instance_batch(op_type, jobs, move |server, job_key| async move {
                // `update_job_core`'s engine command runs the single-job
                // eligibility check (job exists and is not terminal) with the
                // same error as `PATCH /v2/jobs/{key}`, so a terminal job
                // FAILS rather than reporting a blanket success.
                server
                    .update_job_core(
                        job_key,
                        JobChanges {
                            retries,
                            timeout,
                            priority,
                        },
                        operation_reference,
                        None,
                    )
                    .await
                    .map_err(|(_, detail)| detail)
            });
        Ok(Resp::Status200_TheBatchOperationWasCreated(
            models::BatchOperationCreatedResult::new(key.to_string(), op_type),
        ))
    }

    /// The completed/failed metrics in the window, empty for a caller who
    /// may not read job metrics (#4136). Every metrics endpoint reads the log
    /// through here.
    async fn visible_job_metrics(
        &self,
        from_ms: u64,
        to_ms: u64,
        job_type: Option<&str>,
    ) -> Vec<JobMetricEntry> {
        if !self.job_metrics_readable().await {
            return Vec::new();
        }
        self.job_statistics
            .metrics_in_window(from_ms, to_ms, job_type)
    }

    pub(crate) async fn get_global_job_statistics_impl(
        &self,
        query_params: &models::GetGlobalJobStatisticsQueryParams,
    ) -> Result<apis::job::GetGlobalJobStatisticsResponse, ()> {
        use apis::job::GetGlobalJobStatisticsResponse as Resp;

        let from_ms = dt_to_ms(query_params.from);
        let to_ms = dt_to_ms(query_params.to);
        if to_ms < from_ms {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                "Invalid time range",
                400,
                "`from` must be before or equal to `to`.".to_string(),
            )));
        }
        let job_type = query_params.job_type.as_deref();

        let mut created = (0u64, None);
        let mut completed = (0u64, None);
        let mut failed = (0u64, None);

        let grouping = nanobpmn_read_model::query::resources::jobs::CreatedJobGrouping {
            by_type: false,
            buckets: None,
        };
        match self
            .created_job_stats(from_ms, to_ms, job_type.map(str::to_string), grouping)
            .await?
        {
            Ok(groups) => {
                for g in groups {
                    merge_agg(&mut created, g.count, g.last_ms);
                }
            }
            Err(p) => {
                return Ok(Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p));
            }
        }
        for e in self.visible_job_metrics(from_ms, to_ms, job_type).await {
            match e.status {
                JobMetricStatus::Completed => bump(&mut completed, e.at_ms),
                JobMetricStatus::Failed => bump(&mut failed, e.at_ms),
            }
        }

        Ok(Resp::Status200_GlobalJobMetrics(
            models::GlobalJobStatisticsQueryResult::new(
                status_metric(created),
                status_metric(completed),
                status_metric(failed),
                self.job_statistics.metrics_incomplete(from_ms),
            ),
        ))
    }

    pub(crate) async fn get_job_type_statistics_impl(
        &self,
        body: &models::JobTypeStatisticsQuery,
    ) -> Result<apis::job::GetJobTypeStatisticsResponse, ()> {
        use apis::job::GetJobTypeStatisticsResponse as Resp;

        let filter = match body.filter.as_ref() {
            Some(f) => f,
            None => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Missing filter",
                    400,
                    "A `filter` with a `from`/`to` window is required.".to_string(),
                )));
            }
        };
        let from_ms = dt_to_ms(filter.from);
        let to_ms = dt_to_ms(filter.to);
        if to_ms < from_ms {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                "Invalid time range",
                400,
                "`from` must be before or equal to `to`.".to_string(),
            )));
        }

        let mut by_type: std::collections::BTreeMap<String, JobTypeAgg> =
            std::collections::BTreeMap::new();
        // Grouped by type in SQL, with an equality type filter (a plain value
        // or `$eq`) pushed down into the aggregate; the matcher then decides
        // the full filter (any operator) over the grouped type names, never
        // per job.
        let grouping = nanobpmn_read_model::query::resources::jobs::CreatedJobGrouping {
            by_type: true,
            buckets: None,
        };
        let pushed_type = job_type_equality(&filter.job_type);
        match self
            .created_job_stats(from_ms, to_ms, pushed_type, grouping)
            .await?
        {
            Ok(groups) => {
                for g in groups {
                    let Some(t) = g.job_type else { continue };
                    if !query::match_string(&filter.job_type, &t) {
                        continue;
                    }
                    merge_agg(
                        &mut by_type.entry(t).or_default().created,
                        g.count,
                        g.last_ms,
                    );
                }
            }
            Err(p) => {
                return Ok(Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p));
            }
        }
        for e in self.visible_job_metrics(from_ms, to_ms, None).await {
            if !query::match_string(&filter.job_type, &e.job_type) {
                continue;
            }
            let agg = by_type.entry(e.job_type.clone()).or_default();
            match e.status {
                JobMetricStatus::Completed => bump(&mut agg.completed, e.at_ms),
                JobMetricStatus::Failed => bump(&mut agg.failed, e.at_ms),
            }
            if let Some(w) = e.worker {
                agg.workers.insert(w);
            }
        }

        let items: Vec<models::JobTypeStatisticsItem> = by_type
            .into_iter()
            .map(|(job_type, agg)| {
                models::JobTypeStatisticsItem::new(
                    job_type,
                    status_metric(agg.created),
                    status_metric(agg.completed),
                    status_metric(agg.failed),
                    agg.workers.len() as i32,
                )
            })
            .collect();

        let page = models::SearchQueryPageResponse::new(
            items.len() as i64,
            false,
            types::Nullable::Null,
            types::Nullable::Null,
        );
        Ok(Resp::Status200_TheJobTypeStatisticsResult(
            models::JobTypeStatisticsQueryResult::new(page, items),
        ))
    }

    pub(crate) async fn get_job_worker_statistics_impl(
        &self,
        body: &models::JobWorkerStatisticsQuery,
    ) -> Result<apis::job::GetJobWorkerStatisticsResponse, ()> {
        use apis::job::GetJobWorkerStatisticsResponse as Resp;

        let filter = &body.filter;
        let from_ms = dt_to_ms(filter.from);
        let to_ms = dt_to_ms(filter.to);
        if to_ms < from_ms {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                "Invalid time range",
                400,
                "`from` must be before or equal to `to`.".to_string(),
            )));
        }

        let mut by_worker: std::collections::BTreeMap<String, JobWorkerAgg> =
            std::collections::BTreeMap::new();
        for e in self
            .visible_job_metrics(from_ms, to_ms, Some(&filter.job_type))
            .await
        {
            let worker = match e.worker {
                Some(w) => w,
                None => continue,
            };
            let agg = by_worker.entry(worker).or_default();
            match e.status {
                JobMetricStatus::Completed => bump(&mut agg.completed, e.at_ms),
                JobMetricStatus::Failed => bump(&mut agg.failed, e.at_ms),
            }
        }

        let items: Vec<models::JobWorkerStatisticsItem> = by_worker
            .into_iter()
            .map(|(worker, agg)| {
                models::JobWorkerStatisticsItem::new(
                    worker,
                    // Jobs carry no worker until activated, so per-worker
                    // `created` is not attributable and is reported as zero.
                    status_metric((0, None)),
                    status_metric(agg.completed),
                    status_metric(agg.failed),
                )
            })
            .collect();

        let page = models::SearchQueryPageResponse::new(
            items.len() as i64,
            false,
            types::Nullable::Null,
            types::Nullable::Null,
        );
        Ok(Resp::Status200_TheJobWorkerStatisticsResult(
            models::JobWorkerStatisticsQueryResult::new(page, items),
        ))
    }

    pub(crate) async fn get_job_time_series_statistics_impl(
        &self,
        body: &models::JobTimeSeriesStatisticsQuery,
    ) -> Result<apis::job::GetJobTimeSeriesStatisticsResponse, ()> {
        use apis::job::GetJobTimeSeriesStatisticsResponse as Resp;

        let filter = &body.filter;
        let from_ms = dt_to_ms(filter.from);
        let to_ms = dt_to_ms(filter.to);
        if to_ms < from_ms {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                "Invalid time range",
                400,
                "`from` must be before or equal to `to`.".to_string(),
            )));
        }
        let resolution_ms = match filter.resolution.as_deref() {
            Some(s) => match parse_iso8601_duration_ms(s) {
                Some(ms) => ms,
                None => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                        "Invalid resolution",
                        400,
                        format!("`resolution` '{s}' is not a supported ISO-8601 duration."),
                    )));
                }
            },
            None => 60_000,
        };
        // Guard against an unbounded bucket count from a very fine resolution
        // over a wide window.
        let span = to_ms.saturating_sub(from_ms);
        // The window is inclusive (`[from, to]`), so the emitted bucket count is
        // `ceil(span / resolution_ms)`, clamped to a floor of 1. A floor
        // division (`span / resolution_ms`) undercounts by one whenever the span
        // is not an exact multiple of the resolution, which would admit up to
        // 10,001 buckets. Use ceiling division so the guard is exact, and clamp
        // to 1 so a zero-span window (`from == to`) still reports the single
        // bucket the emitter actually produces rather than 0.
        let bucket_count =
            ((span / resolution_ms) + u64::from(!span.is_multiple_of(resolution_ms))).max(1);
        if bucket_count > 10_000 {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                "Resolution too fine",
                400,
                "The window and resolution would produce more than 10000 buckets.".to_string(),
            )));
        }

        let metrics = self
            .visible_job_metrics(from_ms, to_ms, Some(&filter.job_type))
            .await;

        // Pre-aggregate in a single pass over the (already window-filtered)
        // `created`/`metrics` inputs instead of rescanning every event for every
        // bucket. The previous nested loop was O(buckets × events); with
        // `bucket_count` up to 10,000 and logs up to 1,000,000 entries that is a
        // ~10^10 worst case (a DoS vector even within the allowed query shape).
        // Each event's bucket index is `(at - from) / resolution`, clamped to the
        // last bucket so an event landing exactly on `to_ms` (only possible when
        // the span is an exact multiple of the resolution) folds into the final,
        // `to`-inclusive bucket — identical semantics to the emit loop, half-open
        // `[start, end)` everywhere except the inclusive last bucket.
        let num_buckets = bucket_count as usize;
        let bucket_index = |at: u64| -> usize {
            (((at.saturating_sub(from_ms)) / resolution_ms) as usize).min(num_buckets - 1)
        };
        let mut created_acc = vec![(0u64, None); num_buckets];
        let mut done_acc = vec![(0u64, None); num_buckets];
        let mut fail_acc = vec![(0u64, None); num_buckets];
        // `created` per bucket is a SQL `GROUP BY` of the same bucket index.
        let grouping = nanobpmn_read_model::query::resources::jobs::CreatedJobGrouping {
            by_type: false,
            buckets: Some((resolution_ms, bucket_count - 1)),
        };
        match self
            .created_job_stats(from_ms, to_ms, Some(filter.job_type.clone()), grouping)
            .await?
        {
            Ok(groups) => {
                for g in groups {
                    let i = usize::try_from(g.bucket)
                        .unwrap_or(usize::MAX)
                        .min(num_buckets - 1);
                    merge_agg(&mut created_acc[i], g.count, g.last_ms);
                }
            }
            Err(p) => {
                return Ok(Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p));
            }
        }
        for e in &metrics {
            let i = bucket_index(e.at_ms);
            match e.status {
                JobMetricStatus::Completed => bump(&mut done_acc[i], e.at_ms),
                JobMetricStatus::Failed => bump(&mut fail_acc[i], e.at_ms),
            }
        }

        let mut items: Vec<models::JobTimeSeriesStatisticsItem> = Vec::with_capacity(num_buckets);
        for i in 0..num_buckets {
            let bucket_start = from_ms.saturating_add((i as u64) * resolution_ms);
            if let Some(time) = ms_to_dt(bucket_start) {
                items.push(models::JobTimeSeriesStatisticsItem::new(
                    time,
                    status_metric(created_acc[i]),
                    status_metric(done_acc[i]),
                    status_metric(fail_acc[i]),
                ));
            }
        }

        let page = models::SearchQueryPageResponse::new(
            items.len() as i64,
            false,
            types::Nullable::Null,
            types::Nullable::Null,
        );
        Ok(Resp::Status200_TheJobTime(
            models::JobTimeSeriesStatisticsQueryResult::new(page, items),
        ))
    }

    pub(crate) async fn get_job_error_statistics_impl(
        &self,
        body: &models::JobErrorStatisticsQuery,
    ) -> Result<apis::job::GetJobErrorStatisticsResponse, ()> {
        use apis::job::GetJobErrorStatisticsResponse as Resp;

        let filter = &body.filter;
        let from_ms = dt_to_ms(filter.from);
        let to_ms = dt_to_ms(filter.to);
        if to_ms < from_ms {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                "Invalid time range",
                400,
                "`from` must be before or equal to `to`.".to_string(),
            )));
        }

        // #4136: only errors of processes the caller may read.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        // Group thrown business errors by (errorCode, errorMessage), counting the
        // distinct workers that hit each.
        let mut by_error: std::collections::BTreeMap<
            (String, String),
            std::collections::BTreeSet<String>,
        > = std::collections::BTreeMap::new();
        for e in self
            .job_statistics
            .errors_in_window(from_ms, to_ms, &filter.job_type)
        {
            if !e.visible_in(&visible) {
                continue;
            }
            if !query::match_string(&filter.error_code, &e.error_code) {
                continue;
            }
            if !query::match_string(&filter.error_message, &e.error_message) {
                continue;
            }
            let workers = by_error.entry((e.error_code, e.error_message)).or_default();
            if let Some(w) = e.meta.worker {
                workers.insert(w);
            }
        }

        let items: Vec<models::JobErrorStatisticsItem> = by_error
            .into_iter()
            .map(|((error_code, error_message), workers)| {
                models::JobErrorStatisticsItem::new(error_code, error_message, workers.len() as i32)
            })
            .collect();

        let page = models::SearchQueryPageResponse::new(
            items.len() as i64,
            false,
            types::Nullable::Null,
            types::Nullable::Null,
        );
        Ok(Resp::Status200_TheJobErrorStatisticsResult(
            models::JobErrorStatisticsQueryResult::new(page, items),
        ))
    }

    pub(crate) async fn update_job_impl(
        &self,
        path_params: &models::UpdateJobPathParams,
        body: &models::JobUpdateRequest,
    ) -> Result<apis::job::UpdateJobResponse, ()> {
        use apis::job::UpdateJobResponse as Resp;
        let lease_token = match reconcile_lease_token(
            optional_lease_token(&body.job_lease_token),
            optional_lease_token(&body.lease_token),
        ) {
            Ok(token) => token,
            Err(ConflictingLeaseTokens) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid data",
                    400,
                    CONFLICTING_LEASE_TOKENS_DETAIL.to_string(),
                )));
            }
        };

        let job_key: u64 = match path_params.job_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheJobWithTheJobKeyIsNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("Job key '{}' is not a valid key.", path_params.job_key),
                )));
            }
        };

        // A changeset may carry `retries`, `timeout` and `priority` (#4663), or
        // none. Each present field is applied to the job; an empty changeset is a no-op.
        let retries = match body.changeset.retries.as_ref() {
            Some(types::Nullable::Present(r)) => Some(*r),
            _ => None,
        };
        let timeout = match body.changeset.timeout.as_ref() {
            Some(types::Nullable::Present(t)) => Some(*t),
            _ => None,
        };

        let priority = match body.changeset.priority.as_ref() {
            Some(types::Nullable::Present(p)) => Some(*p),
            _ => None,
        };

        // An optional client-supplied reference correlating this update with an
        // external operation, threaded onto the emitted event for audit
        // (Camunda `JobUpdateRequest.operationReference`).
        let operation_reference = body.operation_reference;

        // Map a by-key update failure (u16 status + detail) to the right
        // response variant, shared by the local and forwarded paths.
        let to_resp = |status: u16, detail: String| match status {
            400 => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            )),
            404 => Resp::Status404_TheJobWithTheJobKeyIsNotFound(rejection(
                ProblemKind::NotFound,
                detail,
            )),
            409 => Resp::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                ProblemKind::InvalidState,
                detail,
            )),
            // Preserve the retryable 503 (handoff pause / leadership race) that
            // `update_job_core` propagates from the propose path, per
            // spec/jobs.yaml:291-292 — a transient election is not a 500 fault.
            503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                detail,
            )),
            // Any other status (e.g. 502 when a peer is unreachable) has no
            // dedicated response variant, so it maps onto the 500 transport
            // variant — but we preserve the real upstream status in the
            // ProblemDetail body for troubleshooting, mirroring the other
            // forwarders in this file (see `forward_resolve_incident`).
            other => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                engine_forbidden::or_forbidden(other, detail, |d| {
                    problem("Upstream error", other, d)
                }),
            ),
        };

        if let Err((status, detail)) = self
            .update_job_core(
                job_key,
                JobChanges {
                    retries,
                    timeout,
                    priority,
                },
                operation_reference,
                lease_token,
            )
            .await
        {
            return Ok(to_resp(status, detail));
        }

        Ok(Resp::Status204_TheJobWasUpdatedSuccessfully)
    }

    /// Rolling-upgrade gate of a priority update (#4663): refused 503
    /// (retryable, before any proposal) until the job's partition activated
    /// `job-priority-v1`, or every peer advertises it, because an older
    /// replica ignores the priority and diverges. Once activated it stays
    /// open while a member is down. Trivially ready on a single node.
    async fn job_priority_update_ready(&self, job_key: Key) -> Result<(), (u16, String)> {
        use nano_falcon_protocol::cluster_join::FEATURE_JOB_PRIORITY as F;
        if !self.raft_replicated() || self.engine.topology().is_single_node() {
            return Ok(());
        }
        if let Some(handle) = self.engine_handle_for(nanobpmn_engine_core::partition_of(job_key)) {
            let activated = crate::store_read::within(
                ENGINE_HEALTH_PROBE_BOUND,
                handle.try_with(|journal| journal.capability_activated(F)),
            )
            .await;
            if matches!(activated, Ok(Some(true))) {
                return Ok(());
            }
        }
        if self.peers.all_peers_support(F).await {
            return Ok(());
        }
        Err(job_priority_unavailable())
    }

    pub(crate) async fn update_job_core(
        &self,
        job_key: Key,
        changes: JobChanges,
        operation_reference: Option<i64>,
        lease_token: Option<String>,
    ) -> Result<(), (u16, String)> {
        let JobChanges {
            retries,
            timeout,
            priority,
        } = changes;
        if let Some(node) = self.route_by_leader(job_key) {
            let link = self.peer_link(node).await?;
            // #4663: an older owner would acknowledge the update and drop the
            // priority.
            if priority.is_some()
                && !link.supports(nano_falcon_protocol::cluster_join::FEATURE_JOB_PRIORITY)
            {
                return Err(job_priority_unavailable());
            }
            let response = link
                .update_job(
                    job_key.to_string(),
                    retries,
                    timeout,
                    priority,
                    operation_reference,
                    lease_token,
                )
                .await
                .map_err(|error| (error.http_status(), error.to_string()))?;
            return if is_ok_status(response.status) {
                Ok(())
            } else {
                Err((response.status, peer_detail(&response)))
            };
        }
        if priority.is_some() {
            self.job_priority_update_ready(job_key).await?;
        }
        let command = Command::UpdateJob {
            job_key,
            retries,
            timeout,
            priority,
            lease_token,
        };
        let commit = if !self.raft_replicated() {
            // The long-poll wake rides on the write's durability, so a late
            // apply past the bounded round-trip still wakes pollers (#3438).
            let server = self.clone();
            let result = self
                .apply_job_command_direct_ref(job_key, command, operation_reference, move |r| {
                    r.map(|(events, commit)| {
                        let commit =
                            run_after_durable(commit, move || server.signal_jobs_available());
                        (events, commit)
                    })
                })
                .await?;
            Self::map_job_events(result)?.1
        } else {
            // REST job path, not stream CompleteJob: no stream diagnostic. #1306.
            self.propose_job_for_stream(job_key, command, false, operation_reference)
                .await?
        };
        commit.wait().await;
        self.signal_jobs_available();
        Ok(())
    }

    /// Gives up `activation` of `job_key`, which its worker never got (#4902):
    /// ends the job's lock on the partition's CURRENT leader, so the next expiry
    /// tick offers it again. `Ok(false)` when that activation no longer holds
    /// the job; a later activation is never touched, whether or not either of
    /// them has a lease token. `deadline` is the end of its lock as the gateway
    /// knows it. 503 when no leader confirmed the release: it may be repeated.
    pub(crate) async fn release_job_activation(
        &self,
        job_key: Key,
        activation: ActivationIdentity,
        deadline: u64,
    ) -> Result<bool, (u16, String)> {
        let Some(node) = self.route_by_leader(job_key) else {
            return self
                .release_job_activation_local(job_key, activation, deadline)
                .await;
        };
        let p = nanobpmn_engine_core::partition_of(job_key);
        // A node without a member of the group does not see who leads it, only
        // who owned it at first. It asks the other members too (#4970).
        let order = if self.raft_replicated() && self.raft.get(p).is_none() {
            deploy_leader_probe::probe_order(node, &self.engine.topology().members_of(p))
        } else {
            vec![node]
        };
        deploy_leader_probe::probe_forward(&order, |node| {
            self.forward_job_activation_release(node, job_key, activation.clone(), deadline)
        })
        .await
    }

    /// One attempt of [`Self::release_job_activation`] on the peer `node`.
    async fn forward_job_activation_release(
        &self,
        node: u32,
        job_key: Key,
        activation: ActivationIdentity,
        deadline: u64,
    ) -> Result<bool, (u16, String)> {
        use nano_falcon_protocol::cluster_join::FEATURE_JOB_ACTIVATION_RELEASE;
        let link = self.peer_link(node).await?;
        if !link.supports(FEATURE_JOB_ACTIVATION_RELEASE) {
            return Err((
                503,
                "The partition's leader does not support the release yet.".into(),
            ));
        }
        let response = link
            .release_job_activation(job_key.to_string(), activation, deadline)
            .await
            .map_err(|error| (error.http_status(), error.to_string()))?;
        match response.status {
            409 => Ok(false),
            status if is_ok_status(status) => Ok(true),
            status => Err((status, peer_detail(&response))),
        }
    }

    /// [`Self::release_job_activation`] on this node, which must lead the
    /// partition.
    ///
    /// A soft lock is ended in memory only: no other replica has it, so a
    /// replicated change would be refused by them and diverge the group. A
    /// durable lock is ended through the log. The activation guard is held from
    /// the comparison to the apply, so this node cannot activate the job in
    /// between; the proposal is refused outside the leadership term of the
    /// comparison, so no other leader can have done so either.
    ///
    /// With lease digests a soft lock can outlive this leader: a successor recovers
    /// it. So the release only counts once a quorum confirmed that this node still
    /// leads (#4970); a deposed leader answers 503 and the gateway asks again.
    pub(crate) async fn release_job_activation_local(
        &self,
        job_key: Key,
        activation: ActivationIdentity,
        deadline: u64,
    ) -> Result<bool, (u16, String)> {
        let end_lock = Command::UpdateJob {
            job_key,
            retries: None,
            timeout: Some(0),
            priority: None,
            lease_token: activation.lease_token.clone(),
        };
        let p = nanobpmn_engine_core::partition_of(job_key);
        let not_led = || (503, format!("This node does not lead partition {p}."));
        let handle = self.engine_handle_for(p).ok_or_else(not_led)?;
        if !self.raft_replicated() {
            let (released, commit) = handle
                .with(move |journal| {
                    Self::end_activation_direct(journal, job_key, &activation, end_lock)
                })
                .await
                .map_err(|e| (500, e.to_string()))?;
            commit.wait().await;
            return Ok(released);
        }

        let part = self.raft.get(p).ok_or_else(not_led)?;
        let _guard = self
            .activation_guards
            .get(p as usize)
            .ok_or_else(not_led)?
            .lock()
            .await;
        let node_id = self.engine.topology().node_id as u64;
        if part.raft.metrics().borrow().current_leader != Some(node_id) {
            return Err(not_led());
        }
        let ended_here = self
            .end_soft_hold(&handle, p, job_key, &activation, deadline)
            .await
            == ActivationHold::Soft;
        if ended_here && !self.lease_digest {
            return Ok(true);
        }
        // A new leader may not have applied its predecessor's last entries. One of
        // them may be this very activation, or a later one: only the state after
        // them decides.
        // The read index is never older than this leadership's first entry, so its
        // term is the one this node leads in.
        let term =
            crate::store_read::within(crate::falcon::job_ack_timeout(), part.ensure_linearizable())
                .await
                .map_err(|_| (503, "The partition's log did not catch up in time.".into()))?
                .map_err(|e| (503, e))?
                .map(|read_index| read_index.leader_id.term)
                .ok_or_else(not_led)?;
        match self
            .end_soft_hold(&handle, p, job_key, &activation, deadline)
            .await
        {
            ActivationHold::Gone => return Ok(ended_here),
            ActivationHold::Soft => return Ok(true),
            ActivationHold::Durable => {}
        }
        #[cfg(test)]
        JobPark::pause(&BEFORE_LOCK_END).await;
        // Awaited to its end under the guard, like `activate_on_raft`.
        let applied = part
            .propose_result_in_term(end_lock, now_millis(), term)
            .await
            .map_err(|e| (503, e.to_string()))?;
        match applied.error {
            // The lock ended between the comparison and the apply.
            Some(_) => Ok(false),
            None => Ok(true),
        }
    }

    /// How `activation` holds `job_key` now; a soft lock is ended in the same
    /// engine turn. A lease this leader has only in its predecessor's digest is
    /// soft too. The release is remembered in the same turn, whatever the hold: no
    /// digest, not even one still on its way here, brings the lease back.
    async fn end_soft_hold(
        &self,
        handle: &DeepthiHandle,
        p: u64,
        job_key: Key,
        activation: &ActivationIdentity,
        deadline: u64,
    ) -> ActivationHold {
        let activation = activation.clone();
        let uses_digests = self.lease_digest;
        let digests = self.lease_digests.clone();
        let released = self.released_leases.clone();
        handle
            .with(move |journal| {
                let hold = journal.engine().activation_hold(job_key, &activation);
                let in_digest = uses_digests && {
                    // An `UpdateJob` may have moved either deadline since the offer.
                    let held_until = (hold != ActivationHold::Gone)
                        .then(|| journal.state().jobs.get(&job_key)?.deadline)
                        .flatten();
                    let digest_until = digests
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&p)
                        .and_then(|digest| digest.lease_until(job_key, &activation));
                    let until = deadline
                        .max(held_until.unwrap_or(0))
                        .max(digest_until.unwrap_or(0));
                    let newly_released = released
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .entry(p)
                        .or_default()
                        .add(job_key, &activation, until);
                    newly_released && digest_until.is_some()
                };
                match hold {
                    ActivationHold::Soft => {
                        journal.end_soft_activation(job_key, &activation, now_millis());
                        ActivationHold::Soft
                    }
                    ActivationHold::Gone if in_digest => ActivationHold::Soft,
                    hold => hold,
                }
            })
            .await
    }

    /// Compares and ends an activation's lock in ONE engine turn, so no later
    /// activation can come in between (#4902). Non-Raft only: under Raft a durable
    /// lock is ended by a proposal (see `release_job_activation_local`).
    fn end_activation_direct(
        journal: &mut Journal,
        job_key: Key,
        activation: &ActivationIdentity,
        end_lock: Command,
    ) -> Result<(bool, Commit), EngineError> {
        let now = now_millis();
        match journal.engine().activation_hold(job_key, activation) {
            ActivationHold::Gone => Ok((false, Commit::ready())),
            ActivationHold::Soft => Ok((
                journal.end_soft_activation(job_key, activation, now),
                Commit::ready(),
            )),
            ActivationHold::Durable => journal
                .apply_command_at(end_lock, now)
                .map(|(_, commit)| (true, commit)),
        }
    }

    pub(crate) async fn activate_jobs_impl(
        &self,
        body: &models::JobActivationRequest,
    ) -> Result<apis::job::ActivateJobsResponse, ()> {
        use apis::job::ActivateJobsResponse as Resp;

        let job_type = body.r_type.clone();
        let worker = body.worker.clone().unwrap_or_else(|| "default".to_string());
        let max_jobs = body.max_jobs_to_activate.max(0) as usize;
        let timeout = body.timeout.max(0) as u64;

        // Optional projection of the job's variables: an empty or absent list
        // returns every visible variable, a non-empty list returns only the named
        // ones (names not present are simply omitted).
        let fetch_variable = body
            .fetch_variable
            .as_ref()
            .filter(|names| !names.is_empty())
            .cloned();

        // Long-poll window: None/0 -> default; >0 -> that window; <0 -> no waiting.
        let request_timeout = body.request_timeout.unwrap_or(0);
        let long_poll_until = if request_timeout < 0 {
            None
        } else if request_timeout == 0 {
            Some(Duration::from_millis(DEFAULT_REQUEST_TIMEOUT_MS))
        } else {
            Some(Duration::from_millis(request_timeout as u64))
        };
        let deadline = long_poll_until.map(|d| tokio::time::Instant::now() + d);

        // Record this poll for the live consumers panel (issue #404) and the
        // per-job-type worker count (issue #1294). Best-effort observability
        // only: a single map upsert that never affects activation. REST is
        // stateless, so this poll — carrying the effective long-poll window so
        // an in-flight long poll reads "live", not "idle" — is the only signal
        // that a worker is connected and pulling this job type. Always built
        // (not console-gated): the `nanobpm_job_type_workers` gauge folds these
        // live REST consumers in on every build, so a default-feature gateway
        // never publishes a false zero-worker starvation signal for a REST-only
        // fleet — a signal the optimization advisor reads straight off `/metrics`.
        // Only the console *routes* that render the data stay feature-gated.
        //
        // A `max_jobs_to_activate <= 0` request can drain nothing, so it is not a
        // worker for provisioning purposes — skip recording it rather than let a
        // zero-capacity poll inflate the live-worker count and mask starvation.
        //
        // `recorded` tracks whether *this* request opened a liveness window, so the
        // completion paths below only close a window they actually opened. The entry
        // is keyed by `(job_type, worker)`, so an unrecorded zero-capacity request
        // that called `complete_rest_poll` unconditionally would decrement a
        // *different*, genuinely-recorded in-flight poll's shared counter — and with
        // a negative `requestTimeout` (no wait) could close a real worker's live
        // window and publish a false starvation signal.
        //
        // The registration is held in an RAII guard (`_poll_guard`) rather than
        // closed by the explicit `complete_rest_poll` calls below: if Axum drops
        // this handler future while it is suspended at the long-poll await (client
        // disconnect / shutdown), no explicit completion runs and `in_flight` would
        // leak — leaving the requested deadline in place and a phantom worker that
        // suppresses `Starved`. The guard's `Drop` balances the count on every exit
        // path, normal return *and* cancellation.
        //
        // `RestPollGuard::record` returns `None` when the registration was refused
        // at the cardinality cap (a brand-new `(job_type, worker)` key while the map
        // is full): nothing was recorded, so there is no count to balance and no
        // guard to arm — arming one anyway would make its `Drop` decrement a
        // *different*, admitted poll's shared counter for the same key. `flatten`
        // collapses the `Option<Option<_>>` so `_poll_guard` is `Some(guard)` only
        // for a genuinely-admitted registration.
        let recorded = max_jobs > 0;
        let _poll_guard = recorded
            .then(|| {
                crate::consumers::RestPollGuard::record(
                    &job_type,
                    &worker,
                    long_poll_until.map(|d| d.as_millis() as u64).unwrap_or(0),
                )
            })
            .flatten();

        let with_lease = matches!(
            body.with_lease.as_ref(),
            Some(types::Nullable::Present(true))
        );

        loop {
            // Answered empty, without locking a job for a client that is about
            // to lose its connection (#5138).
            if crate::shutdown::has_started() {
                return Ok(Resp::Status200_TheListOfActivatedJobs(
                    models::JobActivationResult::new(Vec::new()),
                ));
            }
            // Remote nodes to draw the shortfall from once local partitions are
            // drained (REST job aggregation, the analog of the stream dispatcher's
            // peer pull). Empty on a single-node cluster ⇒ the whole peer path is
            // skipped. Read on every pass: a long poll may outlive a leader (#4716).
            let peers = self.job_peers();
            let mut jobs = self
                .answer_or_give_back({
                    let server = self.clone();
                    let (job_type, worker) = (job_type.clone(), worker.clone());
                    let fetch_variable = fetch_variable.clone();
                    async move {
                        server
                            .try_activate(
                                &job_type,
                                &worker,
                                max_jobs,
                                timeout,
                                fetch_variable.as_deref(),
                                with_lease,
                            )
                            .await
                    }
                })
                .await;

            // Cluster: top up from peers' partitions so a REST worker hitting one
            // gateway is fed by the whole cluster. The peer leases each job under
            // `timeout`, so at-least-once survives this gateway dying before the
            // worker completes (the lease expires and the job re-activates on its
            // owner); completions route back via the cluster-aware REST complete.
            if jobs.len() < max_jobs && !peers.is_empty() {
                for &node in &peers {
                    if jobs.len() >= max_jobs || crate::shutdown::has_started() {
                        break;
                    }
                    let want = max_jobs - jobs.len();
                    let more = self
                        .answer_or_give_back({
                            let server = self.clone();
                            let (job_type, worker) = (job_type.clone(), worker.clone());
                            let fetch_variable = fetch_variable.clone();
                            async move {
                                server
                                    .activate_from_peer(
                                        node,
                                        &job_type,
                                        &worker,
                                        want,
                                        timeout,
                                        fetch_variable.as_deref(),
                                        with_lease,
                                    )
                                    .await
                            }
                        })
                        .await;
                    jobs.absorb(more);
                }
            }

            if !jobs.is_empty() {
                crate::metrics::record_jobs_dispatched(&job_type, jobs.len() as u64);
                // The poll returned with jobs, possibly long before its requested
                // long-poll window closed. The liveness window is closed by
                // `_poll_guard`'s `Drop` on return (and on cancellation), so a
                // drained-and-gone one-shot client doesn't keep counting as a live
                // worker until timeout + grace (masking starvation).
                return Ok(Resp::Status200_TheListOfActivatedJobs(
                    models::JobActivationResult::new(
                        jobs.into_jobs().into_iter().map(|j| j.job).collect(),
                    ),
                ));
            }

            // No jobs right now. Either return immediately (long polling off) or
            // wait until either new jobs are signalled or the window elapses.
            match deadline {
                None => {
                    return Ok(Resp::Status200_TheListOfActivatedJobs(
                        models::JobActivationResult::new(Vec::new()),
                    ));
                }
                Some(deadline) => {
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return Ok(Resp::Status200_TheListOfActivatedJobs(
                            models::JobActivationResult::new(Vec::new()),
                        ));
                    }
                    // Wait for a wake-up or the remaining window, then retry. The
                    // `jobs_available` notify only fires for LOCAL job arrivals, so
                    // when peers exist we cap the wait to a short poll interval to
                    // re-pull from them within bounded latency. The cap depends on
                    // the topology, not on the peers of this pass: a node that
                    // leads everything now has none, and may lose the leadership
                    // while it waits (#4716). Single-node keeps the original
                    // unbounded wait (nothing to re-poll).
                    let remaining = deadline - now;
                    let wait = if self.engine.topology().is_single_node() {
                        remaining
                    } else {
                        remaining.min(Duration::from_millis(PEER_ACTIVATION_POLL_MS))
                    };
                    let notified = self.jobs_available.notified();
                    tokio::select! {
                        _ = crate::store_read::within(wait, notified) => {}
                        () = crate::shutdown::started() => {}
                    }
                }
            }
        }
    }

    /// Runs one step of an activation request for as long as the request may
    /// wait. At a shutdown an engine that is busy or a peer that hangs must not
    /// keep the request from its answer (#5138), but a job they lease must not be
    /// lost either: the step runs on its own task, and [`HeldJobs`] gives back
    /// what the request does not take, whether it was answered or cancelled.
    pub(crate) async fn answer_or_give_back(
        &self,
        step: impl Future<Output = Vec<GrantedJob>> + Send + 'static,
    ) -> HeldJobs {
        let shutdown = crate::shutdown::current();
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let server = self.clone();
        nano_server_raft::caller::spawn(crate::shutdown::scope(shutdown, async move {
            // Jobs that are not received are dropped, and so given back.
            let _ = tx.send(HeldJobs::new(server, step.await));
        }));
        let held = tokio::select! {
            biased;
            jobs = &mut rx => jobs.ok(),
            () = shutdown.answer_due() => {
                // Either the step's result is here, or its send fails.
                rx.close();
                rx.try_recv().ok()
            }
        };
        held.unwrap_or_else(|| HeldJobs::new(self.clone(), Vec::new()))
    }

    /// Activates up to `max_jobs` jobs of `job_type` and maps them into the
    /// generated REST result type. Activation mutates volatile lease state, so it
    /// runs on the engine actor even though nothing is journaled. The engine
    /// thread does only the cheap work — leasing the jobs and resolving each
    /// one's definition identity — while the 50 KB variable encoding runs here,
    /// off the engine thread, in parallel across cores.
    ///
    /// With multiple partitions the request fans out across them, accumulating
    /// up to `max_jobs` total: it returns fewer only when no partition has more
    /// (see [`activate_across`]). A single partition takes exactly one pass.
    pub(crate) async fn try_activate(
        &self,
        job_type: &str,
        worker: &str,
        max_jobs: usize,
        timeout: u64,
        fetch_variable: Option<&[String]>,
        with_lease: bool,
    ) -> Vec<GrantedJob> {
        // Drain demand for the drain-stall guard (#2839): any activation attempt
        // with capacity, even one that returns no job, means a consumer is
        // present. A zero-capacity poll can drain nothing, so it is not demand.
        // Demand stays asserted while the activation is in flight (e.g. waiting
        // on a saturated Raft log past the demand hold).
        let _drain_work = (max_jobs > 0).then(|| {
            self.drain_guard.note_activation_demand();
            self.drain_guard.begin_drain_work()
        });
        // Jobs of a type can live on any partition, so the demand is spread over
        // all of them concurrently, in exact shares (a job leased here but not
        // returned to the worker stays locked until its lease expires), and
        // re-asked until it is met or every partition has run dry (#4585): with
        // less demand than partitions, one fan-out would leave some unasked.
        let activated = if self.raft_replicated() {
            // Raft path: activation is a state mutation (it locks jobs), so when
            // this node hosts Raft groups it MUST replicate through the leader's
            // log — else the lock never reaches followers and a later replicated
            // `CompleteJob` hits `JobNotActivated` on them, diverging the replica.
            // `activate_on_raft` proposes `ActivateJobs` on the partitions this
            // node leads; the rest are activated by their own leader.
            let led = self.led_partitions();
            let start = self.engine.activate_start(led.len());
            activate_across(led.len(), start, max_jobs, |i, share| {
                self.activate_on_raft(
                    led[i],
                    job_type,
                    worker,
                    share,
                    timeout,
                    fetch_variable,
                    with_lease,
                )
            })
            .await
        } else {
            let handles = self.engine.all();
            let start = self.engine.activate_start(handles.len());
            activate_across(handles.len(), start, max_jobs, |i, share| {
                self.activate_on(
                    &handles[i],
                    job_type,
                    worker,
                    share,
                    timeout,
                    fetch_variable,
                    with_lease,
                )
            })
            .await
        };

        self.resolve_activated_secrets(activated)
            .await
            .into_iter()
            .map(|activated| GrantedJob::project(activated, fetch_variable))
            .collect()
    }

    /// Activation-time resolution of trusted `camunda.secrets.<name>`
    /// references (#1640) — the single choke point every activation path (REST,
    /// stream, Raft, peer-served) funnels through. Substitutes into each job's
    /// worker-facing variable copy only; engine state, the journal and
    /// snapshots keep the reference text. A job whose trusted secret cannot be
    /// resolved is failed with no retries — an incident on the element with
    /// Zeebe's message — and withheld from the worker.
    pub(crate) async fn resolve_activated_secrets(
        &self,
        activated: Vec<ActivatedJobWithIdentity>,
    ) -> Vec<ActivatedJobWithIdentity> {
        // #2303: without operator opt-in, references stay unresolved.
        let Some(store) = self.secret_store.as_ref() else {
            return activated;
        };
        if activated.iter().all(|a| a.secret_provenance.is_empty()) {
            return activated;
        }
        let mut out = Vec::with_capacity(activated.len());
        for mut a in activated {
            if a.secret_provenance.is_empty() {
                out.push(a);
                continue;
            }
            match secrets::resolve_job_variables(
                &a.job.variables,
                &a.secret_provenance,
                store.as_ref(),
            ) {
                Ok(None) => out.push(a),
                Ok(Some(resolved)) => {
                    a.job.variables = Arc::new(resolved);
                    out.push(a);
                }
                Err(missing) => {
                    // Best-effort: if the fail is rejected (e.g. the lease
                    // already moved on), the job is still withheld — it never
                    // reaches a worker with the reference unresolved.
                    if let Ok((_, commit)) = self
                        .fail_job_for_stream_with_lease(
                            a.job.key,
                            a.job.lease_token.clone(),
                            0,
                            missing.incident_message(),
                            0,
                            Default::default(),
                        )
                        .await
                    {
                        commit.wait().await;
                    }
                }
            }
        }
        out
    }

    /// Activates up to `want` jobs of `job_type` on a single partition's engine
    /// thread, resolving each job's deployed-process identity in the same pass
    /// (so the lookup runs on the engine thread that owns the state, not the
    /// caller). The serde-heavy variable projection is deferred to
    /// [`activated_job_result`] off the engine thread.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn activate_on(
        &self,
        handle: &DeepthiHandle,
        job_type: &str,
        worker: &str,
        want: usize,
        timeout: u64,
        fetch_variable: Option<&[String]>,
        with_lease: bool,
    ) -> Vec<ActivatedJobWithIdentity> {
        let job_type = job_type.to_string();
        let worker = worker.to_string();
        // Declared read-set (`fetchVariables`) threaded into the activation so the
        // engine stamps it onto `JobActivated` (#986). Leader-local activation
        // discards the event (never journaled), so this is durable only where the
        // event is exported, but is threaded uniformly for a consistent surface.
        let fetch_variables: Vec<String> = fetch_variable
            .map(|names| names.to_vec())
            .unwrap_or_default();
        #[cfg(feature = "console")]
        let worker_for_trace = worker.clone();
        let shutdown = crate::shutdown::current();
        let (activated, commit) = handle
            .with(move |engine| {
                // Checked in the engine's turn: the command may have been queued
                // since before the shutdown (#5138).
                if shutdown.has_started() {
                    return (Vec::new(), Commit::ready());
                }
                // Leader-local activation bypasses the Raft `apply_command_at`
                // path, so it is profiled here directly on the engine thread.
                let timer = cmd_profile::start();
                let now = now_millis();
                let command = Command::activate_jobs_with_options(
                    &job_type,
                    &worker,
                    want,
                    timeout,
                    now,
                    nanobpmn_engine_core::JobActivationOptions {
                        fetch_variables,
                        with_lease,
                    },
                );
                let (out, commit) = match prepare_activation(engine, command, false) {
                    PreparedActivation::Durable(command) => {
                        match engine.apply_command_at(*command, now) {
                            Ok((events, commit)) => {
                                let jobs = events
                                    .iter()
                                    .filter_map(|event| match event {
                                        Event::JobActivated { job_key, .. } => {
                                            engine.resident_activated_job(*job_key)
                                        }
                                        _ => None,
                                    })
                                    .collect();
                                (activated_jobs_with_identity(engine, jobs), commit)
                            }
                            Err(_) => (Vec::new(), Commit::ready()),
                        }
                    }
                    PreparedActivation::Soft(jobs) => (jobs, Commit::ready()),
                };
                cmd_profile::finish(timer, "activate_jobs");
                (out, commit)
            })
            .await;
        commit.wait().await;
        #[cfg(feature = "console")]
        self.record_trace_activations(&activated, &worker_for_trace);
        activated
    }

    /// `p`'s leader so the activation lock is committed to the log and applied on
    /// every replica's engine actor (keeping followers in lockstep for a later
    /// `CompleteJob`). Only the leader activates; a non-leader replica returns
    /// empty (the partition's actual leader runs its own dispatch). After the
    /// commit, the activated jobs are projected for the worker by a read on the
    /// leader's engine actor (the same copy the log was applied to).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn activate_on_raft(
        &self,
        p: u64,
        job_type: &str,
        worker: &str,
        want: usize,
        timeout: u64,
        fetch_variable: Option<&[String]>,
        with_lease: bool,
    ) -> Vec<ActivatedJobWithIdentity> {
        let _guard = self.activation_guards[p as usize].lock().await;
        let Some(part) = self.raft.get(p) else {
            return Vec::new();
        };
        let node_id = self.engine.topology().node_id as u64;
        if part.raft.metrics().borrow().current_leader != Some(node_id) {
            return Vec::new();
        }
        let Some(handle) = self.engine_handle_for(p) else {
            return Vec::new();
        };
        // A single logical instant drives both the command (job-lock deadlines)
        // and the journal apply, so leader and followers mint identical state.
        let now = now_millis();
        // Replicated activation journals `JobActivated`, so the declared read-set
        // (`fetchVariables`) rides the command into the durable event as
        // engine-native read provenance for reification (#986). Empty ⇒ fetch-all
        // (undeclared), keeping the command/event byte-identical.
        let command = Command::activate_jobs_with_options(
            job_type,
            worker,
            want,
            timeout,
            now,
            nanobpmn_engine_core::JobActivationOptions {
                fetch_variables: fetch_variable.unwrap_or_default().to_vec(),
                with_lease,
            },
        );
        let force_durable = self.replicate_activation_for(p);
        let shutdown = crate::shutdown::current();
        let command = match handle
            .with(move |journal| {
                // As in `activate_on`.
                (!shutdown.has_started())
                    .then(|| prepare_activation(journal, command, force_durable))
            })
            .await
        {
            None => return Vec::new(),
            Some(PreparedActivation::Durable(command)) => *command,
            Some(PreparedActivation::Soft(jobs)) => {
                #[cfg(feature = "console")]
                self.record_trace_activations(&jobs, worker);
                return jobs;
            }
        };
        let response = match part.propose_result(command, now).await {
            Ok(r) if r.error.is_none() => r,
            _ => return Vec::new(),
        };
        let granted = granted_activations(&response.events);
        if granted.is_empty() {
            return Vec::new();
        }
        #[cfg(test)]
        JobPark::pause(&BEFORE_PROJECTION).await;
        let activated = Self::project_activated(&handle, granted).await;
        #[cfg(feature = "console")]
        self.record_trace_activations(&activated, worker);
        activated
    }

    /// Reads the jobs of a committed activation for their worker. A later engine
    /// turn than the activation itself: their deadlines may have been moved since.
    /// Another leader may even have given a job to its next worker, so a job that
    /// this activation no longer holds is left out: read by its key alone, it
    /// would carry the next worker's identity, and giving up the failed push would
    /// end that worker's lock (#4902).
    pub(crate) async fn project_activated(
        handle: &DeepthiHandle,
        granted: Vec<(Key, ActivationIdentity)>,
    ) -> Vec<ActivatedJobWithIdentity> {
        handle
            .with(move |journal| {
                let jobs = granted
                    .into_iter()
                    .filter_map(|(key, activation)| {
                        match journal.engine().activation_hold(key, &activation) {
                            ActivationHold::Gone => None,
                            ActivationHold::Soft | ActivationHold::Durable => {
                                journal.resident_activated_job(key)
                            }
                        }
                    })
                    .collect();
                activated_jobs_with_identity(journal, jobs)
            })
            .await
    }

    /// Feeds a batch of just-activated jobs into the console trace projection.
    /// Job activation locks are ephemeral — never journaled or exported — so the
    /// exporter-fed projection cannot observe them; this is the dedicated hook
    /// that lets a trace show `worker` / `queueMs` / `serviceMs` / `attempts`.
    /// Cheap: a `Vec` of key pairs and one mutex-guarded fold, off the journal
    /// commit path. Console builds only.
    #[cfg(feature = "console")]
    pub(crate) fn record_trace_activations(
        &self,
        activated: &[ActivatedJobWithIdentity],
        worker: &str,
    ) {
        if activated.is_empty() {
            return;
        }
        let acts: Vec<(u64, u64)> = activated
            .iter()
            .map(|a| (a.job.instance_key, a.job.key))
            .collect();
        self.trace_store
            .record_activations(&acts, worker, now_millis());
    }
}

/// The job type an equality type filter (a plain value or `$eq`) pins, pushed
/// down into the statistics aggregate (#3949). `None` for any other shape:
/// those are decided by the matcher over the grouped types.
fn job_type_equality(filter: &Option<models::StringFilterProperty>) -> Option<String> {
    match filter {
        Some(models::StringFilterProperty::String(v)) => Some(v.clone()),
        Some(models::StringFilterProperty::AdvancedStringFilter(a)) => a.dollar_eq.clone(),
        None => None,
    }
}

/// The activations a committed `ActivateJobs` granted, as its own events name
/// them.
fn granted_activations(events: &[Event]) -> Vec<(Key, ActivationIdentity)> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::JobActivated {
                job_key,
                worker,
                activated_at: Some(activated_at),
                lease_token,
                ..
            } => Some((
                *job_key,
                ActivationIdentity {
                    worker: worker.clone(),
                    activated_at: *activated_at,
                    lease_token: lease_token.clone(),
                },
            )),
            _ => None,
        })
        .collect()
}

/// Parks a job's activation or release at a point where another leader can take
/// the job (#4902).
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct JobPark {
    pub(crate) reached: std::sync::Arc<tokio::sync::Notify>,
    pub(crate) resume: std::sync::Arc<tokio::sync::Notify>,
}

#[cfg(test)]
impl JobPark {
    async fn pause(at: &'static tokio::task::LocalKey<Self>) {
        if let Ok(park) = at.try_with(Clone::clone) {
            park.reached.notify_one();
            park.resume.notified().await;
        }
    }
}

#[cfg(test)]
tokio::task_local! {
    /// Between a release's last comparison and its proposal.
    pub(crate) static BEFORE_LOCK_END: JobPark;
    /// Between a committed activation and the read of its jobs.
    pub(crate) static BEFORE_PROJECTION: JobPark;
}

#[cfg(test)]
mod job_type_equality_tests {
    use super::*;

    #[test]
    fn pushes_down_only_equality_filters() {
        assert_eq!(job_type_equality(&None), None);
        assert_eq!(
            job_type_equality(&Some(models::StringFilterProperty::String("a".into()))),
            Some("a".to_string())
        );
        let adv: models::AdvancedStringFilter =
            serde_json::from_value(serde_json::json!({"$eq": "b", "$neq": "c"})).unwrap();
        assert_eq!(
            job_type_equality(&Some(models::StringFilterProperty::AdvancedStringFilter(
                adv
            ))),
            Some("b".to_string())
        );
        let like: models::AdvancedStringFilter =
            serde_json::from_value(serde_json::json!({"$like": "b*"})).unwrap();
        assert_eq!(
            job_type_equality(&Some(models::StringFilterProperty::AdvancedStringFilter(
                like
            ))),
            None
        );
    }
}
