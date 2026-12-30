//! Message, signal and conditional REST handlers: `publishMessage`,
//! `correlateMessage`, `broadcastSignal` and `evaluateConditionals`, with
//! their area-only helpers. Moved verbatim out of `main.rs` (#4177, ADR 0064);
//! the only change is `pub(crate)` on moved items. The message subscription
//! searches live in `search/`, and the cluster fan-outs shared with other
//! callers (`publish_message_cluster`, `broadcast_signal_cluster`,
//! `apply_or_forward_instance_less_create`) stay in `main.rs`.

use crate::*;

/// The `processInstances` of a `/v2/conditionals/evaluation` response: one
/// reference per root process instance the evaluation created (#932), in the
/// engine's deterministic creation order.
pub(crate) fn conditional_start_instances(
    events: &[Event],
) -> Vec<models::ProcessInstanceReference> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::ProcessInstanceCreated {
                instance_key,
                process_definition_key,
                parent_process_instance_key: None,
                ..
            } => Some(models::ProcessInstanceReference::new(
                models::ProcessDefinitionKey(process_definition_key.to_string()),
                models::ProcessInstanceKey(instance_key.to_string()),
            )),
            _ => None,
        })
        .collect()
}

impl ServerImpl {
    /// Publishes a message and correlates it to any matching open subscriptions.
    /// nanobpmn does not buffer messages (no TTL/dedup): the message is minted,
    /// correlated to every matching open subscription, then dropped. Always
    /// returns 200 with the minted message key.
    pub(crate) async fn publish_message_impl(
        &self,
        body: &models::MessagePublicationRequest,
    ) -> Result<apis::message::PublishMessageResponse, ()> {
        use apis::message::PublishMessageResponse as Resp;
        if let Some(detail) = self
            .reject_tenant_when_multi_tenancy_disabled(body.tenant_id.as_deref(), "Publish Message")
            .await
        {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            )));
        }

        let correlation_key = body.correlation_key.clone().unwrap_or_default();
        let variables = wire_variables(body.variables.as_ref());

        let body_name = body.name.clone();
        // Zeebe buffering (#1943): `timeToLive` (REST default 0 — never
        // buffer) and `messageId` ride every publish hop to the engine.
        let time_to_live = match body.time_to_live.map(u64::try_from).transpose() {
            Ok(ttl) => ttl,
            Err(_) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    "timeToLive must not be negative".to_string(),
                )));
            }
        };
        let buffering = MessageBuffering {
            synchronous_correlation: false,
            time_to_live,
            message_id: body.message_id.clone(),
            deadline: None,
        };
        // The synced spec's `MessagePublicationRequest` has no
        // `operationReference` yet (it arrives with the camunda#67491
        // re-sync); the request-mapping seam passes `None` until then.
        let (message_key, _instance) = match self
            .publish_message_cluster(
                body_name,
                correlation_key,
                variables,
                body.business_id.clone(),
                None,
                buffering,
            )
            .await
        {
            Ok(correlated) => correlated,
            // A `messageId` still buffered for this name + correlation key
            // (Zeebe ALREADY_EXISTS).
            Err(CorrelateError::Engine(
                e @ (EngineError::MessageAlreadyExists { .. }
                | EngineError::MessageRetryMismatch { .. }),
            )) => {
                return Ok(Resp::Status409_AMessageWithTheSameMessageIdIsStillBuffered(
                    rejection(ProblemKind::AlreadyExists, e.to_string()),
                ));
            }
            Err(CorrelateError::Rejected(409, detail)) => {
                return Ok(Resp::Status409_AMessageWithTheSameMessageIdIsStillBuffered(
                    rejection(ProblemKind::AlreadyExists, detail),
                ));
            }
            // The engine's authorization refusal (#4084). No typed 403
            // variant: the FORBIDDEN problem in the 500 variant is answered
            // as 403 by the `engine_forbidden` layer (#2828).
            Err(CorrelateError::Rejected(403, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                        ProblemKind::Forbidden,
                        detail,
                    )),
                );
            }
            // A definite refusal by a partition that applied nothing (#2609).
            Err(CorrelateError::Rejected(status, detail)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    correlate_rejection(status, detail),
                ));
            }
            Err(
                e @ (CorrelateError::SubscriptionOpenPending
                | CorrelateError::CorrelationUndelivered),
            ) => {
                return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    e.to_string(),
                )));
            }
            // A target refused or failed after another may have correlated
            // (#3454 review): an unknown outcome, never a 200 or a 404.
            Err(e @ CorrelateError::PartialCorrelation) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Unknown correlation outcome",
                        500,
                        e.to_string(),
                    )),
                );
            }
            // An out-of-range businessId (the only engine correlation failure).
            // An authorization denial keeps its 403 (#3440).
            Err(CorrelateError::Engine(e)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    correlate_rejection(
                        engine_forbidden::engine_status(&e).unwrap_or(400),
                        e.to_string(),
                    ),
                ));
            }
        };

        // No key means this node owns no target partition and every owning peer
        // was unreachable, so the publish reached nowhere: report 503 rather
        // than fabricating a key for a publication that did not happen.
        let Some(message_key) = message_key else {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                "could not reach a node owning a target partition for the message; retry"
                    .to_string(),
            )));
        };

        // Correlation may have advanced a token onto a service task, creating a
        // new activatable job: wake any long-pollers.
        self.signal_jobs_available();

        let result = models::MessagePublicationResult::new(
            "<default>".to_string(),
            models::MessageKey(message_key.to_string()),
        );
        Ok(Resp::Status200_TheMessageWasPublished(result))
    }

    /// `POST /v2/signals/broadcast` (#2168): broadcasts a signal to every open
    /// signal subscription on every partition of the cluster and returns the
    /// broadcast's one signal key. Signals are not buffered: a broadcast with
    /// no matching subscription is accepted and dropped. 503 when no
    /// partition could be reached to apply it.
    pub(crate) async fn broadcast_signal_impl(
        &self,
        body: &models::SignalBroadcastRequest,
    ) -> Result<apis::signal::BroadcastSignalResponse, ()> {
        use apis::signal::BroadcastSignalResponse as Resp;
        if let Some(detail) = self
            .reject_tenant_when_multi_tenancy_disabled(
                body.tenant_id.as_deref(),
                "Broadcast Signal",
            )
            .await
        {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            )));
        }
        // Nano is single-tenant: a broadcast scoped to any other tenant cannot
        // be honoured, and signal start events CREATE instances, so reject it
        // rather than broadcast unscoped across `<default>` (#932 class).
        if let Some(other) = body.tenant_id.as_deref().filter(|t| *t != "<default>") {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!(
                    "Tenant '{other}' is not supported: this engine is single-tenant \
                     and only broadcasts signals for tenant '<default>'."
                ),
            )));
        }
        let variables = wire_variables(body.variables.as_ref());
        // A payload nested past the stored-depth bound is a definite
        // validation rejection on every partition (#2390): refuse it here with
        // a 400 before the fan-out, which would otherwise read the first
        // partition's refusal as an ambiguous apply and answer 500
        // "outcome unknown" although nothing was applied (#2390 review). The
        // check is the engine's own (`Command::payload_value_too_deep`), on
        // the same keyless command the fan-out's first apply carries.
        let first_apply = nanobpmn_engine_core::Command::BroadcastSignal {
            signal_name: body.signal_name.clone(),
            variables: falcon::to_engine_vars(variables.clone()),
            signal_key: None,
        };
        if first_apply.payload_value_too_deep() {
            let e = EngineError::ValueTooDeep {
                max: nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH,
            };
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                e.to_string(),
            )));
        }
        // Detached from this cancellable request (#4575): a client that hangs
        // up mid fan-out must not leave the signal on some partitions only.
        let server = self.clone();
        let signal_name = body.signal_name.clone();
        let outcome = nano_server_storage::caller_scope::spawn(async move {
            server
                .broadcast_signal_cluster(signal_name, variables, None)
                .await
        })
        .await
        .unwrap_or_else(|e| {
            tracing::error!(
                signal_name = %body.signal_name,
                "signal broadcast task ended, so any partition may lack the signal: {e}"
            );
            SignalBroadcastOutcome {
                signal_key: None,
                indeterminate: true,
                rejected: None,
            }
        });
        let signal_key = match outcome.reply() {
            SignalBroadcastReply::Delivered(key) => key,
            // Confirmed non-delivery: nothing committed, a retry is safe.
            SignalBroadcastReply::NotDelivered => {
                return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    "could not reach a node leading any partition for the signal; retry"
                        .to_string(),
                )));
            }
            // A definite refusal applied nothing anywhere (#2609).
            // The engine's authorization refusal (#4084): no typed 403
            // variant, so the FORBIDDEN problem rides the 500 variant and the
            // `engine_forbidden` layer answers it as 403 (#2828).
            SignalBroadcastReply::Rejected(403, detail) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                        ProblemKind::Forbidden,
                        detail,
                    )),
                );
            }
            SignalBroadcastReply::Rejected(_, detail) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )));
            }
            // A partition may have committed under a key it never returned: a
            // retry could fire an already-delivered boundary again, so report
            // the unknown outcome without advising one (mirrors the create
            // path, #1582).
            SignalBroadcastReply::Unknown => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Signal outcome unknown",
                        500,
                        signal_broadcast::OUTCOME_UNKNOWN_DETAIL.to_string(),
                    )),
                );
            }
        };
        // Correlation may have advanced a token onto a service task, creating a
        // new activatable job: wake any long-pollers.
        self.signal_jobs_available();
        Ok(Resp::Status200_TheSignalWasBroadcast(
            models::SignalBroadcastResult {
                tenant_id: nanobpmn_engine_core::DEFAULT_TENANT.to_string(),
                signal_key: models::SignalKey(signal_key.to_string()),
            },
        ))
    }

    /// Rolling-upgrade gate of correlation authorization (#3454): a
    /// synchronous correlation always carries
    /// `CorrelateMessage::synchronous_correlation`, which a peer without
    /// [`FEATURE_MESSAGE_CORRELATION_AUTHZ`](nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_AUTHZ)
    /// would authorize as a publication. Until every peer advertises it the
    /// correlation is refused 503 (retryable), whatever the policy: deciding
    /// from a policy read here would race an enforcement change landing
    /// before the command applies, so it is never sent without the flag.
    pub(crate) async fn correlation_authz_ready(&self) -> Result<(), String> {
        if self
            .peers
            .all_peers_support(
                nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_AUTHZ,
            )
            .await
        {
            return Ok(());
        }
        Err(
            "message correlation unavailable: a peer does not support correlation \
             authorization yet (rolling upgrade in progress) or is unreachable"
                .to_string(),
        )
    }

    /// Correlates a message to a matching open subscription. Unlike
    /// [`Self::publish_message_impl`], returns 404 when nothing correlates, and
    /// reports the first correlated process instance.
    pub(crate) async fn correlate_message_impl(
        &self,
        body: &models::MessageCorrelationRequest,
    ) -> Result<apis::message::CorrelateMessageResponse, ()> {
        use apis::message::CorrelateMessageResponse as Resp;

        let correlation_key = body.correlation_key.clone().unwrap_or_default();
        let variables = wire_variables(body.variables.as_ref());

        let body_name = body.name.clone();
        // `MessageCorrelationRequest` has no `operationReference` in the synced
        // spec yet (it arrives with the camunda#67491 re-sync) — `None` here.
        // #3454: authorized against the matched process, not
        // `MESSAGE:CREATE`.
        if let Err(detail) = self.correlation_authz_ready().await {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                detail,
            )));
        }
        let (message_key, correlated_instance) = match self
            .publish_message_cluster(
                body_name,
                correlation_key,
                variables,
                body.business_id.clone(),
                None,
                MessageBuffering {
                    synchronous_correlation: true,
                    ..MessageBuffering::default()
                },
            )
            .await
        {
            Ok(correlated) => correlated,
            // The caller lacks the matched process's permission (#3454),
            // refused by a partition that applied nothing.
            Err(CorrelateError::Rejected(403, detail)) => {
                return Ok(Resp::Status403_Forbidden(rejection(
                    ProblemKind::Forbidden,
                    detail,
                )));
            }
            // A definite refusal by a partition that applied nothing (#2609).
            Err(CorrelateError::Rejected(status, detail)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    correlate_rejection(status, detail),
                ));
            }
            Err(
                e @ (CorrelateError::SubscriptionOpenPending
                | CorrelateError::CorrelationUndelivered),
            ) => {
                return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    e.to_string(),
                )));
            }
            // A target refused or failed after another may have correlated
            // (#3454 review): an unknown outcome, never a 200 or a 404.
            Err(e @ CorrelateError::PartialCorrelation) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Unknown correlation outcome",
                        500,
                        e.to_string(),
                    )),
                );
            }
            // An out-of-range businessId (the only engine correlation failure).
            // An authorization denial keeps its 403 (#3440).
            Err(CorrelateError::Engine(e)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    correlate_rejection(
                        engine_forbidden::engine_status(&e).unwrap_or(400),
                        e.to_string(),
                    ),
                ));
            }
        };
        // No key means this node owns no target partition and every owning peer
        // was unreachable, so the correlation reached nowhere: report 503 rather
        // than a 404 (which would wrongly claim nothing matched).
        let Some(message_key) = message_key else {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                "could not reach a node owning a target partition for the message; retry"
                    .to_string(),
            )));
        };
        // A message correlates either to an existing instance's open subscription
        // (MessageCorrelated) or, via a message start event, by creating a new
        // instance (ProcessInstanceCreated). Either way it correlated to an
        // instance; report the first matched instance key.

        match correlated_instance {
            Some(instance_key) => {
                // Correlation may have advanced a token onto a service task,
                // creating a new activatable job: wake any long-pollers.
                self.signal_jobs_available();
                let result = models::MessageCorrelationResult::new(
                    "<default>".to_string(),
                    models::MessageKey(message_key.to_string()),
                    models::ProcessInstanceKey(instance_key.to_string()),
                );
                Ok(Resp::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(result))
            }
            None => Ok(Resp::Status404_NotFound(rejection(
                ProblemKind::NotFound,
                format!(
                    "No open subscription matched message '{}' with the given correlation key.",
                    body.name
                ),
            ))),
        }
    }

    /// `POST /v2/conditionals/evaluation` — evaluate root-level conditional start
    /// events against the supplied variable context (#932). The engine command
    /// [`Command::EvaluateConditionalStartEvents`] considers the latest version
    /// of every deployed process (or exactly the version named by
    /// `processDefinitionKey`) and creates one process instance — seeded with
    /// the variables — per root-level conditional start event whose condition
    /// evaluates to `true`. Each created instance is reported in
    /// `processInstances`; the list is empty when no condition is satisfied. A
    /// `processDefinitionKey` that does not resolve to a deployed definition
    /// maps to a `404`.
    pub(crate) async fn evaluate_conditionals_impl(
        &self,
        body: &models::ConditionalEvaluationInstruction,
    ) -> Result<apis::conditional::EvaluateConditionalsResponse, ()> {
        use apis::conditional::EvaluateConditionalsResponse as Resp;
        if let Some(detail) = self
            .reject_tenant_when_multi_tenancy_disabled(
                body.tenant_id.as_deref(),
                "Evaluate Conditionals",
            )
            .await
        {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            )));
        }

        // Nano is single-tenant: every definition and instance belongs to
        // `<default>`. A request scoped to any other tenant cannot be honoured,
        // so reject it rather than execute an unscoped create that would start
        // instances outside the requested tenant (spec/conditionals.yaml).
        let tenant_id = match body.tenant_id.as_deref() {
            None | Some("<default>") => "<default>".to_string(),
            Some(other) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    format!(
                        "Tenant '{other}' is not supported: this engine is single-tenant \
                         and only evaluates conditional start events for tenant '<default>'."
                    ),
                )));
            }
        };

        if let Some(pdk) = body.process_definition_key.as_ref() {
            // Distinguish a malformed (non-numeric) key from a well-formed but
            // unknown one so clients get a clear message, mirroring
            // `get_process_definition_xml_impl`. Both still map to 404.
            let detail = match pdk.0.parse::<u64>() {
                Err(_) => Some(format!(
                    "Process definition key '{}' is not a valid key.",
                    pdk.0
                )),
                Ok(key) if self.store.process_definition_by_key(key).is_none() => {
                    Some(format!("No process definition with key {key}."))
                }
                Ok(_) => None,
            };
            if let Some(detail) = detail {
                return Ok(
                    Resp::Status404_TheProcessDefinitionWasNotFoundForTheGivenProcessDefinitionKey(
                        rejection(ProblemKind::NotFound, detail),
                    ),
                );
            }
        }

        // An evaluation may create instances, so it is subject to the same
        // create admission policy as `createProcessInstance`: shed under
        // backpressure, backlog overload or a drain halt.
        if let Some(message) = self.create_admission_shed() {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(problem(
                "RESOURCE_EXHAUSTED",
                503,
                message,
            )));
        }

        let variables = from_object_map(&body.variables);
        // Charge the create accounting from admission until the write has been
        // applied, and run apply + follow-up routing in a detached owner task
        // (#1582): a cancelled caller must neither release the charge early nor
        // leave a persisted instance whose cross-partition follow-ups nobody
        // routes.
        let accounting = CreateAccounting::enter(self, engine_vars_bytes(&variables));
        let command = Command::EvaluateConditionalStartEvents {
            variables,
            process_definition_key: body
                .process_definition_key
                .as_ref()
                .and_then(|pdk| pdk.0.parse::<u64>().ok()),
        };
        let server = self.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        nano_server_storage::caller_scope::spawn(async move {
            // Applies locally (routing follow-ups before answering), or —
            // when this gateway leads no partition — forwards to a partition
            // leader, which routes them itself (#3680).
            let outcome = server
                .apply_or_forward_instance_less_create(command, Some(accounting))
                .await;
            let _ = tx.send(outcome);
        });
        let outcome = rx
            .await
            .unwrap_or_else(|_| Err((500, "conditional evaluation task aborted".to_string())));
        let events = match outcome {
            Ok(outcome) => outcome.events,
            Err((status, detail)) => {
                return Ok(match status {
                    // No typed 403 variant: the FORBIDDEN problem in the 500
                    // variant is answered as 403 by `engine_forbidden` (#2828).
                    403 => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        rejection(ProblemKind::Forbidden, detail),
                    ),
                    404 => Resp::Status404_TheProcessDefinitionWasNotFoundForTheGivenProcessDefinitionKey(
                        rejection(ProblemKind::NotFound, detail),
                    ),
                    400 => Resp::Status400_TheProvidedDataIsNotValid(rejection(ProblemKind::InvalidArgument,
                        detail,
                    )),
                    503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(ProblemKind::Unavailable, detail)),
                    _ => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        problem("Internal error", 500, detail),
                    ),
                });
            }
        };
        let process_instances = conditional_start_instances(&events);

        Ok(Resp::Status200_SuccessfullyEvaluatedRoot(
            models::EvaluateConditionalResult::new(
                models::ConditionalEvaluationKey(next_stateless_key().to_string()),
                tenant_id,
                process_instances,
            ),
        ))
    }
}
