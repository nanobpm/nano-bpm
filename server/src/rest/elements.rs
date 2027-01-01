//! Element-scoped REST handlers: `getElementInstance`,
//! `createElementInstanceVariables`, `getVariable`,
//! `activateAdHocSubProcessActivities`, the agent instance endpoints
//! (`/v2/agent-instances`) and `evaluateExpression`, with their area-only
//! helpers. Moved verbatim out of `main.rs` (#4178, ADR 0064); the only change
//! is `pub(crate)` on moved methods. The searches live in `search/`, and code
//! with other callers (`set_variables_core`, `element_instance_result`, the
//! peer-frame entries `apply_ad_hoc_activation_forwarded` and
//! `agent_instance_forwarded`) stays in `main.rs`.

use crate::*;

/// Builds the engine `ActivateAdHocActivities` command (#614 gap 3) from the
/// external REST body, converting each activate-element reference (id + optional
/// seed variables) into an engine `AdHocActivateElement`.
fn adhoc_activation_command(
    ad_hoc_instance_key: Key,
    body: &models::AdHocSubProcessActivateActivitiesInstruction,
) -> Command {
    let activate_elements = body
        .elements
        .iter()
        .map(|el| AdHocActivateElement {
            element_id: el.element_id.clone(),
            variables: el
                .variables
                .as_ref()
                .map(from_object_map)
                .unwrap_or_default(),
        })
        .collect();
    Command::ActivateAdHocActivities {
        ad_hoc_instance_key,
        activate_elements,
        cancel_remaining: body.cancel_remaining_instances.unwrap_or(false),
    }
}

// ---------------------------------------------------------------------------
// Agent-instance (`/v2/agent-instances`, Camunda 8.10) mappers.
// ---------------------------------------------------------------------------

fn agent_create_http_error(
    status: u16,
    detail: String,
) -> apis::agent_instance::CreateAgentInstanceResponse {
    use apis::agent_instance::CreateAgentInstanceResponse as Resp;
    // A 409 here is a duplicate resource: Camunda's `ALREADY_EXISTS`, not the
    // status-derived `INVALID_STATE` (#1799).
    let title = if status == 409 {
        "ALREADY_EXISTS"
    } else {
        "Agent instance creation rejected"
    };
    let problem = problem(title, status, detail);
    match status {
        400 => Resp::Status400_TheProvidedDataIsNotValid(problem),
        404 => {
            Resp::Status404_TheElementInstanceKeyDoesNotCorrespondToAnActiveElementInstance(problem)
        }
        409 => Resp::Status409_AnAgentInstanceAlreadyExistsForTheGivenElementInstance(problem),
        // Preserve the retryable leadership-race 503 so agent writes stay
        // retryable during leader turnover (spec/agent-instances.yaml).
        503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(problem),
        _ => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem),
    }
}

fn agent_update_http_error(
    status: u16,
    detail: String,
) -> apis::agent_instance::UpdateAgentInstanceResponse {
    use apis::agent_instance::UpdateAgentInstanceResponse as Resp;
    let problem = problem("Agent instance update rejected", status, detail);
    match status {
        400 => Resp::Status400_TheProvidedDataIsNotValid(problem),
        404 => Resp::Status404_TheAgentInstanceWithTheGivenKeyWasNotFound(problem),
        409 => Resp::Status409_TheAgentInstanceHasAConflictingActiveWriter(problem),
        // Preserve the retryable leadership-race 503 so agent writes stay
        // retryable during leader turnover (spec/agent-instances.yaml).
        503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(problem),
        _ => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem),
    }
}

impl ServerImpl {
    /// `PUT /v2/element-instances/{elementInstanceKey}/variables` — merge
    /// variables into a scope so an operator can correct the data behind an
    /// incident before resolving it. The path key addresses the target scope:
    /// pass the process-instance key for instance-level variables, or an
    /// element-instance key to target a nested (element) scope. `local`
    /// follows Zeebe semantics — `local=true` writes strictly into the
    /// addressed scope, `local=false` propagates upward to the process instance.
    pub(crate) async fn create_element_instance_variables_impl(
        &self,
        path_params: &models::CreateElementInstanceVariablesPathParams,
        body: &models::SetVariableRequest,
    ) -> Result<apis::element_instance::CreateElementInstanceVariablesResponse, ()> {
        use apis::element_instance::CreateElementInstanceVariablesResponse as Resp;

        let scope_key: u64 = match path_params.element_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid key",
                    400,
                    format!(
                        "Element instance key '{}' is not a valid key.",
                        path_params.element_instance_key
                    ),
                )));
            }
        };

        let variables = wire_variables(Some(&body.variables)).unwrap_or_default();
        let local = body.local.unwrap_or(false);
        // Camunda `SetVariableRequest.operationReference` (#1606).
        let operation_reference = body.operation_reference;

        Ok(
            match self
                .set_variables_core(scope_key, variables, local, operation_reference)
                .await
            {
                SetVariablesOutcome::Updated => Resp::Status204_TheVariablesWereUpdated,
                SetVariablesOutcome::ScopeNotFound(detail) => {
                    Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        detail,
                    ))
                }
                SetVariablesOutcome::Unavailable(detail) => {
                    Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                        ProblemKind::Unavailable,
                        detail,
                    ))
                }
                SetVariablesOutcome::Forbidden(detail) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                        ProblemKind::Forbidden,
                        detail,
                    ))
                }
                SetVariablesOutcome::Internal(detail) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Internal error",
                        500,
                        detail,
                    ))
                }
            },
        )
    }

    pub(crate) async fn get_element_instance_impl(
        &self,
        path_params: &models::GetElementInstancePathParams,
    ) -> Result<apis::element_instance::GetElementInstanceResponse, ()> {
        use apis::element_instance::GetElementInstanceResponse as Resp;

        let key: u64 = match path_params.element_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheElementInstanceWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!(
                            "Element instance key '{}' is not a valid key.",
                            path_params.element_instance_key
                        ),
                    )),
                );
            }
        };

        // #2704: an element instance of a process the caller cannot read is
        // `403`.
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        let forbidden = || Resp::Status403_Forbidden(ReadFamily::ProcessInstance.forbidden());
        let result = self.store.element_instance(key);
        if result.is_none()
            && let Some(node) = self.read_route(key)
        {
            let (status, body) = self
                .forward_get(node, crate::falcon::ReadKind::ElementInstance, key)
                .await;
            return Ok(match (status, body) {
                (200, Some(b)) => match decode_peer_body::<models::ElementInstanceResult>(b) {
                    Ok(r)
                        if !visible.is_all()
                            && !matches!(&r.process_definition_id,
                            types::Nullable::Present(p) if visible.admits(p)) =>
                    {
                        forbidden()
                    }
                    Ok(r) => Resp::Status200_TheElementInstanceIsSuccessfullyReturned(r),
                    Err(e) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        problem("Peer error", 500, e.to_string()),
                    ),
                },
                (404, _) => {
                    Resp::Status404_TheElementInstanceWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!("No element instance with key {key}."),
                    ))
                }
                (s, _) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Peer error",
                        500,
                        format!("peer node {node} returned status {s}"),
                    ))
                }
            });
        }
        match result {
            Some(row) if !visible.admits(&row.process_definition_id) => Ok(forbidden()),
            Some(row) => Ok(Resp::Status200_TheElementInstanceIsSuccessfullyReturned(
                element_instance_result(
                    &row,
                    &readstore::RootResolver::new(|k| self.store.process_instance(k)),
                ),
            )),
            None => Ok(
                Resp::Status404_TheElementInstanceWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No element instance with key {key}."),
                )),
            ),
        }
    }

    /// The external "activate ad-hoc activities" endpoint (#614 gap 3, Zeebe
    /// `AdHocSubProcessInstructionActivateProcessor` — REST
    /// `POST /element-instances/ad-hoc-activities/{key}/activation`): activate
    /// named tools on a running ad-hoc container without completing its agent
    /// job. Owner-routed like every other by-key write; the owner applies the
    /// engine `ActivateAdHocActivities` command and maps NOT_FOUND (unknown
    /// container key or unknown element id) to 404.
    pub(crate) async fn activate_ad_hoc_sub_process_activities_impl(
        &self,
        path_params: &models::ActivateAdHocSubProcessActivitiesPathParams,
        body: &models::AdHocSubProcessActivateActivitiesInstruction,
    ) -> Result<apis::ad_hoc_sub_process::ActivateAdHocSubProcessActivitiesResponse, ()> {
        use apis::ad_hoc_sub_process::ActivateAdHocSubProcessActivitiesResponse as Resp;

        let container_key: u64 = match path_params.ad_hoc_sub_process_instance_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheAd(rejection(
                    ProblemKind::NotFound,
                    format!(
                        "Ad-hoc sub-process instance key '{}' is not a valid key.",
                        path_params.ad_hoc_sub_process_instance_key
                    ),
                )));
            }
        };

        // The container element-instance key shares its process instance's
        // partition; forward to that partition's owner in a cluster.
        if let Some(node) = self.route_by_leader(container_key) {
            let payload = serde_json::to_value(body).ok();
            let (status, detail) = self
                .forward_ad_hoc_activation(node, container_key, payload)
                .await;
            return Ok(match status {
                204 => Resp::Status204_TheAd,
                404 => Resp::Status404_TheAd(rejection(ProblemKind::NotFound, detail)),
                400 => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )),
                503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail,
                )),
                s => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    engine_forbidden::or_forbidden(
                        s,
                        if detail.is_empty() {
                            format!("peer node {node} returned status {s}")
                        } else {
                            detail
                        },
                        |d| problem("Peer error", 500, d),
                    ),
                ),
            });
        }

        let command = adhoc_activation_command(container_key, body);
        match self.apply_partition_command(container_key, command).await {
            Ok(_) => Ok(Resp::Status204_TheAd),
            Err((404, detail)) => Ok(Resp::Status404_TheAd(rejection(
                ProblemKind::NotFound,
                detail,
            ))),
            Err((400, detail)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            ))),
            Err((503, detail)) => Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                detail,
            ))),
            Err((status, detail)) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    engine_forbidden::internal_or_forbidden(status, detail),
                ),
            ),
        }
    }

    /// Forwards an ad-hoc activate-activities mutation to the peer owning the
    /// container's partition and maps its answer to `(status, detail)`.
    async fn forward_ad_hoc_activation(
        &self,
        node: u32,
        container_key: u64,
        payload: Option<serde_json::Value>,
    ) -> (u16, String) {
        match self.peer_link(node).await {
            Ok(link) => match link
                .forward_ad_hoc_activation(container_key.to_string(), payload)
                .await
            {
                Ok(r) => (
                    r.status,
                    r.body
                        .and_then(|v| v.as_str().map(|s| s.to_string()))
                        .unwrap_or_default(),
                ),
                Err(e) => (e.write_http_status(false), e.to_string()),
            },
            Err((s, m)) => (s, m),
        }
    }

    /// `POST /v2/agent-instances` — create an engine-native agent instance on the
    /// AI-Agent element instance named by the request. Wires to the S3
    /// [`Command::CreateAgentInstance`] processor; the created instance's dedicated
    /// key is read back from the emitted `AgentInstanceCreated` event.
    pub(crate) async fn create_agent_instance_impl(
        &self,
        body: &models::AgentInstanceCreationRequest,
    ) -> Result<apis::agent_instance::CreateAgentInstanceResponse, ()> {
        // Client-edge entry (the generated trait dispatches here): count a
        // deprecated legacy lease-name use against the migration metric.
        self.create_agent_instance_inner(body, true).await
    }

    /// Peer-side entry for a request forwarded from another node
    /// ([`agent_instance_forwarded`]). The forwarding gateway already counted any
    /// legacy lease-name use at the client edge, so the owning peer reconciles
    /// *without* counting — otherwise every forwarded request that carries the
    /// legacy `jobLease` spelling (kept for mixed-version peers) is counted twice
    /// (#1283).
    pub(crate) async fn create_agent_instance_forwarded_impl(
        &self,
        body: &models::AgentInstanceCreationRequest,
    ) -> Result<apis::agent_instance::CreateAgentInstanceResponse, ()> {
        self.create_agent_instance_inner(body, false).await
    }

    async fn create_agent_instance_inner(
        &self,
        body: &models::AgentInstanceCreationRequest,
        count_legacy: bool,
    ) -> Result<apis::agent_instance::CreateAgentInstanceResponse, ()> {
        use apis::agent_instance::CreateAgentInstanceResponse as Resp;

        let job_lease_token = match reconcile_lease_token_counted(
            body.job_lease_token.clone(),
            body.job_lease.clone(),
            count_legacy,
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
        // The request -> command conversion shared with engine-wasm (#1941).
        let create =
            match nanobpmn_agent_command::create_agent_instance(body, job_lease_token.as_deref()) {
                Ok(create) => create,
                Err(r) => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                        r.title, 400, r.detail,
                    )));
                }
            };
        let element_instance_key = create.element_instance_key;
        if let Some(node) = self.route_by_leader(element_instance_key) {
            // Forward the resolved lease token under BOTH the canonical
            // `jobLeaseToken` and the deprecated legacy `jobLease` spelling. The
            // legacy spelling keeps a mixed-version rolling upgrade working: a
            // newer gateway can route to an older peer whose request model only
            // knows the pre-rename `jobLease`, which would otherwise reject the
            // forwarded request as missing its lease. The owning peer reconciles
            // via `create_agent_instance_forwarded_impl` (count = false), so
            // carrying the legacy spelling does not double-count the migration
            // metric — the gateway already counted the client's use above (#1283).
            let mut forwarded_body = body.clone();
            forwarded_body.job_lease_token = job_lease_token.clone();
            forwarded_body.job_lease = job_lease_token.clone();
            let forwarded = self
                .forward_agent_request(node, None, &forwarded_body)
                .await;
            return Ok(match forwarded {
                Ok(response) => response,
                Err((status, detail)) => agent_create_http_error(status, detail),
            });
        }
        let submitted_ids = create.submitted_ids();
        let command = create.into_command();

        let outcome = self
            .apply_partition_command(element_instance_key, command)
            .await;
        match outcome {
            Ok((events, commit)) => {
                commit.wait().await;
                let agent_instance_key = created_agent_instance_key(&events);
                let created_history =
                    created_history_from_events(&events, submitted_ids).ok_or(())?;
                match agent_instance_key {
                    Some(key) => Ok(Resp::Status200_TheAgentInstanceWasCreated(
                        models::AgentInstanceCreationResult::new(
                            models::AgentInstanceKey(key.to_string()),
                            created_history,
                        ),
                    )),
                    None => Ok(
                        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                            "Agent instance not created",
                            500,
                            "The create command emitted no AgentInstanceCreated event.".to_string(),
                        )),
                    ),
                }
            }
            Err((status, detail)) => Ok(agent_create_http_error(status, detail)),
        }
    }

    /// `GET /v2/agent-instances/{agentInstanceKey}` — return a single agent
    /// instance from the S4 read model, or 404 when unknown.
    pub(crate) async fn get_agent_instance_impl(
        &self,
        path_params: &models::GetAgentInstancePathParams,
    ) -> Result<apis::agent_instance::GetAgentInstanceResponse, ()> {
        use apis::agent_instance::GetAgentInstanceResponse as Resp;
        use nanobpmn_search::get::Lookup;

        let lookup =
            nanobpmn_search::get::get_agent_instance(&path_params.agent_instance_key, |k| {
                self.store.try_agent_instance(k)
            })
            .map_err(|_| ())?;
        // #4136: an agent of a process the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        Ok(match lookup {
            Lookup::Found(r) if !visible.admits(&r.process_definition_id) => {
                Resp::Status403_Forbidden(ReadFamily::ProcessInstance.forbidden())
            }
            Lookup::Found(r) => Resp::Status200_TheAgentInstanceIsSuccessfullyReturned(r),
            Lookup::NotFound { title, detail } => {
                Resp::Status404_TheAgentInstanceWithTheGivenKeyWasNotFound(problem(
                    title, 404, detail,
                ))
            }
            Lookup::Invalid { title, detail } => {
                Resp::Status400_TheProvidedDataIsNotValid(problem(title, 400, detail))
            }
        })
    }

    /// `PATCH /v2/agent-instances/{agentInstanceKey}` — advance an agent
    /// instance's status and append a batch of history turns. Wires to the S3
    /// [`Command::UpdateAgentInstance`] processor; the ownership fields the 8.10
    /// request omits are resolved on the engine thread against primary state, and
    /// the created history keys are read back from the emitted events.
    pub(crate) async fn update_agent_instance_impl(
        &self,
        path_params: &models::UpdateAgentInstancePathParams,
        body: &models::AgentInstanceUpdateRequest,
    ) -> Result<apis::agent_instance::UpdateAgentInstanceResponse, ()> {
        // Client-edge entry: count a deprecated legacy lease-name use.
        self.update_agent_instance_inner(path_params, body, true)
            .await
    }

    /// Peer-side entry for a forwarded update ([`agent_instance_forwarded`]).
    /// Reconciles without counting — the forwarding gateway already counted the
    /// client's legacy lease-name use (#1283).
    pub(crate) async fn update_agent_instance_forwarded_impl(
        &self,
        path_params: &models::UpdateAgentInstancePathParams,
        body: &models::AgentInstanceUpdateRequest,
    ) -> Result<apis::agent_instance::UpdateAgentInstanceResponse, ()> {
        self.update_agent_instance_inner(path_params, body, false)
            .await
    }

    async fn update_agent_instance_inner(
        &self,
        path_params: &models::UpdateAgentInstancePathParams,
        body: &models::AgentInstanceUpdateRequest,
        count_legacy: bool,
    ) -> Result<apis::agent_instance::UpdateAgentInstanceResponse, ()> {
        use apis::agent_instance::UpdateAgentInstanceResponse as Resp;

        let job_lease_token = match reconcile_lease_token_counted(
            body.job_lease_token.clone(),
            body.job_lease.clone(),
            count_legacy,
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
        // The request -> command conversion shared with engine-wasm (#1941).
        let update = match nanobpmn_agent_command::update_agent_instance(
            &path_params.agent_instance_key,
            body,
            job_lease_token.as_deref(),
        ) {
            Ok(update) => update,
            Err(r) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    r.title, 400, r.detail,
                )));
            }
        };
        let agent_instance_key = update.agent_instance_key;
        if let Some(node) = self.route_by_leader(agent_instance_key) {
            // Forward the resolved lease token under BOTH spellings — canonical
            // `jobLeaseToken` and the deprecated legacy `jobLease` — so a
            // mixed-version rolling upgrade keeps working (an older peer only
            // knows the pre-rename `jobLease`). The owning peer reconciles via
            // `update_agent_instance_forwarded_impl` (count = false), so the
            // legacy spelling is not double-counted — the gateway already counted
            // the client's use above (#1283).
            let mut forwarded_body = body.clone();
            forwarded_body.job_lease_token = job_lease_token.clone();
            forwarded_body.job_lease = job_lease_token.clone();
            let forwarded = self
                .forward_agent_request(node, Some(agent_instance_key.to_string()), &forwarded_body)
                .await;
            return Ok(match forwarded {
                Ok(response) => response,
                Err((status, detail)) => agent_update_http_error(status, detail),
            });
        }
        let submitted_ids = update.submitted_ids();

        let Some(handle) = self.engine_handle_for(partition_of(agent_instance_key)) else {
            return Ok(agent_update_http_error(
                404,
                "Agent instance partition not found.".into(),
            ));
        };
        let command = handle
            .with(move |engine| {
                let (element_id, process_instance_key) = engine
                    .agent_instance_ownership(agent_instance_key)
                    .ok_or(EngineError::AgentInstanceNotFound { agent_instance_key })?;
                let command = update.into_command(element_id, process_instance_key);
                Ok(command)
            })
            .await;
        let command = match command {
            Ok(command) => command,
            Err(error) => {
                let (status, detail) = crate::raft::engine_error_status(&error);
                return Ok(agent_update_http_error(status, detail));
            }
        };
        let outcome = self
            .apply_partition_command(agent_instance_key, command)
            .await;

        match outcome {
            Ok((events, commit)) => {
                commit.wait().await;
                // Correlate each emitted AgentHistoryCreated to its submitted item
                // in request order; the processor emits them in submission order.
                let created_history = match created_history_from_events(&events, submitted_ids) {
                    Some(v) => v,
                    // No emitted event correlates to some submitted item: the
                    // processor produced fewer AgentHistoryCreated events than
                    // submitted turns. Returning a synthetic "0" key would 200
                    // with a meaningless key, so fail the request instead.
                    None => {
                        return Ok(
                            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                                problem(
                                    "Agent instance update incomplete",
                                    500,
                                    "The update emitted fewer history events than submitted \
                                     turns; no key exists for at least one submitted item."
                                        .to_string(),
                                ),
                            ),
                        );
                    }
                };
                Ok(Resp::Status200_TheAgentInstanceWasUpdatedSuccessfully(
                    models::AgentInstanceUpdateResult::new(created_history),
                ))
            }
            Err((status, detail)) => Ok(agent_update_http_error(status, detail)),
        }
    }

    async fn forward_agent_request<T: serde::Serialize, R: serde::de::DeserializeOwned>(
        &self,
        node: u32,
        agent_instance_key: Option<String>,
        body: &T,
    ) -> Result<R, (u16, String)> {
        let body = serde_json::to_value(body).map_err(|error| (500, error.to_string()))?;
        let response = self
            .peer_link(node)
            .await?
            .forward_agent_instance(agent_instance_key, body)
            .await
            .map_err(|error| (error.http_status(), error.to_string()))?;
        if !is_ok_status(response.status) {
            return Err((response.status, peer_detail(&response)));
        }
        serde_json::from_value(
            response
                .body
                .ok_or((502, "Peer response missing.".into()))?,
        )
        .map_err(|error| (502, error.to_string()))
    }

    /// Returns a single variable by its (read-model assigned) key, with its full
    /// untruncated value.
    pub(crate) async fn get_variable_impl(
        &self,
        path_params: &models::GetVariablePathParams,
    ) -> Result<apis::variable::GetVariableResponse, ()> {
        use apis::variable::GetVariableResponse as Resp;

        let key: u64 = match path_params.variable_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_NotFound(rejection(
                    ProblemKind::NotFound,
                    format!(
                        "Variable key '{}' is not a valid key.",
                        path_params.variable_key
                    ),
                )));
            }
        };

        // #2704: a get of a variable of an instance the caller cannot read is
        // `403`.
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        let forbidden = || Resp::Status403_Forbidden(ReadFamily::ProcessInstance.forbidden());
        match self.store.variable(key) {
            // Authorize the row being returned by its own process id (the
            // same check `search_variables_visible` applies), never a
            // second read of the instance that may have migrated since.
            Some(v) if !visible.admits(&v.process_definition_id) => Ok(forbidden()),
            Some(v) => Ok(Resp::Status200_TheVariableIsSuccessfullyReturned(
                variable_result(&v),
            )),
            None => {
                if let Some(node) = self.read_route(key) {
                    let (status, body) = self
                        .forward_get(node, crate::falcon::ReadKind::Variable, key)
                        .await;
                    return Ok(match (status, body) {
                        (200, Some(b)) => match crate::read_authz::peer_row_readable(&visible, &b) {
                            Ok(false) => forbidden(),
                            Err(e) => {
                                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                                    problem("Peer error", 500, e),
                                )
                            }
                            Ok(true) => match decode_peer_body::<models::VariableResult>(b) {
                                Ok(r) => Resp::Status200_TheVariableIsSuccessfullyReturned(r),
                                Err(e) => {
                                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                                        problem("Peer error", 500, e.to_string()),
                                    )
                                }
                            },
                        },
                        (404, _) => Resp::Status404_NotFound(rejection(
                            ProblemKind::NotFound,
                            format!("No variable with key {key}."),
                        )),
                        (s, _) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                            problem(
                                "Peer error",
                                500,
                                format!("peer node {node} returned status {s}"),
                            ),
                        ),
                    });
                }
                Ok(Resp::Status404_NotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No variable with key {key}."),
                )))
            }
        }
    }
}

/// The stateless FEEL **expression** and **conditional** evaluation endpoints
/// (Magikcraft/nano-bpm#908). Both carry their own variable context in the
/// request and touch no engine instance state, so they evaluate directly against
/// the embedded FEEL engine ([`nanobpmn_engine_core::feel`]) and never mint
/// durable keys.
impl ServerImpl {
    /// One immutable snapshot of every cluster variable, read from the
    /// replicated engine state in a single actor turn (#1657), so the values an
    /// expression evaluates against and the kinds its provenance is derived
    /// from are always consistent (#1296). The overlay for a tenant layers
    /// globals first, then that tenant's variables (which shadow a same-named
    /// global), matching the engine's resolution.
    #[allow(clippy::type_complexity)]
    async fn cluster_variable_snapshot(
        &self,
    ) -> (
        std::collections::BTreeMap<String, Value>,
        std::collections::HashMap<String, models::ClusterVariableKindEnum>,
        std::collections::HashMap<String, Vec<(String, Value, models::ClusterVariableKindEnum)>>,
    ) {
        let mut globals: std::collections::BTreeMap<String, Value> = Default::default();
        let mut kinds: std::collections::HashMap<String, models::ClusterVariableKindEnum> =
            Default::default();
        let mut tenants: std::collections::HashMap<
            String,
            Vec<(String, Value, models::ClusterVariableKindEnum)>,
        > = Default::default();
        for v in self.cluster_variable_all().await {
            match &v.tenant_id {
                None => {
                    globals.insert(v.name.clone(), v.value.clone());
                    kinds.insert(v.name.clone(), v.kind);
                }
                Some(t) => tenants.entry(t.clone()).or_default().push((
                    v.name.clone(),
                    v.value.clone(),
                    v.kind,
                )),
            }
        }
        (globals, kinds, tenants)
    }

    /// `POST /v2/expression/evaluation` — evaluate a FEEL expression against the
    /// request-body variable context and return its result. An unparseable or
    /// otherwise invalid expression maps to a `400` invalid-argument
    /// `ProblemDetail`, never a `500`.
    pub(crate) async fn evaluate_expression_impl(
        &self,
        body: &models::ExpressionEvaluationRequest,
    ) -> Result<apis::expression::EvaluateExpressionResponse, ()> {
        use apis::expression::EvaluateExpressionResponse as Resp;
        if let Some(detail) = self
            .reject_tenant_when_multi_tenancy_disabled(
                body.tenant_id.as_deref(),
                "Evaluate Expression",
            )
            .await
        {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            )));
        }

        // Capture ONE immutable snapshot of the cluster variables (values and
        // kinds together, under a single lock) so the evaluated values and the
        // provenance derived from them can never race a concurrent
        // create/update/delete (#1296).
        let (globals, mut kinds, tenants) = self.cluster_variable_snapshot().await;

        // The request body's `variables` are the topmost context: these
        // endpoints are stateless, so no process-instance / element-instance
        // scope is resolved here. `Nullable::Null` (an explicit `"variables":
        // null`) and an omitted map both mean "no variables".
        let mut ctx: std::collections::BTreeMap<String, Value> = match body.variables.as_ref() {
            Some(types::Nullable::Present(map)) => from_object_map(map),
            _ => std::collections::BTreeMap::new(),
        };

        // Layer the cluster variables UNDERNEATH the request-body variables (a
        // body variable shadows a same-named cluster variable, matching the
        // engine's instance-shadows-cluster rule): globals first, then the
        // requested tenant's overlay over them (tenant shadows global). The
        // values pass through verbatim — a SECRET_REFERENCE variable's
        // reference text is never resolved here (#1296). The default tenant
        // applies when the request omits `tenantId`.
        let tenant = body
            .tenant_id
            .clone()
            .unwrap_or_else(|| nanobpmn_engine_core::DEFAULT_TENANT.to_string());
        // Which names a request-body variable binds (those shadow any cluster
        // variable and are never trusted carriers).
        let body_bound: std::collections::HashSet<String> = ctx.keys().cloned().collect();
        for (k, v) in &globals {
            ctx.entry(k.clone()).or_insert_with(|| v.clone());
        }
        if let Some(overlay) = tenants.get(&tenant) {
            for (name, value, kind) in overlay {
                // A tenant variable shadows a same-named global for both the
                // value and its kind — unless a body variable already shadows
                // both (a body binding is never a trusted carrier).
                if !body_bound.contains(name.as_str()) {
                    ctx.insert(name.clone(), value.clone());
                    kinds.insert(name.clone(), *kind);
                }
            }
        }

        // The trusted provenance roots are exactly the SECRET_REFERENCE-kind
        // cluster variables visible in this context AND NOT shadowed by a
        // request-body binding (a body variable is never a trusted carrier, even
        // when it shares a name with a SECRET_REFERENCE cluster variable).
        // Provenance is structural and fail-closed (see
        // `eval_with_provenance`): a reference is reported only when the
        // expression's result is structurally a trusted reference — a bare
        // literal path, a direct read of a trusted root, or a list/context
        // literal composed of those.
        let trusted_roots: Vec<String> = kinds
            .iter()
            .filter(|(name, kind)| {
                **kind == models::ClusterVariableKindEnum::SecretReference
                    && ctx.contains_key(*name)
                    && !body_bound.contains(*name)
            })
            .map(|(name, _)| name.clone())
            .collect();

        // Camunda parity (#3208): only an expression with a leading `=` is
        // FEEL; any other value is a static literal that evaluates to its own
        // text, never parsed (so FEEL-invalid text is a 200, not a 400). A
        // literal reads no variable, so it carries no secret provenance.
        if !body.expression.trim_start().starts_with('=') {
            return Ok(Resp::Status200_ExpressionEvaluatedSuccessfully(
                models::ExpressionEvaluationResult {
                    expression: body.expression.clone(),
                    result: types::Nullable::Present(types::Object(serde_json::Value::String(
                        body.expression.clone(),
                    ))),
                    warnings: Vec::new(),
                    referenced_secrets: Vec::new(),
                },
            ));
        }

        // Ad-hoc evaluation is off the replicated apply path, so it opts into
        // the host clock/entropy explicitly (#1663); the builtins fail closed
        // without an installed environment.
        match nanobpmn_engine_core::feel::with_host_env(|| {
            nanobpmn_engine_core::feel::eval_with_provenance(&body.expression, &ctx, trusted_roots)
        }) {
            Ok(evaluated) => Ok(Resp::Status200_ExpressionEvaluatedSuccessfully(
                models::ExpressionEvaluationResult {
                    expression: body.expression.clone(),
                    result: types::Nullable::Present(types::Object(value_to_json(
                        &evaluated.value,
                    ))),
                    warnings: Vec::new(),
                    referenced_secrets: evaluated
                        .referenced_secrets
                        .into_iter()
                        .map(|secret_name| models::ExpressionSecretReferenceItem {
                            store_id: "default".to_string(),
                            secret_name,
                        })
                        .collect(),
                },
            )),
            Err(err) => Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!(
                    "Failed to evaluate expression '{}': {}",
                    body.expression, err
                ),
            ))),
        }
    }
}
