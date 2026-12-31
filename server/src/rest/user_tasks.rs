//! User task REST handlers: get, form, assign, unassign, update and complete,
//! and both sides of a mutation forwarded to the partition's leader, with
//! their area-only helpers. Moved verbatim out of `main.rs` (#4171, ADR 0064);
//! the only change is `pub(crate)` on methods that `main.rs`, the generated
//! `stub_impls` or tests outside this module call. The search of this area
//! lives in `search/remaining.rs`.

use crate::*;

/// Whether a user-task update carries an `action` or a non-null `changeset`
/// attribute: Camunda rejects one that does not with `400 INVALID_ARGUMENT`
/// before looking the task up (#2237, observed on 8.10.6).
fn user_task_update_has_data(body: Option<&models::UserTaskUpdateRequest>) -> bool {
    body.and_then(|b| serde_json::to_value(b).ok())
        .is_some_and(|v| nanobpmn_request_diagnostics::user_task_update_has_data(&v))
}

impl ServerImpl {
    pub(crate) async fn assign_user_task_impl(
        &self,
        path_params: &models::AssignUserTaskPathParams,
        body: &models::UserTaskAssignmentRequest,
    ) -> Result<apis::user_task::AssignUserTaskResponse, ()> {
        use apis::user_task::AssignUserTaskResponse as Resp;

        let user_task_key: u64 = match path_params.user_task_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!(
                            "User task key '{}' is not a valid key.",
                            path_params.user_task_key
                        ),
                    ),
                ));
            }
        };

        let assignee = body.assignee.clone();
        // Per the v2 contract, assignment overrides an existing assignee unless
        // the caller explicitly opts out with allowOverride = false.
        let allow_override = match &body.allow_override {
            Some(types::Nullable::Present(v)) => *v,
            _ => true,
        };
        if let Some(node) = self.route_by_leader(user_task_key) {
            let payload = serde_json::to_value(body).ok();
            let (status, detail) = self
                .forward_user_task(
                    node,
                    crate::falcon::UserTaskOp::Assign,
                    user_task_key,
                    payload,
                )
                .await;
            return Ok(match status {
                204 => Resp::Status204_TheUserTask,
                400 => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )),
                404 => Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    detail,
                )),
                409 => Resp::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(
                    rejection(ProblemKind::InvalidState, detail),
                ),
                503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail,
                )),
                504 => Resp::Status504_TheRequestTimedOutBetweenTheGatewayAndTheBroker(problem(
                    "Gateway timeout",
                    504,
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
        let command = Command::AssignUserTask {
            user_task_key,
            assignee,
            allow_override,
        };
        match self.apply_partition_command(user_task_key, command).await {
            Ok(_) => Ok(Resp::Status204_TheUserTask),
            Err((404, detail)) => Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                rejection(ProblemKind::NotFound, detail),
            )),
            Err((409, detail)) => Ok(
                Resp::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                    ProblemKind::InvalidState,
                    detail,
                )),
            ),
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

    pub(crate) async fn complete_user_task_impl(
        &self,
        path_params: &models::CompleteUserTaskPathParams,
        body: &Option<models::UserTaskCompletionRequest>,
    ) -> Result<apis::user_task::CompleteUserTaskResponse, ()> {
        use apis::user_task::CompleteUserTaskResponse as Resp;

        let user_task_key: u64 = match path_params.user_task_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!(
                            "User task key '{}' is not a valid key.",
                            path_params.user_task_key
                        ),
                    ),
                ));
            }
        };

        // Variables the human submits are merged into the instance so they can
        // drive downstream gateway routing.
        if let Some(node) = self.route_by_leader(user_task_key) {
            let payload = serde_json::to_value(body).ok();
            let (status, detail) = self
                .forward_user_task(
                    node,
                    crate::falcon::UserTaskOp::Complete,
                    user_task_key,
                    payload,
                )
                .await;
            return Ok(match status {
                204 => Resp::Status204_TheUserTaskWasCompletedSuccessfully,
                400 => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )),
                404 => Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    detail,
                )),
                409 => Resp::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(
                    rejection(ProblemKind::InvalidState, detail),
                ),
                503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail,
                )),
                504 => Resp::Status504_TheRequestTimedOutBetweenTheGatewayAndTheBroker(problem(
                    "Gateway timeout",
                    504,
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
        let variables = body
            .as_ref()
            .and_then(|b| b.variables.as_ref())
            .and_then(|v| match v {
                types::Nullable::Present(map) => Some(from_object_map(map)),
                types::Nullable::Null => None,
            })
            .unwrap_or_default();

        let command = Command::complete_user_task_with(user_task_key, variables);
        match self.apply_partition_command(user_task_key, command).await {
            Ok(_) => {
                // Completing a user task advances the token, which may create a
                // following job: wake any long-pollers.
                self.signal_jobs_available();
                Ok(Resp::Status204_TheUserTaskWasCompletedSuccessfully)
            }
            Err((404, detail)) => Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                rejection(ProblemKind::NotFound, detail),
            )),
            Err((409, detail)) => Ok(
                Resp::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                    ProblemKind::InvalidState,
                    detail,
                )),
            ),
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

    /// Returns a single user task from the read model by key.
    pub(crate) async fn get_user_task_impl(
        &self,
        path_params: &models::GetUserTaskPathParams,
    ) -> Result<apis::user_task::GetUserTaskResponse, ()> {
        use apis::user_task::GetUserTaskResponse as Resp;

        let user_task_key: u64 = match path_params.user_task_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!(
                            "User task key '{}' is not a valid key.",
                            path_params.user_task_key
                        ),
                    ),
                ));
            }
        };

        // #2704: a get of a user task the caller cannot read is `403`.
        let visible = self.user_task_read_scope().await;
        let forbidden = || Resp::Status403_Forbidden(crate::read_authz::user_task_forbidden());
        match self.store.user_task(user_task_key) {
            Some(task) if !nanobpmn_search::user_task::user_task_visible(&visible, &task) => {
                Ok(forbidden())
            }
            Some(task) => Ok(Resp::Status200_TheUserTaskIsSuccessfullyReturned(
                user_task_result(
                    &task,
                    &readstore::RootResolver::new(|k| self.store.process_instance(k)),
                ),
            )),
            None => {
                if let Some(node) = self.read_route(user_task_key) {
                    let (status, body) = self
                        .forward_get(node, crate::falcon::ReadKind::UserTask, user_task_key)
                        .await;
                    return Ok(match (status, body) {
                        (200, Some(b)) => match decode_peer_body::<models::UserTaskResult>(b) {
                            Ok(r) if !crate::read_authz::user_task_result_visible(&visible, &r) => {
                                forbidden()
                            }
                            Ok(r) => Resp::Status200_TheUserTaskIsSuccessfullyReturned(r),
                            Err(e) => {
                                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                                    problem("Peer error", 500, e.to_string()),
                                )
                            }
                        },
                        (404, _) => {
                            Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(rejection(
                                ProblemKind::NotFound,
                                format!("No user task with key {user_task_key}."),
                            ))
                        }
                        (s, _) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                            problem(
                                "Peer error",
                                500,
                                format!("peer node {node} returned status {s}"),
                            ),
                        ),
                    });
                }
                Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!("No user task with key {user_task_key}."),
                    ),
                ))
            }
        }
    }

    /// The form linked to a user task (Camunda `GetUserTaskForm`). Resolves the
    /// task's `form_key` (set at creation from its `zeebe:formDefinition formId`)
    /// to the deployed form. Returns 204 when the task exists but declares no
    /// form, and 404 when no such task exists.
    pub(crate) async fn get_user_task_form_impl(
        &self,
        path_params: &models::GetUserTaskFormPathParams,
    ) -> Result<apis::user_task::GetUserTaskFormResponse, ()> {
        use apis::user_task::GetUserTaskFormResponse as Resp;

        let user_task_key: u64 = match path_params.user_task_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_NotFound(rejection(
                    ProblemKind::NotFound,
                    format!(
                        "User task key '{}' is not a valid key.",
                        path_params.user_task_key
                    ),
                )));
            }
        };

        // Resolve the task's form key: locally first, then from the owning node
        // for a task on a remote partition (forms are replicated to every node,
        // so the form itself is always resolvable locally once we know its key).
        // #2704: the form of a user task the caller cannot read is `403`,
        // as the task get is.
        let visible = self.user_task_read_scope().await;
        let forbidden = || Resp::Status403_Forbidden(crate::read_authz::user_task_forbidden());
        let form_key: Option<u64> = match self.store.user_task(user_task_key) {
            Some(task) if !nanobpmn_search::user_task::user_task_visible(&visible, &task) => {
                return Ok(forbidden());
            }
            Some(task) => task.form_key,
            None => {
                if let Some(node) = self.read_route(user_task_key) {
                    let (status, body) = self
                        .forward_get(node, crate::falcon::ReadKind::UserTask, user_task_key)
                        .await;
                    match (status, body) {
                        (200, Some(b)) => match decode_peer_body::<models::UserTaskResult>(b) {
                            Ok(r) if !crate::read_authz::user_task_result_visible(&visible, &r) => {
                                return Ok(forbidden());
                            }
                            Ok(r) => match r.form_key {
                                types::Nullable::Present(fk) => match fk.0.parse::<u64>() {
                                    Ok(k) => Some(k),
                                    // A peer that reports a non-numeric form key
                                    // is corrupted or schema-incompatible;
                                    // surface it as a 500 rather than silently
                                    // masking it as "found, no form" (204).
                                    Err(_) => {
                                        return Ok(
                                            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                                                problem(
                                                    "Peer error",
                                                    500,
                                                    format!(
                                                        "peer node {node} returned a non-numeric form key '{}'",
                                                        fk.0
                                                    ),
                                                ),
                                            ),
                                        );
                                    }
                                },
                                types::Nullable::Null => None,
                            },
                            Err(e) => {
                                return Ok(
                                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                                        problem("Peer error", 500, e.to_string()),
                                    ),
                                );
                            }
                        },
                        (404, _) => {
                            return Ok(Resp::Status404_NotFound(rejection(
                                ProblemKind::NotFound,
                                format!("No user task with key {user_task_key}."),
                            )));
                        }
                        (s, _) => {
                            return Ok(
                                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                                    problem(
                                        "Peer error",
                                        500,
                                        format!("peer node {node} returned status {s}"),
                                    ),
                                ),
                            );
                        }
                    }
                } else {
                    return Ok(Resp::Status404_NotFound(rejection(
                        ProblemKind::NotFound,
                        format!("No user task with key {user_task_key}."),
                    )));
                }
            }
        };

        match form_key {
            Some(fk) => match self.store.form_by_key(fk) {
                Some(row) => Ok(Resp::Status200_TheFormIsSuccessfullyReturned(form_result(
                    &row,
                ))),
                // The task references a form key that is not (yet) projected:
                // treat as "found, no form" rather than a hard error.
                None => Ok(Resp::Status204_TheUserTaskWasFound),
            },
            None => Ok(Resp::Status204_TheUserTaskWasFound),
        }
    }

    /// Clears a user task's assignee.
    pub(crate) async fn unassign_user_task_impl(
        &self,
        path_params: &models::UnassignUserTaskPathParams,
    ) -> Result<apis::user_task::UnassignUserTaskResponse, ()> {
        use apis::user_task::UnassignUserTaskResponse as Resp;

        let user_task_key: u64 = match path_params.user_task_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!(
                            "User task key '{}' is not a valid key.",
                            path_params.user_task_key
                        ),
                    ),
                ));
            }
        };

        if let Some(node) = self.route_by_leader(user_task_key) {
            let (status, detail) = self
                .forward_user_task(
                    node,
                    crate::falcon::UserTaskOp::Unassign,
                    user_task_key,
                    None,
                )
                .await;
            return Ok(match status {
                204 => Resp::Status204_TheUserTaskWasUnassignedSuccessfully,
                400 => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )),
                404 => Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    detail,
                )),
                409 => Resp::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(
                    rejection(ProblemKind::InvalidState, detail),
                ),
                503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail,
                )),
                504 => Resp::Status504_TheRequestTimedOutBetweenTheGatewayAndTheBroker(problem(
                    "Gateway timeout",
                    504,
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
        let command = Command::unassign_user_task(user_task_key);
        match self.apply_partition_command(user_task_key, command).await {
            Ok(_) => Ok(Resp::Status204_TheUserTaskWasUnassignedSuccessfully),
            Err((404, detail)) => Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                rejection(ProblemKind::NotFound, detail),
            )),
            Err((409, detail)) => Ok(
                Resp::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                    ProblemKind::InvalidState,
                    detail,
                )),
            ),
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

    /// Updates a user task's attributes (candidate groups/users, due/follow-up
    /// date, priority) from the request changeset.
    pub(crate) async fn update_user_task_impl(
        &self,
        path_params: &models::UpdateUserTaskPathParams,
        body: &Option<models::UserTaskUpdateRequest>,
    ) -> Result<apis::user_task::UpdateUserTaskResponse, ()> {
        use apis::user_task::UpdateUserTaskResponse as Resp;

        let user_task_key: u64 = match path_params.user_task_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!(
                            "User task key '{}' is not a valid key.",
                            path_params.user_task_key
                        ),
                    ),
                ));
            }
        };

        // Camunda validates the request before resolving the task (#2237).
        if !user_task_update_has_data(body.as_ref()) {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                nanobpmn_request_diagnostics::USER_TASK_UPDATE_NO_DATA.to_string(),
            )));
        }

        if let Some(node) = self.route_by_leader(user_task_key) {
            let payload = serde_json::to_value(body).ok();
            let (status, detail) = self
                .forward_user_task(
                    node,
                    crate::falcon::UserTaskOp::Update,
                    user_task_key,
                    payload,
                )
                .await;
            return Ok(match status {
                204 => Resp::Status204_TheUserTaskWasUpdatedSuccessfully,
                400 => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )),
                404 => Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    detail,
                )),
                409 => Resp::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(
                    rejection(ProblemKind::InvalidState, detail),
                ),
                503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    detail,
                )),
                504 => Resp::Status504_TheRequestTimedOutBetweenTheGatewayAndTheBroker(problem(
                    "Gateway timeout",
                    504,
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

        // Translate the REST changeset into the engine changeset. A `Present`
        // value sets the attribute; an explicit `Null` resets it (empty list /
        // cleared date); an absent field leaves it unchanged.
        let changeset = body
            .as_ref()
            .and_then(|b| b.changeset.as_ref())
            .and_then(|cs| match cs {
                types::Nullable::Present(cs) => Some(cs),
                types::Nullable::Null => None,
            });

        let to_list = |n: &Option<types::Nullable<Vec<String>>>| match n {
            Some(types::Nullable::Present(v)) => Some(v.clone()),
            Some(types::Nullable::Null) => Some(Vec::new()),
            None => None,
        };
        let to_priority = |n: &Option<types::Nullable<u8>>| match n {
            Some(types::Nullable::Present(p)) => Some(*p as i32),
            _ => None,
        };

        // Dates are spec `ClearableDateTime`s: `null`/absent preserves, the
        // empty string clears (one canonical decoder, shared with the wasm engine).
        let dates = changeset.map(|cs| {
            Ok::<_, String>((
                nanobpmn_search::convert::clearable_date("dueDate", &cs.due_date)?,
                nanobpmn_search::convert::clearable_date("followUpDate", &cs.follow_up_date)?,
            ))
        });
        let (due_date, follow_up_date) = match dates.transpose() {
            Ok(d) => d.unwrap_or_default(),
            Err(detail) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid data",
                    400,
                    detail,
                )));
            }
        };
        let engine_changeset = match changeset {
            Some(cs) => nanobpmn_engine_core::UserTaskChangeset {
                candidate_groups: to_list(&cs.candidate_groups),
                candidate_users: to_list(&cs.candidate_users),
                due_date,
                follow_up_date,
                priority: to_priority(&cs.priority),
            },
            None => nanobpmn_engine_core::UserTaskChangeset::default(),
        };

        let command = Command::update_user_task(user_task_key, engine_changeset);
        match self.apply_partition_command(user_task_key, command).await {
            Ok(_) => Ok(Resp::Status204_TheUserTaskWasUpdatedSuccessfully),
            Err((404, detail)) => Ok(Resp::Status404_TheUserTaskWithTheGivenKeyWasNotFound(
                rejection(ProblemKind::NotFound, detail),
            )),
            Err((409, detail)) => Ok(
                Resp::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(rejection(
                    ProblemKind::InvalidState,
                    detail,
                )),
            ),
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

    /// Peer-side of user-task forwarding: re-applies the original REST mutation
    /// locally (the forward targets the partition's current leader, so the
    /// per-handler `route_by_leader` check resolves Local — no forwarding loop
    /// in the stable post-election state) and reports the REST status plus an
    /// optional problem detail. The gateway maps the status back to its typed
    /// response.
    pub(crate) async fn apply_user_task_forwarded(
        &self,
        op: crate::falcon::UserTaskOp,
        user_task_key: &str,
        payload: Option<serde_json::Value>,
    ) -> (u16, Option<String>) {
        use crate::falcon::UserTaskOp;
        let key = user_task_key.to_string();
        match op {
            UserTaskOp::Assign => {
                use apis::user_task::AssignUserTaskResponse as R;
                let body: models::UserTaskAssignmentRequest = match payload {
                    Some(v) => match serde_json::from_value(v) {
                        Ok(b) => b,
                        Err(e) => return (400, Some(e.to_string())),
                    },
                    None => return (400, Some("missing assignment payload".to_string())),
                };
                let path = models::AssignUserTaskPathParams { user_task_key: key };
                match self.assign_user_task_impl(&path, &body).await {
                    Ok(R::Status204_TheUserTask) => (204, None),
                    Ok(R::Status404_TheUserTaskWithTheGivenKeyWasNotFound(p)) => {
                        forwarded_problem(404, p)
                    }
                    Ok(R::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(p)) => {
                        forwarded_problem(409, p)
                    }
                    Ok(R::Status503_TheServiceIsCurrentlyUnavailable(p)) => {
                        forwarded_problem(503, p)
                    }
                    Ok(R::Status504_TheRequestTimedOutBetweenTheGatewayAndTheBroker(p)) => {
                        forwarded_problem(504, p)
                    }
                    Ok(R::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)) => {
                        forwarded_problem(500, p)
                    }
                    Ok(R::Status400_TheProvidedDataIsNotValid(p)) => forwarded_problem(400, p),
                    Err(()) => (500, None),
                }
            }
            UserTaskOp::Complete => {
                use apis::user_task::CompleteUserTaskResponse as R;
                let body: Option<models::UserTaskCompletionRequest> = match payload {
                    Some(v) => match serde_json::from_value(v) {
                        Ok(b) => Some(b),
                        Err(e) => return (400, Some(e.to_string())),
                    },
                    None => None,
                };
                let path = models::CompleteUserTaskPathParams { user_task_key: key };
                match self.complete_user_task_impl(&path, &body).await {
                    Ok(R::Status204_TheUserTaskWasCompletedSuccessfully) => (204, None),
                    Ok(R::Status404_TheUserTaskWithTheGivenKeyWasNotFound(p)) => {
                        forwarded_problem(404, p)
                    }
                    Ok(R::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(p)) => {
                        forwarded_problem(409, p)
                    }
                    Ok(R::Status503_TheServiceIsCurrentlyUnavailable(p)) => {
                        forwarded_problem(503, p)
                    }
                    Ok(R::Status504_TheRequestTimedOutBetweenTheGatewayAndTheBroker(p)) => {
                        forwarded_problem(504, p)
                    }
                    Ok(R::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)) => {
                        forwarded_problem(500, p)
                    }
                    Ok(R::Status400_TheProvidedDataIsNotValid(p)) => forwarded_problem(400, p),
                    Err(()) => (500, None),
                }
            }
            UserTaskOp::Unassign => {
                use apis::user_task::UnassignUserTaskResponse as R;
                let path = models::UnassignUserTaskPathParams { user_task_key: key };
                match self.unassign_user_task_impl(&path).await {
                    Ok(R::Status204_TheUserTaskWasUnassignedSuccessfully) => (204, None),
                    Ok(R::Status404_TheUserTaskWithTheGivenKeyWasNotFound(p)) => {
                        forwarded_problem(404, p)
                    }
                    Ok(R::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(p)) => {
                        forwarded_problem(409, p)
                    }
                    Ok(R::Status503_TheServiceIsCurrentlyUnavailable(p)) => {
                        forwarded_problem(503, p)
                    }
                    Ok(R::Status504_TheRequestTimedOutBetweenTheGatewayAndTheBroker(p)) => {
                        forwarded_problem(504, p)
                    }
                    Ok(R::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)) => {
                        forwarded_problem(500, p)
                    }
                    Ok(R::Status400_TheProvidedDataIsNotValid(p)) => forwarded_problem(400, p),
                    Err(()) => (500, None),
                }
            }
            UserTaskOp::Update => {
                use apis::user_task::UpdateUserTaskResponse as R;
                let body: Option<models::UserTaskUpdateRequest> = match payload {
                    Some(v) => match serde_json::from_value(v) {
                        Ok(b) => Some(b),
                        Err(e) => return (400, Some(e.to_string())),
                    },
                    None => None,
                };
                let path = models::UpdateUserTaskPathParams { user_task_key: key };
                match self.update_user_task_impl(&path, &body).await {
                    Ok(R::Status204_TheUserTaskWasUpdatedSuccessfully) => (204, None),
                    Ok(R::Status404_TheUserTaskWithTheGivenKeyWasNotFound(p)) => {
                        forwarded_problem(404, p)
                    }
                    Ok(R::Status409_TheUserTaskWithTheGivenKeyIsInTheWrongStateCurrently(p)) => {
                        forwarded_problem(409, p)
                    }
                    Ok(R::Status503_TheServiceIsCurrentlyUnavailable(p)) => {
                        forwarded_problem(503, p)
                    }
                    Ok(R::Status504_TheRequestTimedOutBetweenTheGatewayAndTheBroker(p)) => {
                        forwarded_problem(504, p)
                    }
                    Ok(R::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)) => {
                        forwarded_problem(500, p)
                    }
                    Ok(R::Status400_TheProvidedDataIsNotValid(p)) => forwarded_problem(400, p),
                    Err(()) => (500, None),
                }
            }
        }
    }

    /// Forwards a user-task by-key mutation to the peer owning the task's
    /// partition. `payload` is the original REST request body JSON. Returns the
    /// peer's `(status, detail)`; the gateway handler maps it to its typed
    /// response.
    pub(crate) async fn forward_user_task(
        &self,
        node: u32,
        op: crate::falcon::UserTaskOp,
        user_task_key: u64,
        payload: Option<serde_json::Value>,
    ) -> (u16, String) {
        match self.peer_link(node).await {
            Ok(link) => match link
                .forward_user_task(op, user_task_key.to_string(), payload)
                .await
            {
                Ok(r) => (
                    r.status,
                    r.body
                        .and_then(|v| v.as_str().map(|s| s.to_string()))
                        .unwrap_or_default(),
                ),
                // A post-send failure has an unknown outcome (the owner may
                // have applied the mutation): 504, not the auto-retried 503
                // (#2093). Pre-send failures stay the retryable 503.
                Err(e) => (e.command_http_status(), e.to_string()),
            },
            Err((s, m)) => (s, m),
        }
    }
}
