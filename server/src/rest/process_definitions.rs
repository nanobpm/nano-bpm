//! Process definition REST handlers: get, XML, start form, suspend, resume and
//! the instance and message subscription statistics, with both sides of a
//! suspension forwarded to the deploy partition's owner and the other helpers
//! only they use. Moved verbatim out of `main.rs` (#4170, ADR 0064); the only
//! change is `pub(crate)` on items that `main.rs`, the generated `stub_impls`
//! or tests outside this module call. The search of this area lives in
//! `search/process.rs`, its element statistics in `search/element_instances.rs`.

use nano_falcon_protocol::{DefinitionSelection, DefinitionSuspensionOutcome};

use crate::*;

/// Resolves a [`DefinitionSelection`] against the deploy partition's
/// definition registry, key-ordered. Empty when nothing matches.
pub(crate) fn select_definition_versions(
    state: &nanobpmn_engine_core::State,
    selection: &DefinitionSelection,
) -> Vec<(u64, i32)> {
    let versions = seed_versions(&state.process_versions, &state.processes, |d| d.key);
    match selection {
        DefinitionSelection::Key {
            process_definition_key: key,
        } => versions
            .get(key)
            .map(|d| vec![(d.key, d.version)])
            .unwrap_or_default(),
        DefinitionSelection::Id {
            process_definition_id,
            version,
            tenant_id,
        } => {
            // Nano serves the single default tenant: any other tenant holds no
            // definitions.
            if tenant_id.as_deref().is_some_and(|t| t != "<default>") {
                return Vec::new();
            }
            versions
                .values()
                .filter(|d| d.definition.id == *process_definition_id)
                .filter(|d| version.is_none_or(|v| i64::from(v) == i64::from(d.version)))
                .map(|d| (d.key, d.version))
                .collect()
        }
    }
}

impl ServerImpl {
    /// Serves the verbatim BPMN XML for a deployed process definition
    /// (`getProcessDefinitionXML`). Read from the read model, which projects it
    /// from the journaled `ProcessDeployed` event (so it is durable and the same
    /// on every node). Only the latest version per process id is retained, so an
    /// older version's key yields 404. A definition built programmatically (no
    /// source XML) is reported as 204.
    pub(crate) async fn get_process_definition_xml_impl(
        &self,
        path_params: &models::GetProcessDefinitionXmlPathParams,
    ) -> Result<apis::process_definition::GetProcessDefinitionXmlResponse, ()> {
        use apis::process_definition::GetProcessDefinitionXmlResponse as Resp;

        let key: u64 = match path_params.process_definition_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheProcessDefinitionWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!(
                            "Process definition key '{}' is not a valid key.",
                            path_params.process_definition_key
                        ),
                    )),
                );
            }
        };

        // #2704: a resource the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::ProcessDefinition).await;
        // A key with no metadata row is `404` here, before any XML read: the
        // XML is only ever returned for a row whose id was authorized.
        let Some(row) = self.store.process_definition_by_key(key) else {
            return Ok(
                Resp::Status404_TheProcessDefinitionWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No process definition with key {key}."),
                )),
            );
        };
        if !visible.admits(&row.process_id) {
            return Ok(Resp::Status403_Forbidden(
                ReadFamily::ProcessDefinition.forbidden(),
            ));
        }
        match self.store.process_definition_xml(key) {
            Some(xml) if !xml.is_empty() => {
                Ok(Resp::Status200_TheXMLOfTheProcessDefinitionIsSuccessfullyReturned(xml))
            }
            Some(_) => {
                Ok(Resp::Status204_TheProcessDefinitionWasFoundButDoesNotHaveXML(String::new()))
            }
            None => Ok(
                Resp::Status404_TheProcessDefinitionWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No process definition with key {key}."),
                )),
            ),
        }
    }

    /// Message subscription statistics grouped by process definition (Zeebe
    /// `getProcessDefinitionMessageSubscriptionStatistics`, #2863).
    ///
    /// Aggregates the same rows `searchMessageSubscriptions` returns for the
    /// filter ([`Self::matched_message_subscriptions`]): one item per process
    /// definition key with the count of active subscriptions and of distinct
    /// process instances holding one (definition-scoped start subscriptions
    /// count as subscriptions but belong to no instance). Items are ordered by
    /// process definition key and paged with the forward cursor.
    pub(crate) async fn get_process_definition_message_subscription_statistics_impl(
        &self,
        body: &Option<models::ProcessDefinitionMessageSubscriptionStatisticsQuery>,
    ) -> Result<
        apis::process_definition::GetProcessDefinitionMessageSubscriptionStatisticsResponse,
        (),
    > {
        use apis::process_definition::GetProcessDefinitionMessageSubscriptionStatisticsResponse as Resp;

        // #4136: the scope is part of the filter, before any count.
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        let mut filter = body.as_ref().and_then(|q| q.filter.clone());
        if !visible.is_all() {
            let f = filter.get_or_insert_with(models::MessageSubscriptionFilter::new);
            crate::read_authz::restrict_string_filter(&mut f.process_definition_id, &visible);
        }
        let filter = filter.as_ref();
        let matched = match self.matched_message_subscriptions(
            filter,
            SubscriptionHistory::Exclude,
            !visible.is_all(),
        ) {
            Ok(m) => m,
            Err(n) => return Ok(search::message_subscriptions::narrow_response!(n, Resp)),
        };
        let rows: Vec<(u64, String, Option<u64>)> = matched
            .into_iter()
            // Only open subscriptions are active; a settled `CORRELATED` row
            // (#3211) is history.
            .filter(|e| e.state == models::MessageSubscriptionStateEnum::Created)
            .filter_map(|e| {
                let key = e.process_definition_key.as_deref()?.parse::<u64>().ok()?;
                Some((key, e.process_definition_id, e.process_instance_key))
            })
            .collect();
        let sorted: Vec<(
            u64,
            models::ProcessDefinitionMessageSubscriptionStatisticsResult,
        )> = message_subscription_statistics(rows)
            .into_iter()
            .map(|g| {
                (
                    g.process_definition_key,
                    models::ProcessDefinitionMessageSubscriptionStatisticsResult {
                        process_definition_id: g.process_definition_id,
                        tenant_id: "<default>".to_string(),
                        process_definition_key: models::ProcessDefinitionKey(
                            g.process_definition_key.to_string(),
                        ),
                        process_instances_with_active_subscriptions: g.instances,
                        active_subscriptions: g.subscriptions,
                    },
                )
            })
            .collect();
        let page_request = body
            .as_ref()
            .and_then(|q| q.page.clone())
            .map(models::SearchQueryPageRequest::CursorForwardPagination);
        let page = page_or_400!(
            query::paginate_key_ordered(sorted, page_request.as_ref()),
            Resp
        );
        Ok(
            Resp::Status200_TheProcessDefinitionMessageSubscriptionStatisticsResult(
                models::ProcessDefinitionMessageSubscriptionStatisticsQueryResult::new(
                    page.response,
                    page.items,
                ),
            ),
        )
    }

    /// The start form linked to a process definition (Camunda
    /// `GetStartProcessForm`). Resolves the definition's `start_form_id` (its
    /// start event's `zeebe:formDefinition formId`) to the latest deployed form.
    /// Returns 204 when the process exists but declares no start form, and 404
    /// when no such process definition exists.
    pub(crate) async fn get_start_process_form_impl(
        &self,
        path_params: &models::GetStartProcessFormPathParams,
    ) -> Result<apis::process_definition::GetStartProcessFormResponse, ()> {
        use apis::process_definition::GetStartProcessFormResponse as Resp;

        let key: u64 = match path_params.process_definition_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_NotFound(rejection(
                    ProblemKind::NotFound,
                    format!(
                        "Process definition key '{}' is not a valid key.",
                        path_params.process_definition_key
                    ),
                )));
            }
        };

        // #4136: the start form (or its absence) of a definition the caller
        // cannot read is `403`.
        let visible = self.read_scope(ReadFamily::ProcessDefinition).await;
        // A restricted caller whose lookup finds no definition gets the 404
        // now: a definition deployed before the form lookup below must not
        // bypass this check (fail closed).
        if !visible.is_all() {
            match self.store.process_definition_by_key(key) {
                None => {
                    return Ok(Resp::Status404_NotFound(rejection(
                        ProblemKind::NotFound,
                        format!("No process definition with key {key}."),
                    )));
                }
                Some(definition) if !visible.admits(&definition.process_id) => {
                    return Ok(Resp::Status403_Forbidden(
                        ReadFamily::ProcessDefinition.forbidden(),
                    ));
                }
                Some(_) => {}
            }
        }

        // Process definitions are replicated to every node, so a local lookup is
        // authoritative. `None` => no such definition; `Some(None)` => the
        // definition exists but declares no start form.
        match self.store.process_definition_start_form_id(key) {
            None => Ok(Resp::Status404_NotFound(rejection(
                ProblemKind::NotFound,
                format!("No process definition with key {key}."),
            ))),
            Some(None) => Ok(Resp::Status204_TheProcessWasFound),
            Some(Some(form_id)) => match self.store.form_by_id(&form_id) {
                Some(row) => Ok(Resp::Status200_TheFormIsSuccessfullyReturned(form_result(
                    &row,
                ))),
                // The start form id is declared but no such form is deployed:
                // treat as "found, no form".
                None => Ok(Resp::Status204_TheProcessWasFound),
            },
        }
    }

    /// Applies a process-definition suspend (`suspend = true`) or resume over
    /// the selected versions (#2177, Camunda 8.11). Runs on the deploy
    /// partition's owner like a deployment: the
    /// `ProcessDefinitionSuspensionChanged` events are deployment-class, so they
    /// are journaled on partition 0 and fanned out to every other local
    /// partition, Raft replica and peer exactly as `ProcessDeployed` is — every
    /// partition then rejects a new instance of a suspended version. Serialized
    /// with deployments through `deploy_pipeline`.
    ///
    /// Errors are `(status, detail)`: 400 for a malformed key, 404 when nothing
    /// matches, 503 when shed, or when this node does not own the deploy
    /// partition and the owner cannot take the forward (#2179).
    pub(crate) async fn apply_definition_suspension(
        &self,
        selection: DefinitionSelection,
        suspend: bool,
    ) -> Result<Vec<DefinitionSuspensionOutcome>, (u16, String)> {
        if self.deploy_target_node() != self.engine.topology().node_id {
            return self.forward_definition_suspension(selection, suspend).await;
        }
        self.apply_definition_suspension_local(selection, suspend)
            .await
    }

    /// Apply a definition suspend/resume on this node only; never forwards.
    /// The peer-frame handler calls this, so a forwarded request that lands
    /// on a node which (no longer) owns partition 0 answers 503 naming the
    /// owner instead of forwarding again — two nodes that disagree on the
    /// owner cannot ping-pong the frame (#2179).
    pub(crate) async fn apply_definition_suspension_local(
        &self,
        selection: DefinitionSelection,
        suspend: bool,
    ) -> Result<Vec<DefinitionSuspensionOutcome>, (u16, String)> {
        let owner = self.deploy_target_node();
        if owner != self.engine.topology().node_id {
            return Err((
                503,
                format!(
                    "{}; the owner is node {owner}",
                    crate::deploy_leader_probe::NOT_OWNER_DETAIL_PREFIX
                ),
            ));
        }
        // Admission (#1932): the detached owner task below is bounded by the
        // same `deploy_owners` slots as a deployment; shed with 503 when
        // saturated, and hold the permit through replication.
        let Ok(owner_permit) = self.deploy_owners.clone().try_acquire_owned() else {
            return Err((
                503,
                "Too many deployments are in flight; retry later".to_string(),
            ));
        };
        let owner = self.clone();
        let requested = selection.clone();
        let task = nano_server_storage::caller_scope::spawn(async move {
            let _owner_permit = owner_permit;
            // Detached like the deploy owner (#1855): a cancelled caller must not
            // leave partition 0 changed but the other partitions unreplicated.
            let _serial = owner.deploy_pipeline.clone().lock_owned().await;
            let sel = requested;
            if owner.deploys_through_raft() {
                // Under Raft (#2224) a suspension is a command in partition 0's
                // log, like the deployment itself: every replica of partition 0
                // folds it, none takes it through the in-memory fan-in.
                let Some(handle) = owner.engine_handle_for(0) else {
                    return Err(raft_group_missing(0));
                };
                let targets = handle
                    .with(move |journal: &mut Journal| {
                        select_definition_versions(journal.engine().state(), &sel)
                    })
                    .await;
                let mut events: Vec<Event> = Vec::new();
                let mut outcomes = Vec::with_capacity(targets.len());
                let mut failure: Option<(u16, String)> = None;
                for (key, version) in targets {
                    match owner
                        .propose_partition_command(
                            0,
                            Command::SetProcessDefinitionSuspension {
                                process_definition_key: key,
                                suspended: suspend,
                            },
                            false,
                        )
                        .await
                    {
                        Ok((evs, _commit)) => {
                            outcomes.push(DefinitionSuspensionOutcome {
                                process_definition_key: key,
                                version,
                                changed: !evs.is_empty(),
                            });
                            events.extend(evs.iter().cloned());
                        }
                        Err(e) => {
                            failure = Some(e);
                            break;
                        }
                    }
                }
                #[cfg(test)]
                if owner
                    .crash_before_fanout_for_test
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    return Err((503, "simulated crash before fan-out (#2252)".to_string()));
                }
                let events_empty = events.is_empty();
                if !events_empty {
                    // Every other partition takes the change through its OWN
                    // Raft log (#2284), never an out-of-log install.
                    owner
                        .install_through_partition_logs(&Arc::new(events))
                        .await;
                }
                // An unchanged retry emits no events, so the fan-out above
                // cannot repair partitions a crashed predecessor left behind
                // (#2252): complete this leader term's owed reconcile before
                // answering.
                if events_empty
                    && let Err(msg) = owner.ensure_deployment_logs_repaired_locked().await
                {
                    return Err((503, msg));
                }
                if let Some(err) = failure {
                    return Err(err);
                }
                return Ok(outcomes);
            }
            let applied = owner
                .engine
                .deploy_partition()
                .with(move |journal: &mut Journal| {
                    let targets = select_definition_versions(journal.engine().state(), &sel);
                    let mut events: Vec<Event> = Vec::new();
                    let mut outcomes = Vec::with_capacity(targets.len());
                    let mut commits = Vec::new();
                    // A mid-loop failure must not skip the wait/replicate/broadcast of
                    // the versions already changed (their events are journaled on
                    // partition 0): carry the error out alongside them.
                    let mut failure: Option<(u16, String)> = None;
                    for (key, version) in targets {
                        let (evs, commit) =
                            match journal.apply_command(Command::SetProcessDefinitionSuspension {
                                process_definition_key: key,
                                suspended: suspend,
                            }) {
                                Ok(applied) => applied,
                                Err(e) => {
                                    failure = Some((e.problem_kind().status(), e.to_string()));
                                    break;
                                }
                            };
                        outcomes.push(DefinitionSuspensionOutcome {
                            process_definition_key: key,
                            version,
                            changed: !evs.is_empty(),
                        });
                        events.extend(evs.iter().cloned());
                        commits.push(commit);
                    }
                    (Arc::new(events), commits, outcomes, failure)
                })
                .await;
            let (events, commits, outcomes, failure) = applied;
            for commit in commits {
                commit.wait().await;
            }
            if !events.is_empty() {
                owner.replicate_deployment(&events).await;
                owner.install_into_raft_replicas(&events).await;
                owner.broadcast_deployment(&events, None).await;
            }
            if let Some(err) = failure {
                return Err(err);
            }
            Ok(outcomes)
        });
        let outcomes = match task.await {
            Ok(r) => r?,
            Err(e) => return Err((500, format!("definition suspension task failed: {e}"))),
        };
        if outcomes.is_empty() {
            let what = match &selection {
                DefinitionSelection::Key {
                    process_definition_key: k,
                } => format!("key '{k}'"),
                DefinitionSelection::Id {
                    process_definition_id,
                    version: Some(v),
                    ..
                } => format!("id '{process_definition_id}' and version {v}"),
                DefinitionSelection::Id {
                    process_definition_id,
                    ..
                } => format!("id '{process_definition_id}'"),
            };
            return Err((404, format!("No process definition found with {what}")));
        }
        Ok(outcomes)
    }

    /// Forwards a definition suspend/resume to the deploy-partition owner over
    /// the peer link (#2179), the way `forward_deploy` forwards a deploy.
    /// Rolling-upgrade gate (ADR 0066): an owner that does not advertise
    /// `FEATURE_PROCESS_DEFINITION_SUSPENSION_FORWARD` cannot decode the
    /// frame, so the request is answered 503 naming the owner instead.
    async fn forward_definition_suspension(
        &self,
        selection: DefinitionSelection,
        suspend: bool,
    ) -> Result<Vec<DefinitionSuspensionOutcome>, (u16, String)> {
        let order = self.deploy_forward_order();
        deploy_leader_probe::probe_forward(&order, |owner| {
            self.forward_definition_suspension_to(owner, selection.clone(), suspend)
        })
        .await
    }

    /// One suspension forward attempt to `owner` (#2179, #2245).
    async fn forward_definition_suspension_to(
        &self,
        owner: u32,
        selection: DefinitionSelection,
        suspend: bool,
    ) -> Result<Vec<DefinitionSuspensionOutcome>, (u16, String)> {
        let link = self.peers.link(owner).await.map_err(|e| {
            (
                503,
                format!("deploy-partition owner (node {owner}) unreachable: {e}"),
            )
        })?;
        if !link.supports(
            nano_falcon_protocol::cluster_join::FEATURE_PROCESS_DEFINITION_SUSPENSION_FORWARD,
        ) {
            return Err((
                503,
                format!(
                    "process-definition suspension must be sent to the deploy-partition owner \
                     (node {owner}): it does not accept forwarded requests yet (rolling upgrade \
                     in progress)"
                ),
            ));
        }
        let res = link
            .set_process_definition_suspension(selection, suspend)
            .await
            .map_err(|e| {
                // Suspend/resume is idempotent per version, so an unknown
                // outcome is safe for the client to retry: 503.
                (503, format!("definition suspension forward failed: {e}"))
            })?;
        if res.status != 200 {
            let detail = res
                .body
                .as_ref()
                .and_then(|b| b.as_str().map(str::to_string))
                .unwrap_or_else(|| "definition suspension rejected by owner".to_string());
            return Err((res.status, detail));
        }
        let body = res
            .body
            .ok_or((502u16, "owner returned no suspension body".to_string()))?;
        serde_json::from_value(body)
            .map_err(|e| (502u16, format!("malformed suspension response: {e}")))
    }

    /// Fails closed (503) unless every peer can answer
    /// `ListDefinitionInstances` (#2205). Checked BEFORE the definition is
    /// changed, so an `includeProcessInstances` request never reports success
    /// while skipping the instances on a peer it cannot ask.
    async fn check_definition_instance_listing(&self) -> Result<(), (u16, String)> {
        for node in self.engine.peer_nodes() {
            let link = self.peer_link(node).await.map_err(|(_, m)| {
                (
                    503,
                    format!("includeProcessInstances unavailable: peer {node} unreachable: {m}"),
                )
            })?;
            if !link
                .supports(nano_falcon_protocol::cluster_join::FEATURE_DEFINITION_INSTANCE_LISTING)
            {
                return Err((
                    503,
                    format!(
                        "includeProcessInstances unavailable: peer {node} cannot list its \
                         instances yet (rolling upgrade in progress)"
                    ),
                ));
            }
        }
        Ok(())
    }

    /// The process instances `includeProcessInstances` changes (#2177): every
    /// instance of a selected version that is in the state the transition
    /// leaves (`ACTIVE` for a suspension, `SUSPENDED` for a resumption),
    /// collected from EVERY node's read model (#2205) — each node projects only
    /// its own partitions, so the gateway's view alone misses remote instances.
    /// Any peer that cannot answer fails the collection (503): a retry is safe,
    /// the definition change is idempotent.
    pub(crate) async fn definition_suspension_instance_items(
        &self,
        outcomes: &[DefinitionSuspensionOutcome],
        from: ProcessInstanceState,
    ) -> Result<Vec<BatchItem>, (u16, String)> {
        let def_keys: Vec<u64> = outcomes.iter().map(|o| o.process_definition_key).collect();
        Ok(self
            .cluster_definition_instance_keys(&def_keys, from)
            .await?
            .into_iter()
            .map(BatchItem::process_instance)
            .collect())
    }

    /// The keys of every instance of `def_keys` in state `from` (`ACTIVE` or
    /// `SUSPENDED`), collected from EVERY node's read model (#2205) — each node
    /// projects only its own partitions. Any peer that cannot answer fails the
    /// collection (503).
    async fn cluster_definition_instance_keys(
        &self,
        def_keys: &[u64],
        from: ProcessInstanceState,
    ) -> Result<std::collections::BTreeSet<u64>, (u16, String)> {
        let def_keys: Vec<u64> = def_keys.to_vec();
        let mut all: std::collections::BTreeSet<u64> = self
            .local_definition_instance_keys_blocking(def_keys.clone(), from)
            .await?
            .into_iter()
            .collect();
        let suspended = from == ProcessInstanceState::Suspended;
        let terminating = from == ProcessInstanceState::Terminating;
        for node in self.engine.peer_nodes() {
            let link = self.peer_link(node).await.map_err(|(_, m)| {
                (
                    503,
                    format!("instance collection: peer {node} unreachable: {m}"),
                )
            })?;
            let keys = collect_peer_keys(&link, node, "instance collection", |page| {
                link.list_definition_instances(
                    def_keys.clone(),
                    suspended,
                    terminating,
                    false,
                    page,
                )
            })
            .await?;
            all.extend(keys);
        }
        Ok(all)
    }

    /// `POST /v2/process-definitions/suspension` (`suspendProcessDefinitions`,
    /// Camunda 8.11, #2177): suspends the selected version(s) so no new
    /// instance can be created from them; with `includeProcessInstances`, a
    /// `SUSPEND_PROCESS_INSTANCE` batch operation also suspends their ACTIVE
    /// instances.
    pub(crate) async fn suspend_process_definitions_impl(
        &self,
        body: &models::ProcessDefinitionSuspensionInstruction,
    ) -> Result<apis::process_definition::SuspendProcessDefinitionsResponse, ()> {
        use apis::process_definition::SuspendProcessDefinitionsResponse as Resp;
        use models::ProcessDefinitionSuspensionInstruction as I;
        let (selection, include) = match body {
            I::ProcessDefinitionSuspensionInstructionByKey(b) => {
                let Ok(key) = b.process_definition_key.0.parse::<u64>() else {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        format!(
                            "Process definition key '{}' is not a valid key.",
                            b.process_definition_key.0
                        ),
                    )));
                };
                (
                    DefinitionSelection::Key {
                        process_definition_key: key,
                    },
                    b.include_process_instances,
                )
            }
            I::ProcessDefinitionSuspensionInstructionById(b) => (
                DefinitionSelection::Id {
                    process_definition_id: b.process_definition_id.clone(),
                    version: b.process_definition_version,
                    tenant_id: b.tenant_id.clone(),
                },
                b.include_process_instances,
            ),
        };
        if include.unwrap_or(false)
            && let Err((_, d)) = self.check_definition_instance_listing().await
        {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                d,
            )));
        }
        let outcomes = match self.apply_definition_suspension(selection, true).await {
            Ok(o) => o,
            Err((404, d)) => {
                return Ok(Resp::Status404_NoProcessDefinitionMatchesTheRequest(
                    rejection(ProblemKind::NotFound, d),
                ));
            }
            Err((503, d)) => {
                return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    d,
                )));
            }
            Err((_, d)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Internal error",
                        500,
                        d,
                    )),
                );
            }
        };
        let batch_operation_key = if include.unwrap_or(false) {
            let items = match self
                .definition_suspension_instance_items(&outcomes, ProcessInstanceState::Active)
                .await
            {
                Ok(items) => items,
                Err((_, d)) => {
                    return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                        ProblemKind::Unavailable,
                        d,
                    )));
                }
            };
            let key = self.drive_process_instance_batch(
                models::BatchOperationTypeEnum::SuspendProcessInstance,
                items,
                |server, instance| async move {
                    match server.suspend_instance_core(instance, None).await {
                        TransitionInstanceOutcome::Ok => Ok(()),
                        TransitionInstanceOutcome::Conflict(d)
                        | TransitionInstanceOutcome::NotFound(d)
                        | TransitionInstanceOutcome::Unavailable(d)
                        | TransitionInstanceOutcome::Internal(d)
                        | TransitionInstanceOutcome::Forbidden(d) => Err(d),
                    }
                },
            );
            types::Nullable::Present(key.to_string())
        } else {
            types::Nullable::Null
        };
        let versions = outcomes
            .iter()
            .map(|o| {
                models::ProcessDefinitionSuspensionVersionResult::new(
                    models::ProcessDefinitionKey(o.process_definition_key.to_string()),
                    o.version,
                    if o.changed {
                        "SUSPENDED"
                    } else {
                        "ALREADY_SUSPENDED"
                    }
                    .to_string(),
                )
            })
            .collect();
        Ok(Resp::Status200_TheSuspensionRequestWasAccepted(
            models::ProcessDefinitionSuspensionResult::new(versions, batch_operation_key),
        ))
    }

    /// `POST /v2/process-definitions/resumption` (`resumeProcessDefinitions`,
    /// Camunda 8.11, #2177): resumes the selected version(s) so new instances
    /// can be created again; with `includeProcessInstances`, a
    /// `RESUME_PROCESS_INSTANCE` batch operation also resumes their SUSPENDED
    /// instances.
    pub(crate) async fn resume_process_definitions_impl(
        &self,
        body: &models::ProcessDefinitionResumptionInstruction,
    ) -> Result<apis::process_definition::ResumeProcessDefinitionsResponse, ()> {
        use apis::process_definition::ResumeProcessDefinitionsResponse as Resp;
        use models::ProcessDefinitionResumptionInstruction as I;
        let (selection, include) = match body {
            I::ProcessDefinitionResumptionInstructionByKey(b) => {
                let Ok(key) = b.process_definition_key.0.parse::<u64>() else {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        format!(
                            "Process definition key '{}' is not a valid key.",
                            b.process_definition_key.0
                        ),
                    )));
                };
                (
                    DefinitionSelection::Key {
                        process_definition_key: key,
                    },
                    b.include_process_instances,
                )
            }
            I::ProcessDefinitionResumptionInstructionById(b) => (
                DefinitionSelection::Id {
                    process_definition_id: b.process_definition_id.clone(),
                    version: b.process_definition_version,
                    tenant_id: b.tenant_id.clone(),
                },
                b.include_process_instances,
            ),
        };
        if include.unwrap_or(false)
            && let Err((_, d)) = self.check_definition_instance_listing().await
        {
            return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                d,
            )));
        }
        let outcomes = match self.apply_definition_suspension(selection, false).await {
            Ok(o) => o,
            Err((404, d)) => {
                return Ok(Resp::Status404_NoProcessDefinitionMatchesTheRequest(
                    rejection(ProblemKind::NotFound, d),
                ));
            }
            Err((503, d)) => {
                return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                    ProblemKind::Unavailable,
                    d,
                )));
            }
            Err((_, d)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Internal error",
                        500,
                        d,
                    )),
                );
            }
        };
        let batch_operation_key = if include.unwrap_or(false) {
            let items = match self
                .definition_suspension_instance_items(&outcomes, ProcessInstanceState::Suspended)
                .await
            {
                Ok(items) => items,
                Err((_, d)) => {
                    return Ok(Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                        ProblemKind::Unavailable,
                        d,
                    )));
                }
            };
            let key = self.drive_process_instance_batch(
                models::BatchOperationTypeEnum::ResumeProcessInstance,
                items,
                |server, instance| async move {
                    match server.resume_instance_core(instance, None).await {
                        TransitionInstanceOutcome::Ok => Ok(()),
                        TransitionInstanceOutcome::Conflict(d)
                        | TransitionInstanceOutcome::NotFound(d)
                        | TransitionInstanceOutcome::Unavailable(d)
                        | TransitionInstanceOutcome::Internal(d)
                        | TransitionInstanceOutcome::Forbidden(d) => Err(d),
                    }
                },
            );
            types::Nullable::Present(key.to_string())
        } else {
            types::Nullable::Null
        };
        let versions = outcomes
            .iter()
            .map(|o| {
                models::ProcessDefinitionResumptionVersionResult::new(
                    models::ProcessDefinitionKey(o.process_definition_key.to_string()),
                    o.version,
                    if o.changed {
                        "RESUMED"
                    } else {
                        "ALREADY_RESUMED"
                    }
                    .to_string(),
                )
            })
            .collect();
        Ok(Resp::Status200_TheResumptionRequestWasAccepted(
            models::ProcessDefinitionResumptionResult::new(versions, batch_operation_key),
        ))
    }

    /// Returns a single process definition by its `processDefinitionKey`
    /// (Camunda `getProcessDefinition`). Resolves any deployed version — not just
    /// the latest — since every version is retained and independently
    /// addressable by key. A malformed or unknown key yields 404.
    pub(crate) async fn get_process_definition_impl(
        &self,
        path_params: &models::GetProcessDefinitionPathParams,
    ) -> Result<apis::process_definition::GetProcessDefinitionResponse, ()> {
        use apis::process_definition::GetProcessDefinitionResponse as Resp;

        let key: u64 = match path_params.process_definition_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheProcessDefinitionWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!(
                            "Process definition key '{}' is not a valid key.",
                            path_params.process_definition_key
                        ),
                    )),
                );
            }
        };

        // #2704: a resource the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::ProcessDefinition).await;
        match self.store.process_definition_by_key(key) {
            Some(row) if !visible.admits(&row.process_id) => Ok(Resp::Status403_Forbidden(
                ReadFamily::ProcessDefinition.forbidden(),
            )),
            Some(row) => Ok(Resp::Status200_TheProcessDefinitionIsSuccessfullyReturned(
                process_definition_result(&row),
            )),
            None => Ok(
                Resp::Status404_TheProcessDefinitionWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No process definition with key {key}."),
                )),
            ),
        }
    }

    /// `POST /v2/process-definitions/statistics/process-instances` (#3206):
    /// active process instances grouped by process definition id, with and
    /// without an incident.
    pub(crate) async fn get_process_definition_instance_statistics_impl(
        &self,
        body: &Option<models::ProcessDefinitionInstanceStatisticsQuery>,
    ) -> Result<apis::process_definition::GetProcessDefinitionInstanceStatisticsResponse, ()> {
        use apis::process_definition::GetProcessDefinitionInstanceStatisticsResponse as Resp;
        let instances = match self.active_instance_facts().await {
            Ok(facts) => facts,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        statistics_unavailable(detail),
                    ),
                );
            }
        };
        let mut groups: std::collections::BTreeMap<String, (i64, i64)> =
            std::collections::BTreeMap::new();
        for inst in instances {
            let counts = groups
                .entry(inst.process_definition_id.clone())
                .or_default();
            if inst.has_incident {
                counts.1 += 1;
            } else {
                counts.0 += 1;
            }
        }
        let ids: Vec<String> = groups.keys().cloned().collect();
        let catalogue = match self.definition_catalogue(&ids).await {
            Ok(catalogue) => catalogue,
            Err(detail) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        statistics_unavailable(detail),
                    ),
                );
            }
        };
        let mut items: Vec<models::ProcessDefinitionInstanceStatisticsResult> = groups
            .into_iter()
            .map(|(id, (without, with))| {
                let (latest_name, multiple) = catalogue.latest_name_and_multiple(&id);
                models::ProcessDefinitionInstanceStatisticsResult {
                    process_definition_id: id,
                    tenant_id: nanobpmn_engine_core::DEFAULT_TENANT.to_string(),
                    latest_process_definition_name: latest_name
                        .map_or(types::Nullable::Null, types::Nullable::Present),
                    has_multiple_versions: multiple,
                    active_instances_without_incident_count: without,
                    active_instances_with_incident_count: with,
                }
            })
            .collect();
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::ProcessDefinitionInstanceStatisticsQuerySortRequest| {
                (r.field.clone(), r.order)
            },
        );
        query::sort_items(
            &mut items,
            &sort,
            |r, field| match field {
                "activeInstancesWithIncidentCount" => {
                    query::SortVal::Num(r.active_instances_with_incident_count.into())
                }
                "activeInstancesWithoutIncidentCount" => {
                    query::SortVal::Num(r.active_instances_without_incident_count.into())
                }
                "processDefinitionId" => query::SortVal::Str(r.process_definition_id.clone()),
                _ => query::SortVal::Str(r.process_definition_id.clone()),
            },
            |r| r.process_definition_id.clone(),
        );
        let (page, items) = offset_page(items, body.as_ref().and_then(|q| q.page.as_ref()));
        Ok(Resp::Status200_TheProcessDefinitionInstanceStatisticResult(
            models::ProcessDefinitionInstanceStatisticsQueryResult::new(page, items),
        ))
    }

    /// `POST /v2/process-definitions/statistics/process-instances-by-version`
    /// (#3206): the active process instances of one process definition id,
    /// grouped by version, with and without an incident.
    pub(crate) async fn get_process_definition_instance_version_statistics_impl(
        &self,
        body: &models::ProcessDefinitionInstanceVersionStatisticsQuery,
    ) -> Result<apis::process_definition::GetProcessDefinitionInstanceVersionStatisticsResponse, ()>
    {
        use apis::process_definition::GetProcessDefinitionInstanceVersionStatisticsResponse as Resp;
        let tenant = nanobpmn_engine_core::DEFAULT_TENANT;
        if body
            .filter
            .tenant_id
            .as_deref()
            .is_some_and(|t| t != tenant)
        {
            return Ok(
                Resp::Status200_TheProcessDefinitionInstanceVersionStatisticResult(
                    models::ProcessDefinitionInstanceVersionStatisticsQueryResult::new(
                        query::page_response::<u64>(0, None, None),
                        Vec::new(),
                    ),
                ),
            );
        }
        let id = &body.filter.process_definition_id;
        let mut groups: std::collections::BTreeMap<String, (i32, i64, i64)> =
            std::collections::BTreeMap::new();
        let instances = match self.active_instance_facts().await {
            Ok(facts) => facts,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        statistics_unavailable(detail),
                    ),
                );
            }
        };
        let catalogue = match self.definition_catalogue(std::slice::from_ref(id)).await {
            Ok(catalogue) => catalogue,
            Err(detail) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        statistics_unavailable(detail),
                    ),
                );
            }
        };
        for inst in instances {
            if &inst.process_definition_id != id {
                continue;
            }
            let counts = groups
                .entry(inst.process_definition_key.clone())
                .or_insert((inst.version, 0, 0));
            if inst.has_incident {
                counts.1 += 1;
            } else {
                counts.2 += 1;
            }
        }
        let mut items: Vec<models::ProcessDefinitionInstanceVersionStatisticsResult> = groups
            .into_iter()
            .map(|(key, (version, with, without))| {
                let name = key.parse::<u64>().ok().and_then(|k| catalogue.name_of(k));
                models::ProcessDefinitionInstanceVersionStatisticsResult {
                    process_definition_id: id.clone(),
                    process_definition_key: models::ProcessDefinitionKey(key),
                    process_definition_name: name
                        .map_or(types::Nullable::Null, types::Nullable::Present),
                    tenant_id: tenant.to_string(),
                    process_definition_version: version,
                    active_instances_with_incident_count: with,
                    active_instances_without_incident_count: without,
                }
            })
            .collect();
        let sort = query::sort_keys(
            body.sort.as_ref(),
            |r: &models::ProcessDefinitionInstanceVersionStatisticsQuerySortRequest| {
                (r.field.clone(), r.order)
            },
        );
        query::sort_items(
            &mut items,
            &sort,
            |r, field| match field {
                "processDefinitionKey" => query::key_sort_val(&r.process_definition_key.0),
                "processDefinitionName" => {
                    query::opt_str_sort_val(match &r.process_definition_name {
                        types::Nullable::Present(n) => Some(n.as_str()),
                        types::Nullable::Null => None,
                    })
                }
                "activeInstancesWithIncidentCount" => {
                    query::SortVal::Num(r.active_instances_with_incident_count.into())
                }
                "activeInstancesWithoutIncidentCount" => {
                    query::SortVal::Num(r.active_instances_without_incident_count.into())
                }
                // Every row shares the filtered definition id: compare equal so
                // the next sort field decides.
                "processDefinitionId" => query::SortVal::Num(0),
                "processDefinitionVersion" => {
                    query::SortVal::Num(r.process_definition_version.into())
                }
                _ => query::SortVal::Num(r.process_definition_version.into()),
            },
            |r| r.process_definition_version,
        );
        let (page, items) = offset_page(items, body.page.as_ref());
        Ok(
            Resp::Status200_TheProcessDefinitionInstanceVersionStatisticResult(
                models::ProcessDefinitionInstanceVersionStatisticsQueryResult::new(page, items),
            ),
        )
    }
}
