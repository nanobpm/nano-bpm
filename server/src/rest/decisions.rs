//! Decision REST handlers: decision definitions (including evaluation),
//! decision requirements and decision instances (including deletion, and the
//! peer side of a forwarded one), with their area-only helpers. Moved verbatim
//! out of `main.rs` (#4173, ADR 0064); the only change is `pub(crate)` on
//! methods that `main.rs`, the generated `stub_impls` or tests outside this
//! module call. The searches of these areas live in `search/decisions.rs`.

use crate::*;

/// Parses a stored `inputs_json` array into the generated input items.
fn decision_instance_inputs(inputs_json: &str) -> Vec<models::EvaluatedDecisionInputItem> {
    let parsed: Vec<serde_json::Value> = serde_json::from_str(inputs_json).unwrap_or_default();
    parsed
        .into_iter()
        .map(|v| {
            models::EvaluatedDecisionInputItem::new(
                v.get("inputId")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string(),
                v.get("inputName")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string(),
                v.get("inputValue")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string(),
            )
        })
        .collect()
}

/// Parses a stored `rules_json` array into the generated matched-rule items.
fn decision_instance_rules(rules_json: &str) -> Vec<models::MatchedDecisionRuleItem> {
    let parsed: Vec<serde_json::Value> = serde_json::from_str(rules_json).unwrap_or_default();
    parsed
        .into_iter()
        .map(|rule| {
            let rule_id = rule
                .get("ruleId")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let rule_index = rule.get("ruleIndex").and_then(|x| x.as_i64()).unwrap_or(0) as i32;
            let outputs = rule
                .get("evaluatedOutputs")
                .and_then(|x| x.as_array())
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(|out| {
                    models::EvaluatedDecisionOutputItem::new(
                        out.get("outputId")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        out.get("outputName")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        out.get("outputValue")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        types::Nullable::Present(rule_id.clone()),
                        types::Nullable::Present(rule_index),
                    )
                })
                .collect();
            models::MatchedDecisionRuleItem::new(rule_id, rule_index, outputs)
        })
        .collect()
}

/// Projects a [`DecisionInstanceRow`] into the generated
/// `DecisionInstanceGetQueryResult`: the search-result shape
/// ([`decision_instance_result`], the single projection of the shared fields)
/// plus the evaluated-input/matched-rule audit.
fn decision_instance_get_result(
    row: &readstore::DecisionInstanceRow,
) -> models::DecisionInstanceGetQueryResult {
    let models::DecisionInstanceResult {
        business_id,
        decision_definition_id,
        decision_definition_key,
        decision_definition_name,
        decision_definition_type,
        decision_definition_version,
        decision_evaluation_instance_key,
        decision_evaluation_key,
        element_instance_key,
        evaluation_date,
        evaluation_failure,
        process_definition_key,
        process_instance_key,
        result,
        root_decision_definition_key,
        root_process_instance_key,
        state,
        tenant_id,
        storage_ordinal,
    } = decision_instance_result(row);
    models::DecisionInstanceGetQueryResult {
        business_id,
        decision_definition_id,
        decision_definition_key,
        decision_definition_name,
        decision_definition_type,
        decision_definition_version,
        decision_evaluation_instance_key,
        decision_evaluation_key,
        element_instance_key,
        evaluation_date,
        evaluation_failure,
        process_definition_key,
        process_instance_key,
        result,
        root_decision_definition_key,
        root_process_instance_key,
        state,
        tenant_id,
        storage_ordinal,
        evaluated_inputs: decision_instance_inputs(&row.inputs_json),
        matched_rules: decision_instance_rules(&row.rules_json),
    }
}

/// #3140 review: during rowless by-key discovery, the routed node is skipped
/// only when ITS OWN routed probe deleted. A peer's success must never
/// suppress the routed node's retry: a row projected there after the first
/// probe would otherwise survive a 204.
fn skip_routed_retry(routed_probe_deleted: bool, is_routed_node: bool) -> bool {
    routed_probe_deleted && is_routed_node
}

/// The sorted, de-duplicated evaluation keys of `rows` with a decision
/// instance matching `filter` (#3206 review) — the single predicate both the
/// gateway's local listing and a peer's `ListDecisionEvaluations` answer use.
///
/// Deleting a key `K` removes, in every instance owning it, the evaluations
/// keyed `K` AND every evaluation whose root definition key is `K` (the
/// legacy alias in `read-model`'s `retract_decision_evaluation`). So a key is
/// selected only when EVERY evaluation (activation) in that expanded deletion
/// scope has a matching row: an ambiguous key — a legacy key shared by a
/// matched and an unmatched activation — is left alone (fail closed) rather
/// than deleting unmatched history. A key that is a root-definition alias is
/// never selected: its wildcard scope can grow before the batch executes.
#[cfg(test)]
fn matching_decision_evaluation_keys(
    filter: &models::DecisionInstanceFilter,
    rows: &[readstore::DecisionInstanceRow],
) -> Vec<u64> {
    let mut matcher = DecisionEvaluationMatcher::default();
    for row in rows {
        matcher.observe(filter, row);
    }
    matcher.keys()
}

/// The streaming form of [`matching_decision_evaluation_keys`] (#4310): it
/// observes the decision-instance rows one at a time, keeping only key
/// bookkeeping (never the rows), so the local listing reduces the decision
/// history as the read model visits it.
#[derive(Default)]
struct DecisionEvaluationMatcher {
    /// (instance, evaluation key) -> activation (element instance) -> does
    /// any of its rows match the filter. Legacy history can share one key
    /// across activations of one instance, told apart only by element instance.
    evaluations: std::collections::BTreeMap<(u64, u64), std::collections::BTreeMap<u64, bool>>,
    /// (instance, root definition key) -> evaluation keys in that instance
    by_root: std::collections::BTreeMap<(u64, u64), std::collections::BTreeSet<u64>>,
    /// evaluation key -> owning instances
    owners: std::collections::BTreeMap<u64, std::collections::BTreeSet<u64>>,
}

impl DecisionEvaluationMatcher {
    /// Records one decision-instance row.
    fn observe(
        &mut self,
        filter: &models::DecisionInstanceFilter,
        row: &readstore::DecisionInstanceRow,
    ) {
        let unit = (row.instance_key, row.decision_evaluation_key);
        let matched = self
            .evaluations
            .entry(unit)
            .or_default()
            .entry(row.element_instance_key)
            .or_insert(false);
        *matched |= decision_instance_matches(filter, row);
        self.by_root
            .entry((row.instance_key, row.root_decision_key))
            .or_default()
            .insert(row.decision_evaluation_key);
        self.owners
            .entry(row.decision_evaluation_key)
            .or_default()
            .insert(row.instance_key);
    }

    /// The sorted, de-duplicated evaluation keys selected by every row
    /// observed.
    fn keys(self) -> Vec<u64> {
        let Self {
            evaluations,
            by_root,
            owners,
        } = self;
        // Every activation sharing the key in that instance must match.
        let unit_matches = |unit: (u64, u64)| {
            evaluations
                .get(&unit)
                .is_some_and(|acts| acts.values().all(|&m| m))
        };
        owners
            .iter()
            .filter(|(key, instances)| {
                let mut any = false;
                for &instance in instances.iter() {
                    if !unit_matches((instance, **key)) {
                        return false;
                    }
                    any = true;
                    // A key that is a root-definition alias in this instance is
                    // deleted with `retract_decision_evaluation`'s root-key
                    // wildcard, whose scope can GROW between selection and the
                    // batch item's later (possibly suspended) execution: a new
                    // evaluation of that root would be deleted though it was
                    // never matched. Fail closed: never select an alias key.
                    if by_root.contains_key(&(instance, **key)) {
                        return false;
                    }
                }
                any
            })
            .map(|(key, _)| *key)
            .collect()
    }
}

impl ServerImpl {
    /// Returns a single decision instance by its `<decisionEvaluationKey>-<index>`
    /// id from the read model. A pure read; scans every owned shard because the
    /// composite id does not encode a partition.
    pub(crate) async fn get_decision_instance_impl(
        &self,
        path_params: &models::GetDecisionInstancePathParams,
    ) -> Result<apis::decision_instance::GetDecisionInstanceResponse, ()> {
        use apis::decision_instance::GetDecisionInstanceResponse as Resp;

        let key = &path_params.decision_evaluation_instance_key;
        // #2704: a resource the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::DecisionInstance).await;
        match self.store.decision_instance(key) {
            Some(row) if !visible.admits(&row.decision_id) => Ok(Resp::Status403_Forbidden(
                ReadFamily::DecisionInstance.forbidden(),
            )),
            Some(row) => Ok(Resp::Status200_TheDecisionInstanceIsSuccessfullyReturned(
                decision_instance_get_result(&row),
            )),
            None => Ok(
                Resp::Status404_TheDecisionInstanceWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No decision instance with key '{key}'."),
                )),
            ),
        }
    }

    /// Marks a decision instance for deletion: retracts every read-model row that
    /// shares the given `decisionEvaluationKey` (one per evaluated decision in that
    /// evaluation). Durable and replay-safe — it journals an
    /// [`Event::DecisionInstanceDeleted`] on the owning process instance's
    /// partition (resolved from the local read-model row), so the row is deleted in
    /// the same shard that projected it and the deletion survives replay/rebuild.
    ///
    /// An evaluation whose partition this node does not own is forwarded to
    /// that partition's owner, which resolves it from its read model (#2478).
    pub(crate) async fn delete_decision_instance_impl(
        &self,
        path_params: &models::DeleteDecisionInstancePathParams,
        body: &Option<models::DeleteDecisionInstanceRequest>,
    ) -> Result<apis::decision_instance::DeleteDecisionInstanceResponse, ()> {
        use apis::decision_instance::DeleteDecisionInstanceResponse as Resp;

        let raw = &path_params.decision_evaluation_key;
        let decision_evaluation_key: u64 = match raw.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheDecisionInstanceIsNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("Decision evaluation key '{raw}' is not a valid key."),
                )));
            }
        };

        // Camunda `DeleteDecisionInstanceRequest.operationReference` (#1606).
        let operation_reference = body.as_ref().and_then(|b| b.operation_reference);
        match self
            .delete_decision_instance_core(decision_evaluation_key, operation_reference)
            .await
        {
            Ok(()) => Ok(Resp::Status204_TheDecisionInstanceIsMarkedForDeletion),
            Err((404, detail)) => Ok(Resp::Status404_TheDecisionInstanceIsNotFound(rejection(
                ProblemKind::NotFound,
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

    /// Deletes one decision evaluation's history (every decision instance of
    /// `decision_evaluation_key`): the single canonical step behind
    /// `DELETE /v2/decision-instances/{key}` and every item of a
    /// `DELETE_DECISION_INSTANCE` batch (a `deleteHistory` deletion of a
    /// decision requirements definition, #2306). A 404 when this node's read
    /// model holds no row of the evaluation.
    pub(crate) async fn delete_decision_instance_core(
        &self,
        decision_evaluation_key: u64,
        operation_reference: Option<i64>,
    ) -> Result<(), (u16, String)> {
        self.delete_decision_instance_resolving(decision_evaluation_key, operation_reference, true)
            .await
    }

    /// [`Self::delete_decision_instance_core`] with explicit control of the
    /// by-key miss (#3140). With `fan_out`, a gateway holding no row of the
    /// evaluation first forwards to the key's partition owner and, when that
    /// owner answers 404, asks every peer to resolve the exact key from its
    /// own archive-aware read model — a legacy (pre-#1292)
    /// archived evaluation key is a root decision-definition key minted on the
    /// deployment partition, so `read_route` names the wrong node. Every
    /// forward it sends carries `no_fan_out`, and a receiver of such a frame
    /// (and every inbound by-key frame, marker or not, since an older peer
    /// ignores the marker) calls this with `fan_out = false`: it resolves from its own read model
    /// and answers 404 on a miss, so the fan-out is never recursive.
    pub(crate) async fn delete_decision_instance_resolving(
        &self,
        decision_evaluation_key: u64,
        operation_reference: Option<i64>,
        fan_out: bool,
    ) -> Result<(), (u16, String)> {
        // Resolve the owning process instance from the read model so the deletion
        // event is journaled on the shard that holds the rows. No rows => 404.
        // An indexed lookup (#2478), never a decision-table scan; archive-aware
        // (#2478 review) so an evaluation of a retention-pruned instance is
        // still deletable. An unreadable archive is a 503, never a 404.
        let read = || {
            self.store
                .try_decision_instances_by_evaluation_key(decision_evaluation_key)
                .map_err(|e| (503, format!("terminal archive unreadable: {e}")))
        };
        // #3140 review: a lookup is only complete once every owned partition
        // is applied through a leader-confirmed position and projected — else
        // committed but unprojected history reads as a 404 (a miss) or, for a
        // legacy key shared by several instances, as a partial owner set whose
        // deletion reports success while another instance's history survives.
        // So fence before EVERY read, hit or miss; a failed fence is a 503.
        self.raft_fenced_read_model_projection(
            self.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT),
        )
        .await?;
        let rows = read()?;
        // #2478 review: legacy (pre-#1292) archived rows of several process
        // instances can share one root-definition-keyed evaluation key, so
        // delete the evaluation under EVERY owning instance, never only the
        // first row's — else a DRD `deleteHistory` reports success while other
        // instances' archived history survives.
        let mut instance_keys: Vec<u64> = rows.iter().map(|r| r.instance_key).collect();
        instance_keys.sort_unstable();
        instance_keys.dedup();
        if instance_keys.is_empty() {
            let not_found = || {
                (
                    404,
                    format!("No decision instance for evaluation key '{decision_evaluation_key}'."),
                )
            };
            if !fan_out {
                return Err(not_found());
            }
            // #2478 review: only a partition's static owner projects its rows,
            // so a gateway that does not host the evaluation's partition (the
            // evaluation key is minted on it) has none. Forward the by-key
            // deletion there first — the common, modern-key case, one hop.
            let routed = self.read_route(decision_evaluation_key);
            let mut deleted = false;
            // The routed probe's own success, kept apart from `deleted` so a
            // peer's success never suppresses the routed node's retry.
            let mut routed_deleted = false;
            if let Some(node) = routed {
                match self
                    .forward_decision_instance_deletion(
                        node,
                        None,
                        decision_evaluation_key,
                        operation_reference,
                    )
                    .await
                {
                    Ok(()) => {
                        deleted = true;
                        routed_deleted = true;
                    }
                    Err((404, _)) => {}
                    Err(e) => return Err(e),
                }
            }
            if self.engine.peer_nodes().is_empty() {
                return if deleted { Ok(()) } else { Err(not_found()) };
            }
            // #3140: a legacy archived key routes to the deployment partition,
            // not the evaluation's owner. Ask EVERY peer (the routed one
            // included: its read model may have projected the row since the
            // probe) to resolve the exact key from its own archive-aware read
            // model. No listing is used: the filtered-batch listing never
            // selects a root-key alias, which is exactly a legacy key. Each
            // forward carries `no_fan_out`, so no receiver fans out again.
            // Discovery continues even after a routed success (#3140 review):
            // a legacy key can be held by SEVERAL nodes, and one holder's
            // deletion is scoped to its own owning instances. The routed
            // node is skipped only when ITS OWN probe deleted — never because
            // another peer did.
            for node in self.engine.peer_nodes() {
                if skip_routed_retry(routed_deleted, Some(node) == routed) {
                    continue;
                }
                match self
                    .forward_decision_instance_deletion(
                        node,
                        None,
                        decision_evaluation_key,
                        operation_reference,
                    )
                    .await
                {
                    Ok(()) => deleted = true,
                    Err((404, _)) => {}
                    Err(e) => return Err(e),
                }
            }
            // A local row may have been projected after the miss; legacy
            // keys can be held on several nodes, so delete it here too.
            match Box::pin(self.delete_decision_instance_resolving(
                decision_evaluation_key,
                operation_reference,
                false,
            ))
            .await
            {
                Ok(()) => deleted = true,
                Err((404, _)) => {}
                Err(e) => return Err(e),
            }
            return if deleted { Ok(()) } else { Err(not_found()) };
        }
        for instance_key in instance_keys {
            self.delete_decision_instance_of(
                instance_key,
                decision_evaluation_key,
                operation_reference,
            )
            .await?;
        }
        Ok(())
    }

    /// Deletes evaluation `decision_evaluation_key` of one owning
    /// `instance_key`: on its partition's leader (forwarding when that is
    /// another node), else locally (#2478).
    async fn delete_decision_instance_of(
        &self,
        instance_key: u64,
        decision_evaluation_key: u64,
        operation_reference: Option<i64>,
    ) -> Result<(), (u16, String)> {
        let owner = nanobpmn_engine_core::dmn::decision_instance_owner_key(
            instance_key,
            decision_evaluation_key,
        );
        // #2478: a locally hosted partition led by another Raft node (or a
        // partition this node does not host) is deleted on its leader, the
        // way `delete_process_instance_history_core` forwards — proposing
        // locally on a follower is rejected 503.
        if let Some(node) = self.route_by_leader(owner) {
            return self
                .forward_decision_instance_deletion(
                    node,
                    Some(instance_key),
                    decision_evaluation_key,
                    operation_reference,
                )
                .await;
        }
        self.delete_decision_instance_local(
            instance_key,
            decision_evaluation_key,
            operation_reference,
        )
        .await
    }

    /// Forwards a decision-instance deletion to `node` (#2478) over the
    /// `DeleteDecisionInstance` frame: to the owning partition's leader with
    /// the resolved `instance_key`, or — `None`, when this gateway holds no
    /// row of the evaluation — to the partition's static owner, which
    /// resolves the instance from its own read model.
    /// A leader that does not advertise
    /// `FEATURE_DECISION_INSTANCE_DELETION_FORWARD` (rolling upgrade) is a
    /// retryable 503, never a frame it cannot decode.
    pub(crate) async fn forward_decision_instance_deletion(
        &self,
        node: u32,
        instance_key: Option<u64>,
        decision_evaluation_key: u64,
        operation_reference: Option<i64>,
    ) -> Result<(), (u16, String)> {
        let link = self.peer_link(node).await.map_err(|(s, m)| match s {
            503 => (503, m),
            s => (500, format!("peer error ({s}): {m}")),
        })?;
        if !link.supports(
            nano_falcon_protocol::cluster_join::FEATURE_DECISION_INSTANCE_DELETION_FORWARD,
        ) {
            return Err((
                503,
                format!(
                    "decision-instance deletion unavailable: the owning partition's leader \
                     (node {node}) cannot accept a forwarded deletion yet (rolling upgrade \
                     in progress)"
                ),
            ));
        }
        // #3140 review: a by-key probe's 404 is trusted only from a peer that
        // fences its miss; an older peer's unfenced miss could hide history.
        if instance_key.is_none()
            && !link.supports(
                nano_falcon_protocol::cluster_join::FEATURE_FENCED_DECISION_KEY_RESOLUTION,
            )
        {
            return Err((
                503,
                format!(
                    "decision-instance deletion unavailable: node {node} cannot resolve an \
                     evaluation key behind a read fence yet (rolling upgrade in progress)"
                ),
            ));
        }
        match link
            .delete_decision_instance(
                decision_evaluation_key.to_string(),
                instance_key.map(|k| k.to_string()).unwrap_or_default(),
                operation_reference,
                // #3140: a forwarded deletion never fans out again on the
                // receiver; only the gateway that took the REST call does.
                true,
            )
            .await
        {
            Ok(r) if is_ok_status(r.status) => Ok(()),
            Ok(r) if matches!(r.status, 404 | 503) => Err((r.status, peer_detail(&r))),
            // Keep the owner's authorization denial (#3440).
            Ok(r) if engine_forbidden::is_forbidden_status(r.status) => {
                Err((r.status, peer_detail(&r)))
            }
            Ok(r) => Err((500, peer_detail(&r))),
            // Unknown outcome is safe to retry: re-deleting an evaluation is an
            // idempotent no-op.
            Err(e) if e.is_retryable() => Err((503, e.to_string())),
            Err(e) => Err((500, e.to_string())),
        }
    }

    /// Deletes one decision evaluation on this node, the owning partition's
    /// leader (#2478): proposes [`Command::DeleteDecisionInstance`] on the
    /// partition `decision_instance_owner_key` names. Shared by
    /// [`Self::delete_decision_instance_core`] and the intra-cluster
    /// `DeleteDecisionInstance` frame so the two cannot drift.
    pub(crate) async fn delete_decision_instance_local(
        &self,
        instance_key: u64,
        decision_evaluation_key: u64,
        operation_reference: Option<i64>,
    ) -> Result<(), (u16, String)> {
        // A standalone evaluation (no process instance) was journaled on the
        // partition its minted evaluation key encodes; an instance's evaluation
        // on the instance's partition.
        let owner = nanobpmn_engine_core::dmn::decision_instance_owner_key(
            instance_key,
            decision_evaluation_key,
        );
        // Raft-aware: replicated through the owning partition's leader before
        // the deletion is acknowledged, so a failover cannot resurrect the rows.
        let (_events, commit) = self
            .apply_partition_command_ref(
                owner,
                Command::DeleteDecisionInstance {
                    instance_key,
                    decision_evaluation_key,
                },
                operation_reference,
            )
            .await?;
        commit.wait().await;
        Ok(())
    }

    pub(crate) async fn get_decision_definition_impl(
        &self,
        path_params: &models::GetDecisionDefinitionPathParams,
    ) -> Result<apis::decision_definition::GetDecisionDefinitionResponse, ()> {
        use apis::decision_definition::GetDecisionDefinitionResponse as Resp;

        let raw = &path_params.decision_definition_key;
        let key: u64 = match raw.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheDecisionDefinitionWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!("Decision definition key '{raw}' is not a valid key."),
                    )),
                );
            }
        };

        // #2704: a resource the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::DecisionDefinition).await;
        match self.store.decision_definition_by_key(key) {
            Some(row) if !visible.admits(&row.decision_id) => Ok(Resp::Status403_Forbidden(
                ReadFamily::DecisionDefinition.forbidden(),
            )),
            Some(row) => Ok(Resp::Status200_TheDecisionDefinitionIsSuccessfullyReturned(
                decision_definition_result(&row),
            )),
            None => Ok(
                Resp::Status404_TheDecisionDefinitionWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No decision definition with key {key}."),
                )),
            ),
        }
    }

    pub(crate) async fn get_decision_definition_xml_impl(
        &self,
        path_params: &models::GetDecisionDefinitionXmlPathParams,
    ) -> Result<apis::decision_definition::GetDecisionDefinitionXmlResponse, ()> {
        use apis::decision_definition::GetDecisionDefinitionXmlResponse as Resp;

        let raw = &path_params.decision_definition_key;
        let key: u64 = match raw.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheDecisionDefinitionWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!("Decision definition key '{raw}' is not a valid key."),
                    )),
                );
            }
        };

        // #2704: a resource the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::DecisionDefinition).await;
        // A key with no metadata row is `404` here, before any XML read: the
        // XML is only ever returned for a row whose id was authorized.
        let Some(row) = self.store.decision_definition_by_key(key) else {
            return Ok(
                Resp::Status404_TheDecisionDefinitionWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No decision definition with key {key}."),
                )),
            );
        };
        if !visible.admits(&row.decision_id) {
            return Ok(Resp::Status403_Forbidden(
                ReadFamily::DecisionDefinition.forbidden(),
            ));
        }
        match self.store.decision_definition_xml(key) {
            Some(xml) => {
                Ok(Resp::Status200_TheXMLOfTheDecisionDefinitionIsSuccessfullyReturned(xml))
            }
            None => Ok(
                Resp::Status404_TheDecisionDefinitionWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No decision definition with key {key}."),
                )),
            ),
        }
    }

    pub(crate) async fn get_decision_requirements_impl(
        &self,
        path_params: &models::GetDecisionRequirementsPathParams,
    ) -> Result<apis::decision_requirements::GetDecisionRequirementsResponse, ()> {
        use apis::decision_requirements::GetDecisionRequirementsResponse as Resp;

        let raw = &path_params.decision_requirements_key;
        let key: u64 = match raw.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheDecisionRequirementsWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!("Decision requirements key '{raw}' is not a valid key."),
                    )),
                );
            }
        };

        match self.store.decision_requirements_by_key(key) {
            Some(row) => Ok(
                Resp::Status200_TheDecisionRequirementsIsSuccessfullyReturned(
                    decision_requirements_result(&row),
                ),
            ),
            None => Ok(
                Resp::Status404_TheDecisionRequirementsWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No decision requirements with key {key}."),
                )),
            ),
        }
    }

    pub(crate) async fn get_decision_requirements_xml_impl(
        &self,
        path_params: &models::GetDecisionRequirementsXmlPathParams,
    ) -> Result<apis::decision_requirements::GetDecisionRequirementsXmlResponse, ()> {
        use apis::decision_requirements::GetDecisionRequirementsXmlResponse as Resp;

        let raw = &path_params.decision_requirements_key;
        let key: u64 = match raw.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(
                    Resp::Status404_TheDecisionRequirementsWithTheGivenKeyWasNotFound(rejection(
                        ProblemKind::NotFound,
                        format!("Decision requirements key '{raw}' is not a valid key."),
                    )),
                );
            }
        };

        match self.store.decision_requirements_xml(key) {
            Some(xml) => {
                Ok(Resp::Status200_TheXMLOfTheDecisionRequirementsIsSuccessfullyReturned(xml))
            }
            None => Ok(
                Resp::Status404_TheDecisionRequirementsWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No decision requirements with key {key}."),
                )),
            ),
        }
    }

    /// The decision evaluations matching `filter` across EVERY node (#3206
    /// review) for a filtered `DELETE_DECISION_INSTANCE` batch: this node's
    /// [`Self::local_decision_evaluation_keys`] (live store AND terminal
    /// archive) unioned with every peer's `ListDecisionEvaluations` answer,
    /// failing closed exactly like the DRD collection.
    async fn cluster_decision_evaluation_holders(
        &self,
        filter: &models::DecisionInstanceFilter,
    ) -> Result<DecisionHistoryHolders, (u16, String)> {
        let local = self.local_decision_evaluation_keys(filter).await?;
        let wire = serde_json::to_value(filter)
            .map_err(|e| (500, format!("decision instance filter: {e}")))?;
        self.cluster_decision_history_holders(local, DecisionHistoryListing::Filter(wire))
            .await
    }

    /// The decision evaluation keys whose decision instances match `filter`
    /// in this node's read model, live store AND terminal archive (#3206
    /// review), sorted — after the owned-partition Raft fence and projection
    /// barrier, so a lagging owner answers 503 instead of a partial list. An
    /// unreadable archive fails closed (503).
    async fn local_decision_evaluation_keys(
        &self,
        filter: &models::DecisionInstanceFilter,
    ) -> Result<Vec<u64>, (u16, String)> {
        self.raft_fenced_read_model_projection(
            self.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT),
        )
        .await?;
        // Visited, never collected (#4310): only the key bookkeeping is kept.
        let mut matcher = DecisionEvaluationMatcher::default();
        self.store
            .try_visit_decision_instances_with_archive(&mut |row| matcher.observe(filter, &row))
            .map_err(|e| (503, format!("terminal archive unreadable: {e}")))?;
        Ok(matcher.keys())
    }

    /// Peer side of `ListDecisionEvaluations` (#3206 review): decodes the
    /// wire filter (400 when malformed) and answers
    /// [`Self::local_decision_evaluation_keys`].
    pub(crate) async fn local_decision_evaluation_keys_json(
        &self,
        filter: serde_json::Value,
    ) -> Result<Vec<u64>, (u16, String)> {
        let filter: models::DecisionInstanceFilter = serde_json::from_value(filter)
            .map_err(|e| (400, format!("malformed decision instance filter: {e}")))?;
        self.local_decision_evaluation_keys(&filter).await
    }

    /// Standalone decision evaluation: `POST /v2/decision-definitions/evaluation`
    /// (Zeebe `EvaluateDecision`). Resolves the deployed decision by id (latest
    /// version) or by key, evaluates it natively against the request variables,
    /// and maps the native DMN result onto the REST `EvaluateDecisionResult`
    /// (including the per-decision audit trail and any evaluation failure).
    ///
    /// Durable and mutating (Zeebe parity, #1292): the evaluation is journaled as
    /// a `DecisionEvaluated` event that mints a decision-evaluation key and
    /// projects decision-instance rows. It runs on a local partition chosen like
    /// a create (the decision registry is replicated onto every owned
    /// partition). A gateway that leads no partition (an observer, ADR 0072)
    /// forwards it to a partition leader (#3680).
    #[allow(
        clippy::expect_used,
        reason = "invariant by construction: a successful EvaluateDecision journals exactly one DecisionEvaluated that identifies its evaluation"
    )]
    pub(crate) async fn evaluate_decision_impl(
        &self,
        body: &models::DecisionEvaluationInstruction,
    ) -> Result<apis::decision_definition::EvaluateDecisionResponse, ()> {
        use apis::decision_definition::EvaluateDecisionResponse as Resp;

        // Unpack the request variant (by id, latest version, or by key).
        let (by_id, by_key_str, variables_map, tenant_id) = match body {
            models::DecisionEvaluationInstruction::DecisionEvaluationById(b) => (
                Some(b.decision_definition_id.clone()),
                None,
                b.variables.clone(),
                b.tenant_id.clone(),
            ),
            models::DecisionEvaluationInstruction::DecisionEvaluationByKey(b) => (
                None,
                Some(b.decision_definition_key.0.clone()),
                b.variables.clone(),
                b.tenant_id.clone(),
            ),
        };
        if let Some(detail) = self
            .reject_tenant_when_multi_tenancy_disabled(tenant_id.as_deref(), "Evaluate Decision")
            .await
        {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            )));
        }
        let tenant_id = tenant_id.unwrap_or_else(|| "<default>".to_string());
        let variables = variables_map
            .as_ref()
            .map(from_object_map)
            .unwrap_or_default();
        let by_key: Option<nanobpmn_engine_core::Key> = match &by_key_str {
            Some(s) => match s.parse() {
                Ok(k) => Some(k),
                Err(_) => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                        "Invalid decision key",
                        400,
                        format!("Decision definition key '{s}' is not a valid key."),
                    )));
                }
            },
            None => None,
        };

        // Journal the evaluation (Zeebe `DecisionEvaluation:EVALUATE`, #1292) on
        // a local partition, round-robin like a create: the decision registry is
        // replicated to every partition, and the evaluation key minted there
        // routes every later operation on this decision instance (get/delete)
        // back to it. The response is built from the journaled event, so it is
        // exactly what the decision-instance read model projects.
        let decision = match (by_id.clone(), by_key) {
            (Some(id), _) => nanobpmn_engine_core::DecisionReference::Id(id),
            (None, Some(key)) => nanobpmn_engine_core::DecisionReference::Key(key),
            (None, None) => unreachable!("the request names a decision by id or key"),
        };
        let command = Command::EvaluateDecision {
            decision,
            variables,
        };
        let failed = |status: u16, detail: String| match status {
            404 => Resp::Status404_TheDecisionIsNotFound(rejection(ProblemKind::NotFound, detail)),
            // No typed 403 variant: the FORBIDDEN problem in the 500 variant
            // is answered as 403 by the `engine_forbidden` layer (#2828).
            403 => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                ProblemKind::Forbidden,
                detail,
            )),
            503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                detail,
            )),
            other => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                engine_forbidden::internal_or_forbidden(other, detail),
            ),
        };
        let (event, forwarded_meta) = match self
            .apply_or_forward_instance_less_create(command, None)
            .await
        {
            Ok(outcome) => (
                outcome
                    .events
                    .iter()
                    .find(|e| is_standalone_decision_evaluation(e))
                    .cloned()
                    .expect("EvaluateDecision journals one DecisionEvaluated"),
                outcome.decision_meta,
            ),
            Err((status, detail)) => return Ok(failed(status, detail)),
        };
        let Event::DecisionEvaluated { decision_key, .. } = &event else {
            unreachable!()
        };
        let decision_key = *decision_key;
        let owner = partition_of(
            event
                .decision_evaluation_key()
                .expect("DecisionEvaluated identifies its evaluation"),
        );
        // A leader that applied a forwarded evaluation (#3680) answers with
        // the exact root decision it evaluated, which this gateway may not
        // have applied yet; otherwise resolve it from the local replica, then
        // from the projected definition.
        let local_meta = match forwarded_meta {
            Some(meta) => Some(meta),
            None => self.local_decision_meta(&event).await,
        };
        let meta = local_meta.or_else(|| {
            self.store
                .decision_definition_by_key(decision_key)
                .map(|d| (d.name, d.version))
        });
        let Some((decision_name, decision_version)) = meta else {
            return Ok(failed(
                500,
                format!("evaluated decision {decision_key} is not resolvable on partition {owner}"),
            ));
        };
        // The REST shape comes from the ONE mapping shared with engine-wasm's
        // `handle()` driver (#2163).
        let Some(result) = nanobpmn_search::decision::evaluate_decision_result(
            &event,
            decision_name,
            decision_version,
            tenant_id,
        ) else {
            return Ok(failed(
                500,
                "EvaluateDecision journaled no identifiable evaluation".to_string(),
            ));
        };
        Ok(Resp::Status200_TheDecisionWasEvaluated(result))
    }

    /// `POST /v2/decision-instances/deletion` (#3206) — mint a
    /// `DELETE_DECISION_INSTANCE` batch over every decision evaluation with a
    /// decision instance matching the filter (the `searchDecisionInstances`
    /// predicate, [`decision_instance_matches`]) on EVERY node, live store
    /// and terminal archive ([`Self::cluster_decision_evaluation_holders`]),
    /// and delete each evaluation on every holder through
    /// [`Self::delete_decision_history_item`], the DRD `deleteHistory` step.
    pub(crate) async fn delete_decision_instances_batch_operation_impl(
        &self,
        body: &models::DecisionInstanceDeletionBatchOperationRequest,
    ) -> Result<apis::decision_instance::DeleteDecisionInstancesBatchOperationResponse, ()> {
        use apis::decision_instance::DeleteDecisionInstancesBatchOperationResponse as Resp;
        let op_type = models::BatchOperationTypeEnum::DeleteDecisionInstance;
        // Every node's evaluations, live AND archived (#3206 review):
        // evaluations run on any node and retention prunes ended instances
        // into the archive, so a local live-store scan would silently miss
        // history the batch claims to delete.
        let holders = match self.cluster_decision_evaluation_holders(&body.filter).await {
            Ok(holders) => std::sync::Arc::new(holders),
            Err((status, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Decision history unavailable",
                        status,
                        detail,
                    )),
                );
            }
        };
        let items = decision_history_batch_items(&holders);
        let operation_reference = body.operation_reference;
        let key = self.drive_process_instance_batch(op_type, items, move |server, evaluation| {
            let owners = holders.get(&evaluation).cloned().unwrap_or_default();
            async move {
                server
                    .delete_decision_history_item(evaluation, &owners, operation_reference)
                    .await
                    .map_err(|(_, detail)| detail)
            }
        });
        Ok(Resp::Status200_TheBatchOperationRequestWasCreated(
            models::BatchOperationCreatedResult::new(key.to_string(), op_type),
        ))
    }
}

#[cfg(test)]
#[path = "decisions_tests.rs"]
mod tests;
