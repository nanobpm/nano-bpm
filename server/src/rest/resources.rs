//! Resource and form REST handlers: deployment (including the owner side of a
//! forwarded one), resource and form reads, and resource deletion (including
//! the owner and peer sides of a forwarded one), with their area-only helpers.
//! Moved verbatim out of `main.rs` (#4172, ADR 0064); the only change is
//! `pub(crate)` on items used outside this module. The background reconcilers
//! of deletions and of deployment logs stay in `main.rs`.

use crate::*;

/// The kind of `resource_key`'s deletion while it is unfinished anywhere in
/// the cluster, read from the deployment partition's state (#3209 review):
/// draining here, or tombstoned here as a process with a deletion copy still
/// owed to another partition (acked only once that partition finalizes).
fn draining_deletion_kind_in(
    state: &nanobpmn_engine_core::State,
    resource_key: Key,
) -> Option<nanobpmn_engine_core::DeletedResourceKind> {
    if let Some(d) = state.draining_resource_deletions.get(&resource_key) {
        return Some(d.kind);
    }
    let kind = *state.deleted_resources.get(&resource_key)?;
    let copy_owed = state
        .deletion_release_outbox
        .get(&resource_key)
        .is_some_and(|targets| targets.values().any(|e| e.tombstone));
    (kind == nanobpmn_engine_core::DeletedResourceKind::Process && copy_owed).then_some(kind)
}

/// The worst-case replicated event shapes (maximal keys/versions) for a
/// deployment, each tagged with the resource name it derives from (#1504).
/// The single derivation behind both the per-event and the aggregate
/// admission bound in [`check_replication_event_sizes`]; it mirrors what
/// `broadcast_deployment` ships, including one `DecisionDeployed` per decision
/// of each DRG.
fn worst_case_replication_events(
    processes: &[ProcessDefinition],
    decisions: &[nanobpmn_engine_core::dmn::DecisionRequirementsGraph],
    forms: &[nanobpmn_engine_core::FormResource],
    resources: &[nanobpmn_engine_core::GenericResource],
) -> Vec<(String, Event)> {
    let mut out: Vec<(String, Event)> = Vec::new();
    for p in processes {
        out.push((
            p.id.clone(),
            Event::ProcessDeployed {
                deployment_key: Key::MAX,
                process_definition_key: Key::MAX,
                version: i32::MIN,
                process: p.clone(),
            },
        ));
    }
    for d in decisions {
        out.push((
            d.id.clone(),
            Event::DecisionRequirementsDeployed {
                deployment_key: Key::MAX,
                decision_requirements_key: Key::MAX,
                version: i32::MIN,
                drg: d.clone(),
            },
        ));
        for decision in &d.decisions {
            out.push((
                d.id.clone(),
                Event::DecisionDeployed {
                    deployment_key: Key::MAX,
                    decision_requirements_key: Key::MAX,
                    decision_key: Key::MAX,
                    decision_id: decision.id.clone(),
                    decision_name: decision.name.clone(),
                    version: i32::MIN,
                },
            ));
        }
    }
    for f in forms {
        out.push((
            f.resource_name.clone(),
            Event::FormDeployed {
                deployment_key: Key::MAX,
                form_key: Key::MAX,
                version: i32::MIN,
                form_id: f.id.clone(),
                resource_name: f.resource_name.clone(),
                schema: f.schema.clone(),
                version_tag: f.version_tag.clone(),
            },
        ));
    }
    for r in resources {
        out.push((
            r.resource_name.clone(),
            Event::GenericResourceDeployed {
                deployment_key: Key::MAX,
                resource_key: Key::MAX,
                version: i32::MIN,
                resource_id: r.resource_id.clone(),
                resource_name: r.resource_name.clone(),
                content: r.content.clone(),
                version_tag: r.version_tag.clone(),
            },
        ));
    }
    out
}

/// Rejects a deployment whose replicated events would not fit replication
/// (#1504). Evaluated BEFORE the deploy commits, on the worst-case event shapes
/// from [`worst_case_replication_events`], so the measured sizes are upper
/// bounds of what live replication and the startup seed will send:
/// - each event must fit [`MAX_REPLICATED_EVENT_BYTES`] (one seed batch), and
/// - the whole deployment must fit [`SEED_BATCH_MAX_BYTES`] in aggregate,
///   because the live broadcast installs it atomically as ONE
///   `InstallDeployment` frame per peer (half the peer's 16 MiB frame limit,
///   leaving the other half as envelope headroom).
pub(crate) fn check_replication_event_sizes(
    processes: &[ProcessDefinition],
    decisions: &[nanobpmn_engine_core::dmn::DecisionRequirementsGraph],
    forms: &[nanobpmn_engine_core::FormResource],
    resources: &[nanobpmn_engine_core::GenericResource],
) -> Result<(), String> {
    let events = worst_case_replication_events(processes, decisions, forms, resources);
    for (name, event) in &events {
        let size = serde_json::to_vec(event).map_or(usize::MAX, |v| v.len());
        if size > MAX_REPLICATED_EVENT_BYTES {
            return Err(format!(
                "Deployment resource '{name}' is too large: its replicated form is {size} bytes, \
                 over the {MAX_REPLICATED_EVENT_BYTES}-byte limit."
            ));
        }
    }
    let frame: Vec<&Event> = events.iter().map(|(_, e)| e).collect();
    let total = serde_json::to_vec(&frame).map_or(usize::MAX, |v| v.len());
    if total > SEED_BATCH_MAX_BYTES {
        return Err(format!(
            "Deployment is too large: its replicated form is {total} bytes in aggregate, \
             over the {SEED_BATCH_MAX_BYTES}-byte limit for one atomic install frame. \
             Split it into smaller deployments."
        ));
    }
    Ok(())
}

/// Inline passes of the per-partition resource-deletion fan-out (#1954)
/// before the remaining partitions are handed to the detached retry loop.
const RESOURCE_DELETION_INLINE_ATTEMPTS: u32 = 5;

/// Pause between passes of the detached resource-deletion retry loop.
const RESOURCE_DELETION_BACKGROUND_RETRY: std::time::Duration = std::time::Duration::from_secs(2);

/// Builds the `ProblemDetail` for a **deployment** rejection with Zeebe/C8
/// parity (Magikcraft/nano-bpm#793).
///
/// Real Zeebe/Camunda 8 maps every client-side deploy rejection to the gRPC
/// `INVALID_ARGUMENT` status and, on the REST `/v2/deployments` endpoint,
/// surfaces that status **name** as the `ProblemDetail.title` (with the
/// actionable message in `detail`). Clients — notably `c8ctl watch` — key on the
/// `INVALID_ARGUMENT` title to recognise and render a deployment error; a
/// non-parity title (e.g. "Invalid BPMN") is unrecognised, so the rejection is
/// silently swallowed and the watch hangs to its timeout.
///
/// A 400 is a client-side rejection → `INVALID_ARGUMENT`. Any other status
/// (e.g. 502 owner-unreachable, 500) is an infrastructure failure, not a bad
/// argument, so it keeps a generic deploy title.
///
/// `instance` is set to the deployments endpoint path for full Zeebe/C8 REST
/// `ProblemDetail` wire-shape parity — the shape documented in #793 is
/// `{ …, "instance": "/v2/deployments" }`; the generic `problem(...)` helper
/// leaves `instance` empty.
pub(crate) fn deploy_problem(status: u16, detail: String) -> models::ProblemDetail {
    let title = if status == 400 {
        "INVALID_ARGUMENT"
    } else {
        "Deployment failed"
    };
    models::ProblemDetail::new(
        title.to_string(),
        status,
        detail,
        DEPLOYMENTS_ENDPOINT_PATH.to_string(),
    )
}

/// REST path of the deployments endpoint, used as the `ProblemDetail.instance`
/// for deploy rejections (Zeebe/C8 wire-shape parity, #793).
const DEPLOYMENTS_ENDPOINT_PATH: &str = "/v2/deployments";

/// Error title of a deploy shed because the owner queue is full (#1932).
pub(crate) const DEPLOY_OWNERS_SATURATED: &str = "Deployment owners saturated";

/// Title of a deployment the engine rejected (400).
const DEPLOY_INVALID: &str = "Invalid deployment";

/// Title of a deployment the engine refused as unauthorized (403, #3440):
/// the engine's own `FORBIDDEN` problem title, so the status is derived from
/// the shared problem kind rather than collapsed into [`DEPLOY_INVALID`].
const DEPLOY_FORBIDDEN: &str = "FORBIDDEN";

/// Title of a deployment the gateway refused as too large to replicate
/// (400): refused before any engine saw it, so it is audited by the gateway
/// (#2815).
const DEPLOY_TOO_LARGE: &str = "Deployment too large";

/// Title of a deployment partition 0's Raft leader could not take (503,
/// retryable — #2224).
const DEPLOY_PARTITION_UNAVAILABLE: &str = "Deployment partition unavailable";

/// Title of a receive-task deployment refused while a peer does not advertise
/// `receive-task-v1` (503, retryable — #2751).
pub(crate) const DEPLOY_RECEIVE_TASK_UNAVAILABLE: &str = "Receive task unavailable";

/// Title of a deployment carrying a model shape a peer does not support yet
/// (503, retryable once the rolling upgrade completes — #2750).
pub(crate) const DEPLOY_MODEL_CAPABILITY_UNAVAILABLE: &str =
    "Deployment model capability unavailable";

/// The detail of a [`DEPLOY_MODEL_CAPABILITY_UNAVAILABLE`] refusal.
fn model_capability_unavailable_detail(cap: &str) -> String {
    format!(
        "the deployment uses a model element that needs cluster capability `{cap}`, which a \
         peer does not support yet (rolling upgrade in progress) or is unreachable; retry once \
         every node is upgraded"
    )
}

/// Whether a gateway may forward `resources` to a deploy owner with the
/// capabilities `supports` names (#4850). An owner that has every model
/// capability runs the whole admission itself, so nothing is parsed for it.
/// An older one may deploy a shape it does not know as something else, also
/// where this release's parser rejects it, so what it is sent must parse here
/// and need no capability it lacks. `Err` is `(title, detail)`, see
/// [`deploy_error_status`].
fn admit_deploy_forward(
    resources: &[(String, String)],
    supports: impl Fn(&str) -> bool,
) -> Result<(), (&'static str, String)> {
    use nanobpmn_engine_core::model_capability::{
        MODEL_CAPABILITIES, definitions_capabilities, element_kind_capability,
    };
    if MODEL_CAPABILITIES.iter().all(|cap| supports(cap)) {
        return Ok(());
    }
    let parsed = deploy_resources::parse_deploy_resources(resources)?;
    if let Some(cap) = definitions_capabilities(&parsed.processes, element_kind_capability)
        .into_iter()
        .find(|cap| !supports(cap))
    {
        return Err((
            DEPLOY_MODEL_CAPABILITY_UNAVAILABLE,
            model_capability_unavailable_detail(cap),
        ));
    }
    // A generic resource here, but the older owner may deploy it as a process.
    if let Some(rejected) = parsed.rejected_xml_models.first() {
        return Err((
            DEPLOY_MODEL_CAPABILITY_UNAVAILABLE,
            format!(
                "this release does not accept a resource as a process model ({rejected}), but the \
                 deployment leader runs an older release that may (rolling upgrade in progress); \
                 retry once every node is upgraded"
            ),
        ));
    }
    Ok(())
}

/// HTTP status for a local deploy error title: owner saturation is a
/// retryable 503, every other local deploy failure is a client 400.
pub(crate) fn deploy_error_status(title: &str) -> u16 {
    if title == DEPLOY_FORBIDDEN {
        ProblemKind::Forbidden.status()
    } else if title == DEPLOY_OWNERS_SATURATED
        || title == DEPLOY_PARTITION_UNAVAILABLE
        || title == DEPLOY_RECEIVE_TASK_UNAVAILABLE
        || title == DEPLOY_MODEL_CAPABILITY_UNAVAILABLE
    {
        503
    } else {
        400
    }
}

/// A deploy rejected by the engine is invalid (400); a deploy that could not
/// reach partition 0's Raft leader (or failed to replicate) is retryable (503,
/// #2224).
pub(crate) fn deploy_error_title(status: u16) -> &'static str {
    if engine_forbidden::is_forbidden_status(status) {
        DEPLOY_FORBIDDEN
    } else if status >= 500 {
        DEPLOY_PARTITION_UNAVAILABLE
    } else {
        DEPLOY_INVALID
    }
}

/// Maps the `(status, detail)` outcome of a forwarded deploy (`forward_deploy`)
/// onto the generated `/v2/deployments` response. The endpoint models only a
/// client-side `400` (invalid BPMN → `INVALID_ARGUMENT`) and an infrastructure
/// `503`, so a genuine client rejection surfaces as `400` while any other
/// failure (e.g. `502` partition-0 owner unreachable, a malformed forwarded
/// body) surfaces as `503`. This keeps the HTTP status and `ProblemDetail.status`
/// consistent — the old code always wrapped the error in the `400` variant, so a
/// `502` produced HTTP 400 with a `502` body, breaking clients that key off the
/// HTTP status.
pub(crate) fn forward_deploy_response(
    result: Result<models::DeploymentResult, (u16, String)>,
) -> apis::resource::CreateDeploymentResponse {
    use apis::resource::CreateDeploymentResponse as Resp;
    match result {
        Ok(result) => Resp::Status200_TheResourcesAreDeployed(result),
        Err((400, detail)) => {
            Resp::Status400_TheProvidedDataIsNotValid(deploy_problem(400, detail))
        }
        // An authorization denial keeps the engine's `FORBIDDEN` problem; the
        // endpoint declares no 403, so `engine_forbidden::layer` answers it
        // with 403 (#3440).
        Err((status, detail)) if engine_forbidden::is_forbidden_status(status) => {
            Resp::Status400_TheProvidedDataIsNotValid(rejection(ProblemKind::Forbidden, detail))
        }
        Err((_, detail)) => {
            Resp::Status503_TheServiceIsCurrentlyUnavailable(deploy_problem(503, detail))
        }
    }
}

/// Maps the deletion authorization preflight's verdict (`None`: the
/// partition was unreadable or the read timed out) to the owner's answer.
/// Fails closed: only a definite allow lets the attempt and its fences be
/// committed, so a stalled preflight holds nothing shared (#2828 review).
fn deletion_preflight_outcome(
    verdict: Option<Result<(), nanobpmn_engine_core::EngineError>>,
) -> Result<(), (u16, String)> {
    match verdict {
        Some(Ok(())) => Ok(()),
        Some(Err(e)) => Err((e.problem_kind().status(), e.to_string())),
        None => Err((
            503,
            "the deletion authorization check could not be completed; retry".to_string(),
        )),
    }
}

/// The pure decision of a retried `deleteHistory` deletion (#2280): with a
/// recorded cleanup intent the retry is a successful deletion of the
/// tombstone's recorded kind (its caller re-drives that kind's cleanup batch,
/// #2306); otherwise the deciding command's rejection stands.
fn history_cleanup_retry_outcome(
    intent: Option<nanobpmn_engine_core::DeletedResourceKind>,
    rejection: (u16, String),
) -> Result<nanobpmn_engine_core::DeletedResourceKind, (u16, String)> {
    intent.ok_or(rejection)
}

impl ServerImpl {
    pub(crate) async fn get_form_by_key_impl(
        &self,
        path_params: &models::GetFormByKeyPathParams,
    ) -> Result<apis::form::GetFormByKeyResponse, ()> {
        use apis::form::GetFormByKeyResponse as Resp;
        use nanobpmn_search::get::Lookup;

        // #4136: a form the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::Form).await;
        Ok(
            match nanobpmn_search::get::get_form_by_key(&self.read_source(), &path_params.form_key)
            {
                Lookup::Found(r) if !visible.admits(&r.form_id) => {
                    Resp::Status403_Forbidden(ReadFamily::Form.forbidden())
                }
                Lookup::Found(r) => Resp::Status200_TheFormIsSuccessfullyReturned(r),
                Lookup::NotFound { title, detail } | Lookup::Invalid { title, detail } => {
                    Resp::Status404_TheFormWithTheGivenKeyWasNotFound(problem(title, 404, detail))
                }
            },
        )
    }

    pub(crate) async fn get_resource_impl(
        &self,
        path_params: &models::GetResourcePathParams,
    ) -> Result<apis::resource::GetResourceResponse, ()> {
        use apis::resource::GetResourceResponse as Resp;
        use nanobpmn_search::get::Lookup;

        Ok(
            match nanobpmn_search::get::get_resource(&self.read_source(), &path_params.resource_key)
            {
                Lookup::Found(r) => Resp::Status200_TheResourceIsSuccessfullyReturned(r),
                Lookup::NotFound { title, detail } | Lookup::Invalid { title, detail } => {
                    Resp::Status404_AResourceWithTheGivenKeyWasNotFound(problem(title, 404, detail))
                }
            },
        )
    }

    pub(crate) async fn get_resource_content_binary_impl(
        &self,
        path_params: &models::GetResourceContentBinaryPathParams,
    ) -> Result<apis::resource::GetResourceContentBinaryResponse, ()> {
        use apis::resource::GetResourceContentBinaryResponse as Resp;

        let raw = &path_params.resource_key;
        let key: u64 = match raw.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_AResourceWithTheGivenKeyWasNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!("Resource key '{raw}' is not a valid key."),
                    ),
                ));
            }
        };

        match self.store.resource_by_key(key) {
            Some(row) => Ok(Resp::Status200_TheResourceContentIsSuccessfullyReturned(
                types::ByteArray(row.content.into_bytes()),
            )),
            None => Ok(Resp::Status404_AResourceWithTheGivenKeyWasNotFound(
                rejection(
                    ProblemKind::NotFound,
                    format!("No resource with key {key}."),
                ),
            )),
        }
    }

    pub(crate) async fn get_resource_content_impl(
        &self,
        path_params: &models::GetResourceContentPathParams,
    ) -> Result<apis::resource::GetResourceContentResponse, ()> {
        use apis::resource::GetResourceContentResponse as Resp;

        let raw = &path_params.resource_key;
        let key: u64 = match raw.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_AResourceWithTheGivenKeyWasNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!("Resource key '{raw}' is not a valid key."),
                    ),
                ));
            }
        };

        // This endpoint deserialises RPA (JSON) resource content into a map.
        // Generic resources (e.g. Markdown) are not RPA, so — matching Camunda —
        // clients must use the binary content endpoint instead. Only existence
        // matters here (the response is always 406/404), so use the metadata-only
        // lookup and avoid loading the `content` blob.
        match self.store.resource_by_key_meta(key) {
            Some(_) => Ok(Resp::Status406_TheResourceExistsButIsNotAnRPAResource(
                problem(
                    "Resource is not an RPA resource",
                    406,
                    format!(
                        "Resource {key} is a generic resource; use the binary content endpoint."
                    ),
                ),
            )),
            None => Ok(Resp::Status404_AResourceWithTheGivenKeyWasNotFound(
                rejection(
                    ProblemKind::NotFound,
                    format!("No resource with key {key}."),
                ),
            )),
        }
    }

    /// `POST /v2/resources/{resourceKey}/deletion` (`deleteResource`, #1954):
    /// deletes a deployed process definition, decision requirements
    /// definition, form or generic resource with Camunda 8.10 semantics — a
    /// process definition with live (`ACTIVE` or `SUSPENDED`) instances is
    /// accepted (200) and drained (#3209): each partition refuses new
    /// instances at once and removes the definition when its last instance
    /// ends. With
    /// `deleteHistory: true` on a process definition, a
    /// `DELETE_PROCESS_INSTANCE` batch deletes the history of its ENDED
    /// instances through the shared batch seam and
    /// [`Self::delete_process_instance_history_core`]: deferred (#3407, no
    /// `batchOperation`) until the drain finished on every partition when
    /// the deletion is drain-stamped, else minted at once and returned in
    /// `batchOperation`. On a decision requirements definition a
    /// `DELETE_DECISION_INSTANCE` batch likewise deletes every decision
    /// instance evaluated from it (#2306), through the same
    /// [`Self::delete_decision_instance_core`] as
    /// `DELETE /v2/decision-instances/{key}`; on forms and generic resources
    /// the flag is ignored.
    pub(crate) async fn delete_resource_impl(
        &self,
        path_params: &models::DeleteResourcePathParams,
        body: &Option<models::DeleteResourceRequest>,
    ) -> Result<apis::resource::DeleteResourceResponse, ()> {
        use apis::resource::DeleteResourceResponse as Resp;
        let delete_history = body
            .as_ref()
            .and_then(|b| b.delete_history)
            .unwrap_or(false);
        let fail = |(status, detail): (u16, String)| match status {
            // #3209: an unstamped `deleteHistory` deletion (a peer cannot
            // defer its history cleanup yet, #3407) never drains (its history
            // batch covers only ended instances), so say how to proceed.
            409 if delete_history => {
                Resp::Status409_TheProcessDefinitionStillHasRunningInstances(rejection(
                    ProblemKind::InvalidState,
                    format!(
                        "{detail}; deleteHistory cannot wait for running instances to end: \
                         end them first, or delete without deleteHistory to drain them"
                    ),
                ))
            }
            400 => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            )),
            404 => Resp::Status404_TheResourceIsNotFound(rejection(ProblemKind::NotFound, detail)),
            409 => Resp::Status409_TheProcessDefinitionStillHasRunningInstances(rejection(
                ProblemKind::InvalidState,
                detail,
            )),
            503 => Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                ProblemKind::Unavailable,
                detail,
            )),
            _ => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                "Internal error",
                500,
                detail,
            )),
        };
        let raw = &path_params.resource_key;
        let Ok(resource_key) = raw.parse::<u64>() else {
            return Ok(fail((
                400,
                format!("Expected a numeric resourceKey, but got '{raw}'"),
            )));
        };
        let operation_reference = body.as_ref().and_then(|b| b.operation_reference);
        // Rolling-upgrade gate (ADR 0066): the `ResourceDeleted` event fans out
        // to every node, so every peer must decode it (and the forward frame),
        // and the cross-partition start fence (#2279) is proposed on every
        // partition, so every peer must decode that too.
        let drain = match self.resource_deletion_cluster_ready(delete_history).await {
            Ok(drain) => drain,
            Err(e) => return Ok(fail(e)),
        };
        // #3209 (Camunda 8.10): live instances no longer reject (no 409
        // preflight) once the deletion is drain-stamped. The owner fences
        // every partition and the deciding command drains each partition
        // that still runs instances: it refuses new ones and finalizes once
        // its last one ends. An unstamped deletion (a peer cannot drain, or
        // `deleteHistory`) keeps the legacy 409 for live instances.
        // Read-model barrier (#2395): the history batch below enumerates the
        // ended instances from the read model, so an instance whose end is
        // committed but not yet projected (a paused or lagging exporter) would
        // be silently left out — and a retry of the deletion is then 404, so
        // it could never be recovered. Wait, bounded, until every local
        // partition has projected everything it committed so far (every
        // instance end the live check above relied on), BEFORE anything is
        // deleted: a timeout is a 503 the client can simply retry.
        //
        // Cluster-wide preflight (#2281): every node — this one included —
        // must enumerate its ended instances (live and archived) completely
        // BEFORE anything is deleted, so an unreachable or older peer, or an
        // unreadable archive, is a retryable 503 rather than a batch that
        // reports completed while history remains. Each node runs its own
        // projection barrier first.
        // Only a process definition has history to delete: `deleteHistory`
        // is ignored for forms and generic resources (spec/deployments.yaml),
        // so their deletion must not depend on history listing at all. The
        // owner re-classifies authoritatively and re-runs this preflight
        // (`delete_resource_local`), so a lagging gateway that does not know
        // the definition yet cannot skip it.
        if delete_history
            && self.is_process_definition_key(resource_key).await
            && let Err(e) = self.cluster_definition_history_keys(resource_key).await
        {
            return Ok(fail(e));
        }
        let (kind, owner_deferred) = match self
            .apply_resource_deletion(resource_key, operation_reference, delete_history)
            .await
        {
            Ok(r) => r,
            Err(e) => return Ok(fail(e)),
        };
        // #2306 review: `EvaluateDecision` is not fenced by the resource
        // deletion, so an evaluation can commit between the barrier above and
        // the deletion. Once the deletion has committed no further evaluation
        // of the DRD resolves, so a second barrier here is the exact cutoff.
        // A timeout is retry-safe: the durable cleanup intent makes a retried
        // `DELETE` re-drive the batch (`recover_history_cleanup_retry`).
        // #2478: `projection_fence` only drains locally journaled events, so
        // on a follower it could pass before the replicated evaluations (and
        // the deletion) are applied here; the owned-partition Raft fence runs
        // first, so the enumeration below sees every committed evaluation.
        if delete_history
            && matches!(
                kind,
                nanobpmn_engine_core::DeletedResourceKind::DecisionRequirements
            )
            && self
                .raft_fenced_read_model_projection(
                    self.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT),
                )
                .await
                .is_err()
        {
            return Ok(fail((
                503,
                "the resource is deleted and its history cleanup intent recorded, but the \
                 read model has not projected every decision evaluation yet; retry the \
                 deletion to schedule the history batch"
                    .to_string(),
            )));
        }
        // The kind comes from the deciding command on partition 0, so the
        // history batch is chosen by the authoritative classification, never
        // by a (possibly lagging) gateway view. Likewise the cleanup
        // disposition (#3476): the owner reports whether partition 0 holds a
        // deferred cleanup, never a lagging replica's or a capability guess.
        // #3407 (Camunda 8.10): a drain-stamped `deleteHistory` deletion of a
        // process definition deferred its history cleanup on the deployment
        // partition; the deployment-partition leader schedules the batch once
        // every partition finalized the drain
        // ([`Self::complete_deferred_history_cleanups`]), so no batch is
        // returned here (spec/deployments.yaml). Re-checked after the
        // deletion: should a peer that cannot defer have appeared meanwhile,
        // the owner may have decided unstamped, so the batch is minted here
        // (a duplicate of a deferred batch is harmless: deletion is
        // idempotent).
        let deferred = delete_history
            && matches!(kind, nanobpmn_engine_core::DeletedResourceKind::Process)
            && match owner_deferred {
                // #3476: the owner's authoritative disposition.
                Some(_) => crate::resource_deletion_disposition::history_cleanup_deferred(
                    owner_deferred,
                    None,
                    false,
                ),
                // An older owner answered the bare kind (rolling upgrade):
                // fall back to this node's view — its partition-0 replica's
                // state (a re-trigger after the deferral completed gets a
                // batch), else, without partition 0, the stamp it predicted.
                None => {
                    let replica = self.deferred_history_cleanup_pending(resource_key).await;
                    let predicted = replica.is_none()
                        && drain
                        && matches!(
                            self.resource_deletion_cluster_ready(delete_history).await,
                            Ok(true)
                        );
                    crate::resource_deletion_disposition::history_cleanup_deferred(
                        None, replica, predicted,
                    )
                }
            };
        let batch_operation = match (delete_history, kind) {
            (true, nanobpmn_engine_core::DeletedResourceKind::Process) if deferred => {
                types::Nullable::Null
            }
            (true, nanobpmn_engine_core::DeletedResourceKind::Process) => {
                // Re-enumerated after the deletion's cross-partition start
                // fence, so an instance that ended between the preflight and
                // the fence is still covered. A failure here is reported, never
                // degraded into a partial batch.
                let items = match self.definition_history_batch_items(resource_key).await {
                    Ok(items) => items,
                    Err((status, detail)) => {
                        return Ok(fail((
                            status,
                            format!(
                                "resource '{resource_key}' was deleted, but its history could \
                                 not be enumerated cluster-wide: {detail}"
                            ),
                        )));
                    }
                };
                let key = self.drive_process_instance_batch(
                    models::BatchOperationTypeEnum::DeleteProcessInstance,
                    items,
                    // #3518: the cleanup is authorized by the deletion's
                    // own resource grant (checked above), so its items run
                    // as internal work, never re-checked against the
                    // caller's `DELETE_PROCESS_INSTANCE` grants.
                    move |server, instance| async move {
                        server
                            .resource_history_cleanup_item(instance, operation_reference)
                            .await
                    },
                );
                types::Nullable::Present(models::BatchOperationCreatedResult::new(
                    key.to_string(),
                    models::BatchOperationTypeEnum::DeleteProcessInstance,
                ))
            }
            (true, nanobpmn_engine_core::DeletedResourceKind::DecisionRequirements) => {
                let holders = match self
                    .cluster_decision_requirements_history_holders(resource_key)
                    .await
                {
                    Ok(holders) => std::sync::Arc::new(holders),
                    Err((status, detail)) => {
                        return Ok(fail((
                            status,
                            format!(
                                "resource '{resource_key}' was deleted, but its decision history \
                                 could not be enumerated: {detail}"
                            ),
                        )));
                    }
                };
                let items = decision_history_batch_items(&holders);
                let key = self.drive_process_instance_batch(
                    models::BatchOperationTypeEnum::DeleteDecisionInstance,
                    items,
                    // #3518: authorized by the deletion's resource grant,
                    // like the process-history batch above.
                    move |server, evaluation| {
                        let owners = holders.get(&evaluation).cloned().unwrap_or_default();
                        nano_server_storage::caller_scope::internal(async move {
                            server
                                .delete_decision_history_item(
                                    evaluation,
                                    &owners,
                                    operation_reference,
                                )
                                .await
                                .map_err(|(_, detail)| detail)
                        })
                    },
                );
                types::Nullable::Present(models::BatchOperationCreatedResult::new(
                    key.to_string(),
                    models::BatchOperationTypeEnum::DeleteDecisionInstance,
                ))
            }
            _ => types::Nullable::Null,
        };
        Ok(Resp::Status200_TheResourceIsDeleted(
            models::DeleteResourceResponse::new(
                models::ResourceKey(resource_key.to_string()),
                batch_operation,
            ),
        ))
    }

    /// Whether partition 0's replica on this node holds a pending deferred
    /// `deleteHistory` cleanup of `resource_key` (#3407). `None` when this
    /// node does not replicate partition 0 (or its engine is unreachable).
    pub(crate) async fn deferred_history_cleanup_pending(&self, resource_key: Key) -> Option<bool> {
        let handle = self.engine_handle_for(0)?;
        crate::store_read::within(
            ENGINE_HEALTH_PROBE_BOUND,
            handle.try_with(move |journal| {
                journal
                    .engine()
                    .state()
                    .has_deferred_history_cleanup(resource_key)
            }),
        )
        .await
        .ok()
        .flatten()
    }

    /// Whether `resource_key` names a deployed process definition, from
    /// partition 0's deployed definitions or the read model (#2281). Only a
    /// process definition has history for `deleteHistory` to enumerate.
    pub(crate) async fn is_process_definition_key(&self, resource_key: u64) -> bool {
        let handle = self.state_read_handle().await;
        Self::deployed_kind_is(
            &handle,
            resource_key,
            nanobpmn_engine_core::DeletedResourceKind::Process,
        )
        .await
            || self.store.process_definition_by_key(resource_key).is_some()
    }

    /// The deploy-partition owner's authoritative process-definition
    /// classification for the `deleteHistory` preflight. Reads partition 0
    /// only after its bounded read barrier proves this leader has applied
    /// every entry committed before its term: a newly elected leader may not
    /// yet have applied its predecessor's committed deployment, and a read then
    /// would skip the history preflight. Fails closed with a 503.
    pub(crate) async fn is_process_definition_key_authoritative(
        &self,
        resource_key: u64,
    ) -> Result<bool, (u16, String)> {
        let barrier = async {
            let Some(part) = self.raft.get(0) else {
                // Only a genuinely non-Raft deployment (whose local actor
                // applies synchronously) may skip the barrier; in the Raft
                // boot window fail closed.
                return !self.deploys_through_raft();
            };
            matches!(
                crate::store_read::within(
                    DEPLOYMENT_LOG_BARRIER_TIMEOUT,
                    part.ensure_linearizable()
                )
                .await,
                Ok(Ok(_))
            )
        };
        self.is_process_definition_key_authoritative_with(resource_key, barrier)
            .await
    }

    /// [`Self::is_process_definition_key_authoritative`] with partition 0's
    /// read barrier injected. A failed or timed-out barrier fails closed.
    pub(crate) async fn is_process_definition_key_authoritative_with(
        &self,
        resource_key: u64,
        barrier: impl std::future::Future<Output = bool>,
    ) -> Result<bool, (u16, String)> {
        if !barrier.await {
            return Err((
                503,
                "resource deletion unavailable: partition 0 could not confirm it has applied \
                 every committed deployment, so it cannot classify the resource authoritatively"
                    .to_string(),
            ));
        }
        let Some(handle) = self.engine_handle_for(0) else {
            return Err((
                503,
                "resource deletion unavailable: this node does not serve partition 0, \
                 so it cannot classify the resource authoritatively"
                    .to_string(),
            ));
        };
        Ok(Self::deployed_kind_is(
            &handle,
            resource_key,
            nanobpmn_engine_core::DeletedResourceKind::Process,
        )
        .await
            || self.store.process_definition_by_key(resource_key).is_some())
    }

    async fn deployed_kind_is(
        handle: &DeepthiHandle,
        resource_key: u64,
        want: nanobpmn_engine_core::DeletedResourceKind,
    ) -> bool {
        let kind = handle
            .with(move |journal: &mut Journal| {
                journal
                    .engine()
                    .state()
                    .deployed_resource_kind(resource_key)
            })
            .await;
        kind == Some(want)
    }

    /// The decision evaluation keys of `decision_requirements_key` this node's
    /// read model holds, live store AND terminal archive (#2478), sorted —
    /// after the owned-partition Raft fence and the projection barrier, so a
    /// lagging owner answers 503 instead of a partial list. An unreadable
    /// archive fails closed (503).
    pub(crate) async fn local_decision_requirements_history_keys(
        &self,
        decision_requirements_key: u64,
    ) -> Result<Vec<u64>, (u16, String)> {
        self.local_decision_requirements_history_keys_with(
            decision_requirements_key,
            self.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT),
        )
        .await
    }

    /// [`Self::local_decision_requirements_history_keys`] with the Raft fence
    /// injected (#2478). A failed fence fails the listing without reading.
    pub(crate) async fn local_decision_requirements_history_keys_with(
        &self,
        decision_requirements_key: u64,
        raft_fence: impl std::future::Future<Output = Result<(), (u16, String)>>,
    ) -> Result<Vec<u64>, (u16, String)> {
        self.raft_fenced_read_model_projection(raft_fence).await?;
        // An indexed lookup (#2478), never a decision-table scan. Live store
        // AND terminal archive (#2478 review): an evaluation whose owning
        // instance retention pruned is still history archive replay would
        // restore.
        self.store
            .try_decision_evaluation_keys_by_requirements(decision_requirements_key)
            .map_err(|e| (503, format!("terminal archive unreadable: {e}")))
    }

    /// The decision evaluations of `decision_requirements_key` across EVERY
    /// node (#2478 review): evaluations run on any node
    /// (`evaluate_decision_impl` applies on the evaluating node's partition),
    /// so this node's [`Self::local_decision_requirements_history_keys`] is
    /// unioned with every peer's `ListDecisionRequirementsEvaluations` answer.
    /// Any peer that is unreachable, does not advertise
    /// `FEATURE_DECISION_REQUIREMENTS_HISTORY_LISTING`, or cannot enumerate
    /// completely fails the whole collection (503) — never a partial batch.
    ///
    /// Node ownership is kept (#2478 review): each evaluation key maps to every node that
    /// listed it (`None` = this node). Legacy (pre-#1292) archived evaluations
    /// on different nodes can share one definition-keyed evaluation key, so
    /// the batch step must delete the key on EVERY holder, never only where
    /// it first finds a row.
    pub(crate) async fn cluster_decision_requirements_history_holders(
        &self,
        decision_requirements_key: u64,
    ) -> Result<DecisionHistoryHolders, (u16, String)> {
        let local = self
            .local_decision_requirements_history_keys(decision_requirements_key)
            .await?;
        self.cluster_decision_history_holders(
            local,
            DecisionHistoryListing::Requirements(decision_requirements_key),
        )
        .await
    }

    /// The per-item step of a resource deletion's `deleteHistory` process
    /// cleanup (#3518): [`Self::delete_history_batch_item`] run as internal
    /// work. The deletion's own resource grant authorizes the cleanup, so the
    /// item is never re-checked against the caller's
    /// `DELETE_PROCESS_INSTANCE` grants.
    async fn resource_history_cleanup_item(
        &self,
        instance: u64,
        operation_reference: Option<i64>,
    ) -> Result<(), String> {
        nano_server_storage::caller_scope::internal(
            self.delete_history_batch_item(instance, operation_reference),
        )
        .await
    }

    /// Deletes `resource_key` on the deploy-partition owner (#1954),
    /// forwarding over the peer link when this node is not the owner.
    /// Returns the deleted kind and the owner's `deleteHistory` cleanup
    /// disposition (#3476): `Some(deferred)` from this node as the owner or
    /// an upgraded owner, `None` from an older owner (bare-kind reply).
    pub(crate) async fn apply_resource_deletion(
        &self,
        resource_key: u64,
        operation_reference: Option<i64>,
        delete_history: bool,
    ) -> Result<(nanobpmn_engine_core::DeletedResourceKind, Option<bool>), (u16, String)> {
        let owner = self.deploy_target_node();
        if owner == self.engine.topology().node_id {
            return self
                .delete_resource_owned(resource_key, operation_reference, delete_history)
                .await
                .map(|o| (o.kind, Some(o.history_cleanup_deferred)));
        }
        let order = self.deploy_forward_order();
        deploy_leader_probe::probe_forward(&order, |owner| {
            self.forward_resource_deletion_to(
                owner,
                resource_key,
                operation_reference,
                delete_history,
            )
        })
        .await
    }

    /// One resource-deletion forward attempt to `owner` (#1954, #2245).
    async fn forward_resource_deletion_to(
        &self,
        owner: u32,
        resource_key: u64,
        operation_reference: Option<i64>,
        delete_history: bool,
    ) -> Result<(nanobpmn_engine_core::DeletedResourceKind, Option<bool>), (u16, String)> {
        let link = self.peers.link(owner).await.map_err(|e| {
            (
                503,
                format!("deploy-partition owner (node {owner}) unreachable: {e}"),
            )
        })?;
        let res = link
            .delete_resource(resource_key, operation_reference, delete_history)
            .await
            .map_err(|e| {
                // An unknown outcome is safe to retry: a repeated deletion is a
                // deterministic 404.
                (503, format!("resource deletion forward failed: {e}"))
            })?;
        if res.status != 200 {
            let detail = res
                .body
                .as_ref()
                .and_then(|b| b.as_str().map(str::to_string))
                .unwrap_or_else(|| "resource deletion rejected by owner".to_string());
            return Err((res.status, detail));
        }
        let body = res.body.ok_or((
            502u16,
            "owner returned no resource deletion body".to_string(),
        ))?;
        crate::resource_deletion_disposition::decode_forwarded_deletion(body)
            .map_err(|e| (502u16, format!("malformed resource deletion response: {e}")))
    }

    /// [`Self::delete_resource_local`] plus the owner's `deleteHistory`
    /// cleanup disposition (#3476), read from this owner's partition 0 after
    /// the deletion: whether it holds a pending deferred cleanup of
    /// `resource_key`. Only a `deleteHistory` deletion of a process
    /// definition can defer. Fails closed (503) when partition 0 cannot be
    /// read: the deletion is done and its cleanup intent durable, so a retry
    /// re-drives it (`recover_history_cleanup_retry`) rather than guessing.
    pub(crate) async fn delete_resource_owned(
        &self,
        resource_key: u64,
        operation_reference: Option<i64>,
        delete_history: bool,
    ) -> Result<crate::resource_deletion_disposition::ResourceDeletionOutcome, (u16, String)> {
        let kind = self
            .delete_resource_local(resource_key, operation_reference, delete_history)
            .await?;
        let history_cleanup_deferred = if delete_history
            && matches!(kind, nanobpmn_engine_core::DeletedResourceKind::Process)
        {
            self.deferred_history_cleanup_pending(resource_key)
                .await
                .ok_or((
                    503,
                    format!(
                        "resource '{resource_key}' was deleted, but the deployment partition \
                         could not report its history cleanup disposition; retry the deletion"
                    ),
                ))?
        } else {
            false
        };
        Ok(
            crate::resource_deletion_disposition::ResourceDeletionOutcome {
                kind,
                history_cleanup_deferred,
            },
        )
    }

    /// Rolling-upgrade gate for resource deletion (ADR 0066, #2279): every
    /// peer must decode `ResourceDeleted`, the forward frame and the
    /// cross-partition start fence. The single source of truth for both the
    /// gateway preflight and the owner (which an older gateway may reach
    /// directly, bypassing the preflight), so the owner never latches the
    /// sticky requirements — dropping links to older peers — for a deletion
    /// the cluster cannot carry.
    /// With `delete_history`, every peer must also record the cleanup intent
    /// (#2280), or a legacy replica's `ResourceDeleted` diverges the digest.
    ///
    /// Returns the deletion's drain stamp (#3209): `true` (live instances
    /// drain) only while every peer advertises
    /// `FEATURE_RESOURCE_DELETION_DRAIN`, so a replica that cannot apply the
    /// drain never sees a stamped entry, and every replica (and a replay of
    /// the log) decides each entry as the version that wrote it did. An
    /// unstamped deletion keeps the legacy semantics: live instances reject
    /// it (409). A `deleteHistory` deletion is stamped only while every peer
    /// also advertises `FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY` (#3407):
    /// the deployment partition then defers its history cleanup until every
    /// partition finalized the drain
    /// ([`Self::complete_deferred_history_cleanups`]); otherwise it is
    /// refused while instances are live rather than draining and leaving the
    /// history of later-ended instances behind.
    pub(crate) async fn resource_deletion_cluster_ready(
        &self,
        delete_history: bool,
    ) -> Result<bool, (u16, String)> {
        use nano_falcon_protocol::cluster_join::{
            FEATURE_RESOURCE_DELETION, FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY,
            FEATURE_RESOURCE_DELETION_DRAIN, FEATURE_RESOURCE_DELETION_FENCE,
            FEATURE_RESOURCE_DELETION_HISTORY_INTENT,
        };
        if self
            .peers
            .all_peers_support(FEATURE_RESOURCE_DELETION)
            .await
            && self
                .peers
                .all_peers_support(FEATURE_RESOURCE_DELETION_FENCE)
                .await
            && (!delete_history
                || self
                    .peers
                    .all_peers_support(FEATURE_RESOURCE_DELETION_HISTORY_INTENT)
                    .await)
        {
            return Ok(self
                .peers
                .all_peers_support(FEATURE_RESOURCE_DELETION_DRAIN)
                .await
                && (!delete_history
                    || self
                        .peers
                        .all_peers_support(FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY)
                        .await));
        }
        Err((
            503,
            "resource deletion unavailable: a peer does not support it yet \
             (rolling upgrade in progress) or is unreachable"
                .to_string(),
        ))
    }

    /// Rolling-upgrade gate of receive tasks (#2751): a deployment holding a
    /// process definition with an `ElementKind::ReceiveTask` is refused 503
    /// (retryable, before any proposal) while a peer does not advertise
    /// [`FEATURE_RECEIVE_TASK`](nano_falcon_protocol::cluster_join::FEATURE_RECEIVE_TASK),
    /// because a previous release cannot deserialize the variant in the
    /// deploy entry, the install records or a snapshot. Enforced on the
    /// deploy owner, so an older gateway forwarding to it is covered too; a
    /// gateway forwarding to an older owner refuses it itself
    /// ([`admit_deploy_forward`]). A deployment without one needs
    /// nothing; trivially ready on a single node.
    pub(crate) async fn receive_task_cluster_ready(
        &self,
        processes: &[ProcessDefinition],
    ) -> Result<(), (&'static str, String)> {
        if !processes
            .iter()
            .any(ProcessDefinition::carries_receive_task)
            || cluster_feature_gate(
                self.engine.topology(),
                &self.peers,
                nano_falcon_protocol::cluster_join::FEATURE_RECEIVE_TASK,
            )
            .await
        {
            return Ok(());
        }
        Err((
            DEPLOY_RECEIVE_TASK_UNAVAILABLE,
            "receive tasks unavailable: a peer does not support them yet (rolling upgrade in \
             progress) or is unreachable"
                .to_string(),
        ))
    }

    /// Applies `Command::DeleteResource` on this node only, as the
    /// deploy-partition owner, and fans the `ResourceDeleted` event out like a
    /// deployment; never forwards (the peer-frame handler calls this, so two
    /// nodes that disagree on the owner cannot loop the frame). Serialized
    /// with deployments through `deploy_pipeline`.
    pub(crate) async fn delete_resource_local(
        &self,
        resource_key: u64,
        operation_reference: Option<i64>,
        delete_history: bool,
    ) -> Result<nanobpmn_engine_core::DeletedResourceKind, (u16, String)> {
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
        let Ok(owner_permit) = self.deploy_owners.clone().try_acquire_owned() else {
            return Err((
                503,
                "Too many deployments are in flight; retry later".to_string(),
            ));
        };
        let owner = self.clone();
        // #2705: the detached task does not inherit the request's caller
        // scope, so capture it here. Only the authoritative deciding
        // `DeleteResource` runs as the caller (its SUCCESS or FAIL audit
        // entry); the attempt, fences and partition copies stay unattributed.
        let request = nano_server_storage::caller_scope::capture();
        let task = tokio::spawn(async move {
            let _owner_permit = owner_permit;
            // Detached like the deploy owner (#1855): a cancelled caller must not
            // leave partition 0 changed but the other partitions unreplicated.
            let _serial = owner.deploy_pipeline.clone().lock_owned().await;
            // Re-checked on the owner BEFORE latching (#2279 review): an older
            // gateway forwards straight here, skipping the gateway preflight.
            let drain = owner
                .resource_deletion_cluster_ready(delete_history)
                .await?;
            // Re-run on the owner (#2281 review): an older gateway forwards
            // `DeleteResource` straight here, skipping the gateway's
            // cluster-wide history preflight and its listing-capability check,
            // so the owner must not delete a process definition whose history
            // it cannot then enumerate on every node. Classified only after
            // partition 0's bounded read barrier (fails closed with a 503).
            if delete_history
                && owner
                    .is_process_definition_key_authoritative(resource_key)
                    .await?
            {
                owner.cluster_definition_history_keys(resource_key).await?;
            }
            // Sticky (#1954), latched BEFORE the command is proposed or
            // applied: once committed, `ResourceDeleted` replicates through
            // Raft and the tombstone rides every deployment seed, so no peer
            // that cannot decode it may be admitted from the first moment it
            // can exist (the periodic sync re-derives it from the persisted
            // tombstones after a restart). A deletion that then fails leaves
            // the requirement set, which is only conservative.
            owner
                .peers
                .require_feature(nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION)
                .await;
            owner
                .peers
                .require_feature(
                    nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_FENCE,
                )
                .await;
            // #3209: only a drain-stamped deletion depends on the drain.
            if drain {
                owner
                    .peers
                    .require_feature(
                        nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DRAIN,
                    )
                    .await;
            }
            if delete_history {
                owner
                    .peers
                    .require_feature(
                        nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_HISTORY_INTENT,
                    )
                    .await;
            }
            // #3407: a drain-stamped `deleteHistory` deletion records a
            // deferred history cleanup an older peer cannot decode.
            if drain && delete_history {
                owner
                    .peers
                    .require_feature(
                        nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY,
                    )
                    .await;
            }
            // #3209 / spec/deployments.yaml: a public repeat of a deletion
            // still draining anywhere in the cluster succeeds without effect
            // (no history batch); a repeat asking for history deletion
            // conflicts (409, as Zeebe). #3284: decided here for every drain,
            // including one only another partition still holds (partition 0
            // already tombstoned), where the begin below would instead open
            // no attempt and the deciding command 404. Internal copies never
            // take this path.
            if let Some(kind) = owner
                .draining_deletion_kind_on_deploy_partition(resource_key)
                .await?
            {
                if !delete_history {
                    return Ok(kind);
                }
                let error =
                    nanobpmn_engine_core::EngineError::ResourceDeletionDraining { resource_key };
                return Err((error.problem_kind().status(), error.to_string()));
            }
            // #2828 review: authorize the caller BEFORE opening the attempt,
            // so a caller lacking `DELETE_PROCESS`/`DELETE_RESOURCE` cannot
            // fence a process (blocking new instances) by a deletion it is
            // then refused. The deciding `DeleteResource` is re-checked below.
            owner
                .preflight_deletion_authorization(
                    resource_key,
                    drain,
                    delete_history,
                    request.caller(),
                )
                .await?;
            // Open the attempt on the deployment partition first (#2447): it
            // mints the attempt number every fence carries and fences
            // partition 0 itself. Every way out of the attempt from here on is
            // logged on partition 0 (the deciding `DeleteResource` or the
            // attempt's abort) before any other partition's fence is lifted,
            // so no fence ever lapses on a local timer.
            let begun = owner
                .apply_on_deploy_partition(
                    Command::BeginResourceDeletion {
                        resource_key,
                        drain,
                    },
                    operation_reference,
                )
                .await?;
            let attempt = begun.iter().find_map(|e| match e {
                Event::ResourceDeletionFenceChanged {
                    fenced: true,
                    attempt,
                    ..
                } => Some(*attempt),
                _ => None,
            });
            // Tombstone-first (#2279): fence every other partition before the
            // deciding command. Each fence counts that partition's live
            // instances at its own log position and then refuses new ones, so
            // no instance can be created between the check and the deletion.
            // Unstamped (legacy, #3209), a live instance anywhere rejects
            // (409) with the attempt aborted and every fence lifted; stamped,
            // live instances drain instead. No attempt opened means partition 0
            // already holds the tombstone: the deciding command then 404s and
            // re-drives the copies.
            if let Some(attempt) = attempt {
                owner
                    .fence_resource_deletion(resource_key, attempt, drain, operation_reference)
                    .await?;
            }
            // The `deleteHistory` cleanup intent rides the deciding command
            // into the `ResourceDeleted` record (#2280), so it is durable from
            // the moment the deletion is. Bound to its attempt (#2447): admitted only while this
            // attempt's own fence is held on partition 0, so a delayed
            // deciding entry of an aborted attempt never deletes under a
            // newer attempt that has not yet fenced the other partitions.
            let command = Command::DeleteResource {
                resource_key,
                distributed: None,
                attempt: attempt.unwrap_or(0),
                delete_history,
                drain,
            };
            let events = match request
                .run(owner.apply_on_deploy_partition(command, operation_reference))
                .await
            {
                Ok(events) => events,
                Err(e) => {
                    owner
                        .settle_rejected_resource_deletion(
                            resource_key,
                            attempt.unwrap_or(0),
                            operation_reference,
                        )
                        .await;
                    return owner
                        .recover_history_cleanup_retry(resource_key, delete_history, e)
                        .await;
                }
            };
            // #3209: a deletion accepted while instances run drains; its
            // copies drain every other partition the same way.
            let kind = events.iter().find_map(|e| match e {
                Event::ResourceDeleted { kind, .. }
                | Event::ResourceDeletionDraining { kind, .. } => Some(*kind),
                _ => None,
            });
            // Never installed outside a log (#1954 review): every other
            // partition applies its own copy at its own log position.
            if let Some(kind) = kind {
                owner
                    .distribute_resource_deletion(resource_key, kind, drain, operation_reference)
                    .await;
            }
            kind.ok_or((
                500,
                format!("deleting resource '{resource_key}' emitted no ResourceDeleted event"),
            ))
        });
        match task.await {
            Ok(r) => r,
            Err(e) => Err((500, format!("resource deletion task failed: {e}"))),
        }
    }

    /// Deployment admission of model shapes (#2750): `Err` names the first
    /// capability (per `capability_of`) that `processes` need and a peer
    /// does not advertise. Trivially ready on a single node.
    pub(crate) async fn model_capabilities_ready(
        &self,
        processes: &[ProcessDefinition],
        capability_of: nanobpmn_engine_core::model_capability::CapabilityOf,
    ) -> Result<(), String> {
        for cap in nanobpmn_engine_core::model_capability::definitions_capabilities(
            processes,
            capability_of,
        ) {
            if !self.peers.all_peers_support(cap).await {
                return Err(model_capability_unavailable_detail(cap));
            }
        }
        Ok(())
    }

    /// (#2279, #2447) on every partition other than the deployment
    /// partition, through each partition's own replicated funnel.
    /// Fail-fast: the first partition that rejects (409 while instances of
    /// the definition are live there) or cannot be reached aborts the
    /// attempt; the abort queues the release of every other partition (the
    /// failing one included, since a timeout may have fenced it) in the
    /// durable release outbox. Fences are idempotent
    /// per attempt, so a retried deletion simply re-fences under a new one.
    async fn fence_resource_deletion(
        &self,
        resource_key: Key,
        attempt: u64,
        drain: bool,
        operation_reference: Option<i64>,
    ) -> Result<(), (u16, String)> {
        for p in 1..self.engine.partition_count() as u64 {
            if let Err(e) = self
                .apply_resource_deletion_copy_on(
                    p,
                    resource_key,
                    ResourceDeletionCopy::Fence(attempt, drain),
                    operation_reference,
                )
                .await
            {
                self.abort_resource_deletion(resource_key, attempt, operation_reference)
                    .await;
                return Err(e);
            }
        }
        Ok(())
    }

    /// Settles the fences of a deletion whose deciding command failed
    /// (#2279): when partition 0 already holds the tombstone (a retried
    /// deletion, or a decide whose outcome was lost), its re-driven copies
    /// complete the fences; otherwise the attempt is aborted.
    async fn settle_rejected_resource_deletion(
        &self,
        resource_key: Key,
        attempt: u64,
        operation_reference: Option<i64>,
    ) {
        if attempt == 0 {
            // No attempt was opened (partition 0 was already tombstoned):
            // nothing was fenced, only re-drive the copies.
            self.redrive_resource_deletion(resource_key, operation_reference)
                .await;
            return;
        }
        self.abort_resource_deletion(resource_key, attempt, operation_reference)
            .await;
    }

    /// Ends deletion `attempt` without deleting (#2447). The abort is logged
    /// on the deployment partition FIRST: after it commits, partition 0
    /// refuses the attempt's deciding entry, so lifting the other partitions'
    /// fences can never race a deletion. The same entry queues, in partition
    /// 0's durable release outbox, the monotone release every other partition
    /// is owed, which [`Self::drain_resource_deletion_release_outbox`]
    /// delivers until each is acknowledged (it never lifts a later attempt's
    /// fence). If partition 0 already holds the tombstone the deletion won
    /// the race, and its copies are re-driven instead.
    ///
    /// Safety over liveness: while partition 0 cannot commit the abort (it
    /// lost quorum), every fence stays held, so creations of the definition
    /// wait instead of a partition diverging. The abort is retried inline,
    /// then by a detached loop until it commits, and the periodic
    /// [`Self::reconcile_resource_deletion_attempts`] pass re-drives it after
    /// a leader change.
    async fn abort_resource_deletion(
        &self,
        resource_key: Key,
        attempt: u64,
        operation_reference: Option<i64>,
    ) {
        let mut delay = std::time::Duration::from_millis(50);
        for round in 0..RESOURCE_DELETION_INLINE_ATTEMPTS {
            if round > 0 {
                tokio::time::sleep(delay).await;
                delay = delay.saturating_mul(2);
            }
            if self
                .try_abort_resource_deletion(resource_key, attempt, operation_reference)
                .await
            {
                return;
            }
        }
        let server = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(RESOURCE_DELETION_BACKGROUND_RETRY).await;
                // A node that no longer owns partition 0 cannot log the abort
                // (#2447 review): stop, and leave the open attempt to the new
                // leader's recovery pass, which sees it in partition 0's state.
                if !server.leads_deployment_partition() {
                    tracing::info!(
                        resource_key,
                        attempt,
                        "deployment partition leadership moved; its recovery settles the attempt"
                    );
                    return;
                }
                if server
                    .try_abort_resource_deletion(resource_key, attempt, operation_reference)
                    .await
                {
                    return;
                }
            }
        });
    }

    /// One pass of [`Self::abort_resource_deletion`]: logs the abort on
    /// partition 0 and, once it is committed, settles the other partitions.
    /// Returns `false` while partition 0 cannot commit it (retry later).
    pub(crate) async fn try_abort_resource_deletion(
        &self,
        resource_key: Key,
        attempt: u64,
        operation_reference: Option<i64>,
    ) -> bool {
        if !self
            .commit_resource_deletion_abort(resource_key, attempt, operation_reference)
            .await
        {
            return false;
        }
        // The abort is committed on partition 0, so no deciding entry of this
        // attempt can follow. It queued, in the same entry, the release every
        // other partition is owed; when the deletion won instead, its decision
        // queued the copies. Deliver ONLY through the durability-gated outbox
        // drain (#2447 review): a direct re-drive here does not hold
        // `deploy_pipeline`, so it could read a newer deletion's tombstone
        // from partition 0's state before that decision is durable and
        // persist remote copies partition 0 then loses on restart. Whatever is
        // not acknowledged stays queued and the recovery tick keeps draining it.
        self.drain_resource_deletion_release_outbox().await;
        true
    }

    /// A retried `deleteHistory` deletion (#2280): the deciding command
    /// rejected `rejection` — a 404 when partition 0 already holds the
    /// tombstone. When that earlier deletion recorded the durable
    /// `deleteHistory` cleanup intent, the retry succeeds as a deletion of the
    /// tombstone's recorded kind (a process definition or a DRD, #2306), so
    /// the caller re-drives the cleanup batch that a cancelled handler or a
    /// lost forwarded reply never scheduled (the batch is idempotent: it
    /// re-selects the history still present). Otherwise the rejection stands.
    async fn recover_history_cleanup_retry(
        &self,
        resource_key: Key,
        delete_history: bool,
        rejection: (u16, String),
    ) -> Result<nanobpmn_engine_core::DeletedResourceKind, (u16, String)> {
        let intent = if delete_history && rejection.0 == 404 {
            self.history_cleanup_intent_kind(resource_key).await
        } else {
            None
        };
        history_cleanup_retry_outcome(intent, rejection)
    }

    /// The tombstoned kind of `resource_key` when partition 0 recorded the
    /// durable `deleteHistory` cleanup intent for it (#2280). `None` without
    /// a partition-0 handle (the owner always has one).
    async fn history_cleanup_intent_kind(
        &self,
        resource_key: Key,
    ) -> Option<nanobpmn_engine_core::DeletedResourceKind> {
        let handle = self.engine_handle_for(0)?;
        handle
            .try_with(move |journal| {
                journal
                    .engine()
                    .state()
                    .history_cleanup_intent_kind(resource_key)
            })
            .await
            .flatten()
    }

    async fn redrive_resource_deletion(
        &self,
        resource_key: Key,
        operation_reference: Option<i64>,
    ) -> bool {
        let Some(handle) = self.engine_handle_for(0) else {
            return false;
        };
        let kind = handle
            .try_with(move |journal| {
                journal
                    .engine()
                    .state()
                    .decided_deletion_kind(&resource_key)
            })
            .await
            .flatten();
        if let Some(kind) = kind {
            let drain = self.resource_deletion_copy_drain().await;
            self.distribute_resource_deletion(resource_key, kind, drain, operation_reference)
                .await;
            return true;
        }
        false
    }

    /// Orders a committed deletion into every other partition (#1954 review):
    /// proposes `DeleteResource { distributed: Some(kind) }` through each
    /// partition's own Raft log (via its leader, locally or over the
    /// `ApplyResourceDeletion` frame) — or, without Raft, through the owning
    /// partition's journal — so every replica removes the resource at the same
    /// log position and a lagging follower replays a `CreateInstance` committed
    /// before the deletion exactly as its leader did. The copy is idempotent,
    /// so failures are retried with backoff; partitions still unreached after
    /// the inline attempts are handed to a detached retry loop, and a retried
    /// `DELETE` re-drives them too ([`Self::redrive_resource_deletion`]).
    pub(crate) async fn distribute_resource_deletion(
        &self,
        resource_key: Key,
        kind: nanobpmn_engine_core::DeletedResourceKind,
        drain: bool,
        operation_reference: Option<i64>,
    ) {
        let pending: Vec<u64> = (1..self.engine.partition_count() as u64).collect();
        self.distribute_resource_deletion_copy(
            pending,
            resource_key,
            ResourceDeletionCopy::Delete(kind, drain),
            operation_reference,
        )
        .await;
    }

    /// Applies one idempotent per-partition copy (#1954, #2279) on every
    /// partition in `pending`: inline attempts with backoff, then a detached
    /// retry loop for the partitions still unreached.
    async fn distribute_resource_deletion_copy(
        &self,
        pending: Vec<u64>,
        resource_key: Key,
        copy: ResourceDeletionCopy,
        operation_reference: Option<i64>,
    ) {
        let pending = self
            .distribute_resource_deletion_round(
                pending,
                resource_key,
                copy,
                operation_reference,
                RESOURCE_DELETION_INLINE_ATTEMPTS,
            )
            .await;
        if pending.is_empty() {
            return;
        }
        let server = self.clone();
        tokio::spawn(async move {
            let mut pending = pending;
            while !pending.is_empty() {
                tokio::time::sleep(RESOURCE_DELETION_BACKGROUND_RETRY).await;
                pending = server
                    .distribute_resource_deletion_round(
                        pending,
                        resource_key,
                        copy,
                        operation_reference,
                        1,
                    )
                    .await;
            }
        });
    }

    /// Up to `attempts` passes over `pending`, with exponential backoff
    /// between passes; returns the partitions still unreached.
    async fn distribute_resource_deletion_round(
        &self,
        mut pending: Vec<u64>,
        resource_key: Key,
        copy: ResourceDeletionCopy,
        operation_reference: Option<i64>,
        attempts: u32,
    ) -> Vec<u64> {
        let mut delay = std::time::Duration::from_millis(50);
        for attempt in 0..attempts {
            if attempt > 0 {
                tokio::time::sleep(delay).await;
                delay = delay.saturating_mul(2);
            }
            let mut unreached = Vec::new();
            for p in pending {
                if let Err((status, detail)) = self
                    .apply_resource_deletion_copy_on(p, resource_key, copy, operation_reference)
                    .await
                    // #3209: a re-delivered deletion copy still draining on
                    // `p` is refused (409): it is applied there, and the
                    // release outbox confirms its finalize.
                    .or_else(|(status, detail)| match copy {
                        ResourceDeletionCopy::Delete(..) if status == 409 => Ok(()),
                        _ => Err((status, detail)),
                    })
                {
                    tracing::warn!(
                        partition = p,
                        resource_key,
                        status,
                        "resource deletion copy not yet applied on partition {p}; retrying: \
                         {detail}"
                    );
                    unreached.push(p);
                }
            }
            pending = unreached;
            if pending.is_empty() {
                break;
            }
        }
        pending
    }

    pub(crate) async fn create_deployment_impl(
        &self,
        mut body: Multipart,
    ) -> Result<apis::resource::CreateDeploymentResponse, ()> {
        use apis::resource::CreateDeploymentResponse as Resp;

        // Drain the multipart body first: reading fields is async and we must not
        // hold the engine lock across an `.await`.
        let mut resources: Vec<(String, String)> = Vec::new();
        let mut tenant_id = "<default>".to_string();
        loop {
            match body.next_field().await {
                Ok(Some(field)) => {
                    let name = field.name().unwrap_or_default().to_string();
                    let file_name = field.file_name().map(str::to_string);
                    match field.bytes().await {
                        Ok(bytes) => {
                            if name == "tenantId" {
                                if let Ok(text) = std::str::from_utf8(&bytes) {
                                    let text = text.trim();
                                    if !text.is_empty() {
                                        tenant_id = text.to_string();
                                    }
                                }
                            } else {
                                match String::from_utf8(bytes.to_vec()) {
                                    Ok(xml) => {
                                        let resource_name = file_name.unwrap_or_else(|| {
                                            format!("resource-{}.bpmn", resources.len())
                                        });
                                        resources.push((resource_name, xml));
                                    }
                                    Err(_) => {
                                        self.audit_gateway_deploy_rejection();
                                        return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                                            deploy_problem(
                                                400,
                                                "A deployment resource was not valid UTF-8 BPMN XML.".to_string(),
                                            ),
                                        ));
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            self.audit_gateway_deploy_rejection();
                            return Ok(Resp::Status400_TheProvidedDataIsNotValid(deploy_problem(
                                400,
                                format!("Could not read a deployment resource: {e}."),
                            )));
                        }
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    self.audit_gateway_deploy_rejection();
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(deploy_problem(
                        400,
                        format!("Malformed multipart request: {e}."),
                    )));
                }
            }
        }

        if let Some(detail) = self
            .reject_tenant_when_multi_tenancy_disabled(Some(&tenant_id), "Deploy Resources")
            .await
        {
            self.audit_gateway_deploy_rejection();
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(deploy_problem(
                400, detail,
            )));
        }

        if resources.is_empty() {
            self.audit_gateway_deploy_rejection();
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(deploy_problem(
                400,
                "At least one deployment resource is required.".to_string(),
            )));
        }

        // Centralized cluster deployment: the partition-0 owner is the deploy
        // authority. If this gateway owns partition 0, deploy locally (durable)
        // and broadcast the result to every peer so all nodes can instantiate the
        // process. Otherwise forward the whole deploy to the owner over the
        // Falcon protocol and return its answer. Single-node always owns
        // partition 0, so this is the unchanged local path.
        let target = self.deploy_target_node();
        if target == self.engine.topology().node_id {
            // Peer broadcast runs inside the detached deploy owner.
            Ok(forward_deploy_response(
                self.deploy_on_owner(&resources, &tenant_id).await,
            ))
        } else {
            let order = self.deploy_forward_order();
            Ok(forward_deploy_response(
                deploy_leader_probe::probe_forward(&order, |node| {
                    self.forward_deploy(node, resources.clone(), tenant_id.clone())
                })
                .await,
            ))
        }
    }

    /// Deploys already-parsed `processes` and DMN `decisions` on this node's
    /// deployment partition (durable) and replicates the definition(s) in-memory
    /// to its other owned partitions. Returns the typed deployment result and the
    /// minted deployment events (for cross-node broadcast). The caller must be the
    /// partition-0 owner. `Err` carries `(title, detail)` for a 400.
    #[cfg(test)]
    pub(crate) async fn deploy_resources_locally(
        &self,
        processes: Vec<ProcessDefinition>,
        resource_names: &std::collections::HashMap<String, String>,
        decisions: Vec<nanobpmn_engine_core::dmn::DecisionRequirementsGraph>,
        drg_resource_names: &std::collections::HashMap<String, String>,
        tenant_id: &str,
    ) -> Result<(models::DeploymentResult, Arc<Vec<Event>>), (&'static str, String)> {
        self.deploy_resources_locally_with_forms(
            processes,
            resource_names,
            decisions,
            drg_resource_names,
            Vec::new(),
            Vec::new(),
            tenant_id,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn deploy_resources_locally_with_forms(
        &self,
        processes: Vec<ProcessDefinition>,
        resource_names: &std::collections::HashMap<String, String>,
        decisions: Vec<nanobpmn_engine_core::dmn::DecisionRequirementsGraph>,
        drg_resource_names: &std::collections::HashMap<String, String>,
        forms: Vec<nanobpmn_engine_core::FormResource>,
        generic_resources: Vec<nanobpmn_engine_core::GenericResource>,
        tenant_id: &str,
    ) -> Result<(models::DeploymentResult, Arc<Vec<Event>>), (&'static str, String)> {
        if let Err(detail) =
            check_replication_event_sizes(&processes, &decisions, &forms, &generic_resources)
        {
            // A size refusal is permanent and refuses the command: audit it
            // where it is decided (#2815).
            self.audit_gateway_deploy_rejection();
            return Err((DEPLOY_TOO_LARGE, detail));
        }
        self.receive_task_cluster_ready(&processes).await?;
        // #2750: a model shape newer than a peer's release would stall its
        // replication, so admission refuses it (retryable) until every peer
        // advertises the capability the shape was introduced under.
        self.model_capabilities_ready(
            &processes,
            nanobpmn_engine_core::model_capability::element_kind_capability,
        )
        .await
        .map_err(|detail| (DEPLOY_MODEL_CAPABILITY_UNAVAILABLE, detail))?;
        // The owner returns, besides the emitted events and commit, the
        // resolved (key, version) for every *requested* resource, read from the
        // state the deployment's own apply produced (#2244). An idempotent redeploy emits no event but must still
        // be reported with its existing version, so the response is built from
        // this resolution rather than from the events alone.
        type Resolved = Vec<(String, u64, i32)>;
        // Resolved decisions: (decision_id, name, key, version, drg_id, drg_key).
        type ResolvedDecisions = Vec<(String, String, u64, i32, String, u64)>;
        // Resolved DRGs: (drg_id, name, key, version).
        type ResolvedDrgs = Vec<(String, String, u64, i32)>;
        // Resolved forms: (form_id, key, version, resource_name).
        type ResolvedForms = Vec<(String, u64, i32, String)>;
        // Resolved generic resources: (resource_id, key, version, resource_name).
        type ResolvedResources = Vec<(String, u64, i32, String)>;
        #[allow(clippy::type_complexity)]
        let deploy_result: Result<
            (
                Arc<Vec<Event>>,
                Commit,
                Resolved,
                ResolvedDrgs,
                ResolvedDecisions,
                ResolvedForms,
                ResolvedResources,
            ),
            (&'static str, String),
        > = {
            // The actor round-trip, commit wait, and deployment fan-out run in
            // ONE detached owner task (#1855, mirroring the create path's #1582
            // owner): the deploy actor applies a queued command even after its
            // reply receiver is dropped, so awaiting any of these inline let a
            // cancelled caller persist a definition on partition 0 that was
            // never replicated — and an identical retry emits no definition
            // events, so it could not repair that. Awaiting the JoinHandle here
            // only OBSERVES the outcome; dropping it leaves the task running.
            // Admission (#1932): reserve an owner slot before spawning, or
            // shed the deploy without spawning anything.
            let Ok(owner_permit) = self.deploy_owners.clone().try_acquire_owned() else {
                return Err((
                    DEPLOY_OWNERS_SATURATED,
                    "Too many deployments are in flight; retry later".to_string(),
                ));
            };
            let owner = self.clone();
            // One mixed deployment = ONE command = ONE deployment key shared
            // by every co-deployed resource, so `bindingType: deployment`
            // forms / linked resources resolve (#1193). Never split it into
            // per-kind commands.
            // Worst-case install records (maximal keys/versions), derived
            // from the bundle itself for the size admission below (#2284).
            let worst_install: Vec<Event> =
                worst_case_replication_events(&processes, &decisions, &forms, &generic_resources)
                    .into_iter()
                    .map(|(_, e)| e)
                    .collect();
            let command = Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle {
                processes,
                decisions,
                forms,
                resources: generic_resources,
            });
            // The requested ids, resolved against the state the deployment's
            // OWN apply produced (#2244) — never a later read that a
            // concurrent redeploy could interleave with.
            let requested =
                nano_server_raft::deploy_resolution::DeploymentRequestIds::of_command(&command)
                    .unwrap_or_default();
            let task = nano_server_storage::caller_scope::spawn(async move {
                // Released when this owner finishes (#1932).
                let _owner_permit = owner_permit;
                // Held until the fan-out finishes: a retry's owner queues
                // behind any in-flight (possibly cancelled) deploy, so its
                // success implies every earlier apply is fully replicated.
                let _serial = owner.deploy_pipeline.clone().lock_owned().await;
                let (events, resolution) = if owner.deploys_through_raft() {
                    // Under Raft (#2224, #2229) the deployment is a command in
                    // partition 0's log: every replica of partition 0 folds
                    // the SAME events (message-start subscriptions and
                    // timer-start arming included), so a leader change can
                    // never leave a replica without them.
                    // Refuse a deployment whose install record could never
                    // reach another partition's log (#2284): partition 0
                    // would commit it and every fan-out/reconcile would be
                    // rejected for size forever. Size the worst-case record
                    // shapes (maximal keys/versions) derived from the bundle
                    // itself, never a context-free dry run: a scratch engine
                    // lacks cluster state (e.g. variables a timer start
                    // reads), so a dry run can fail on a deployment the real
                    // engine accepts and silently skip this check.
                    if owner.engine.partition_count() > 1
                        && let Some(need) = crate::raft::oversized_install_record(
                            &worst_install,
                            crate::raft::replicated_command_limit_bytes(),
                            INSTALL_RECORD_HEADROOM_BYTES,
                        )
                    {
                        // Audited HERE, in the caller-preserving owner, so a
                        // cancelled request still records it (#2815).
                        owner.audit_gateway_deploy_rejection();
                        return Err((
                            DEPLOY_TOO_LARGE,
                            format!(
                                "a deployed resource's install record (~{need} bytes) \
                                         exceeds the replicated command limit of {} bytes \
                                         (derived from NANOBPMN_RAFT_MAX_RPC_BYTES)",
                                crate::raft::replicated_command_limit_bytes()
                            ),
                        ));
                    }
                    // The whole deploy command must itself fit the Raft
                    // command limit, whatever the partition count: otherwise
                    // the batcher refuses it untyped, which would read as a
                    // retryable 503 and go unaudited (#2815). Refuse it as a
                    // permanent size refusal, audited once, here.
                    if let Some(need) = crate::raft::oversized_replicated_command(
                        &command,
                        // Sized with the caller the propose replicates, so the
                        // preflight matches admission (#2815).
                        nano_server_raft::caller::current(),
                        crate::raft::replicated_command_limit_bytes(),
                    ) {
                        owner.audit_gateway_deploy_rejection();
                        return Err((
                            DEPLOY_TOO_LARGE,
                            format!(
                                "the deployment command (~{need} bytes) exceeds the \
                                 replicated command limit of {} bytes (derived from \
                                 NANOBPMN_RAFT_MAX_RPC_BYTES)",
                                crate::raft::replicated_command_limit_bytes()
                            ),
                        ));
                    }
                    // The resolution rides the proposal's result: it was
                    // computed in the same engine turn as the apply (#2244).
                    let (events, resolution) = owner
                        .propose_deployment(command)
                        .await
                        .map_err(|(status, detail)| (deploy_error_title(status), detail))?;
                    let Some(resolution) = resolution else {
                        return Err((
                            DEPLOY_PARTITION_UNAVAILABLE,
                            "the deployment's apply returned no resource resolution".to_string(),
                        ));
                    };
                    (events, resolution)
                } else {
                    let (events, commit, resolution) = owner
                        .engine
                        .deploy_partition()
                        .with(move |engine: &mut Journal| {
                            let (events, commit) = engine.apply_command(command).map_err(|e| {
                                let title = engine_forbidden::engine_status(&e)
                                    .map_or(DEPLOY_INVALID, deploy_error_title);
                                (title, e.to_string())
                            })?;
                            let resolution =
                                nano_server_raft::deploy_resolution::resolve_deployment(
                                    engine.state(),
                                    &requested,
                                );
                            Ok::<_, (&'static str, String)>((events, commit, resolution))
                        })
                        .await?;
                    // Durability first.
                    commit.wait().await;
                    (events, resolution)
                };
                // Replicate the new definition(s) to the other local
                // partitions so any of them can instantiate the process (the
                // deployment itself is journaled only on partition 0;
                // replication is in-memory and re-derived on restart), and
                // under Raft (RF>1) into any follower replica engine actors of
                // the OTHER partitions. An idempotent redeploy emits no
                // events, so these are no-ops.
                if owner.deploys_through_raft() {
                    // Under Raft every other partition takes the deployment
                    // through its OWN log (#2284): no replica of any
                    // partition holds a definition its log did not deliver.
                    #[cfg(test)]
                    if owner
                        .crash_before_fanout_for_test
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        return Err((
                            DEPLOY_PARTITION_UNAVAILABLE,
                            "simulated crash before fan-out (#2252)".to_string(),
                        ));
                    }
                    owner.install_through_partition_logs(&events).await;
                    // An unchanged retry carries no definition records, so
                    // the fan-out above cannot repair partitions a
                    // predecessor that crashed between commit and fan-out
                    // left without the definition (#2252): before answering,
                    // complete this leader term's owed whole-set reconcile.
                    // A changing request delivers its own records; anything
                    // older is owed to the term's background pass.
                    if !events.iter().any(Event::is_deployment)
                        && let Err(msg) = owner.ensure_deployment_logs_repaired_locked().await
                    {
                        return Err((DEPLOY_PARTITION_UNAVAILABLE, msg));
                    }
                } else {
                    owner.replicate_deployment(&events).await;
                    owner.install_into_raft_replicas(&events).await;
                    // Peer broadcast belongs to the same detached, serialized
                    // owner: a cancelled caller must not leave peers without
                    // the definition (an identical retry emits no definition
                    // events, so it could never repair them). The synced spec's
                    // deployment request carries no `operationReference` yet
                    // (camunda#67491 re-sync) — `None`.
                    owner.broadcast_deployment(&events, None).await;
                }
                let nano_server_raft::deploy_resolution::DeploymentResolution {
                    processes: resolved,
                    drgs: resolved_drgs,
                    decisions: resolved_decisions,
                    forms: resolved_forms,
                    resources: resolved_resources,
                } = resolution;
                Ok((
                    events,
                    Commit::ready(),
                    resolved,
                    resolved_drgs,
                    resolved_decisions,
                    resolved_forms,
                    resolved_resources,
                ))
            });
            match task.await {
                Ok(r) => r,
                Err(e) => Err((DEPLOY_INVALID, format!("deployment owner task failed: {e}"))),
            }
        };
        let (
            events,
            _durable,
            resolved,
            resolved_drgs,
            resolved_decisions,
            resolved_forms,
            resolved_resources,
        ) = deploy_result?;

        // Every deploy emits a DeploymentCreated first (issue #47, Option B):
        // the engine mints the shared deployment key unconditionally so the
        // response envelope always carries a valid LongKey — even on a pure
        // idempotent redeploy that produces no ProcessDeployed events.
        let deployment_key = events
            .iter()
            .find_map(|e| match e {
                Event::DeploymentCreated { deployment_key, .. } => Some(deployment_key.to_string()),
                _ => None,
            })
            .unwrap_or_else(|| "0".to_string());
        let mut deployments: Vec<models::DeploymentMetadataResult> = resolved
            .into_iter()
            .map(|(process_id, process_definition_key, version)| {
                let resource_name = resource_names.get(&process_id).cloned().unwrap_or_default();
                let process_result = models::DeploymentProcessResult::new(
                    process_id,
                    version,
                    resource_name,
                    tenant_id.to_string(),
                    models::ProcessDefinitionKey(process_definition_key.to_string()),
                );
                models::DeploymentMetadataResult::new(
                    nanobpm_gateway_rest::types::Nullable::Present(process_result),
                    nanobpm_gateway_rest::types::Nullable::Null,
                    nanobpm_gateway_rest::types::Nullable::Null,
                    nanobpm_gateway_rest::types::Nullable::Null,
                    nanobpm_gateway_rest::types::Nullable::Null,
                )
            })
            .collect();
        // One metadata entry per deployed decision requirements graph...
        for (drg_id, drg_name, drg_key, version) in resolved_drgs {
            let resource_name = drg_resource_names.get(&drg_id).cloned().unwrap_or_default();
            let drg_result = models::DeploymentDecisionRequirementsResult::new(
                drg_id,
                drg_name,
                version,
                resource_name,
                tenant_id.to_string(),
                models::DecisionRequirementsKey(drg_key.to_string()),
            );
            deployments.push(models::DeploymentMetadataResult::new(
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Present(drg_result),
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Null,
            ));
        }
        // ...and one per decision it contains.
        for (decision_id, name, decision_key, version, drg_id, drg_key) in resolved_decisions {
            let decision_result = models::DeploymentDecisionResult::new(
                decision_id,
                version,
                name,
                tenant_id.to_string(),
                drg_id,
                models::DecisionDefinitionKey(decision_key.to_string()),
                models::DecisionRequirementsKey(drg_key.to_string()),
            );
            deployments.push(models::DeploymentMetadataResult::new(
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Present(decision_result),
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Null,
            ));
        }
        // One metadata entry per deployed form (`form` slot of the metadata).
        for (form_id, form_key, version, resource_name) in resolved_forms {
            let form_result = models::DeploymentFormResult::new(
                form_id,
                version,
                resource_name,
                tenant_id.to_string(),
                models::FormKey(form_key.to_string()),
            );
            deployments.push(models::DeploymentMetadataResult::new(
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Present(form_result),
                nanobpm_gateway_rest::types::Nullable::Null,
            ));
        }
        // One metadata entry per deployed generic resource (`resource` slot).
        for (resource_id, resource_key, version, resource_name) in resolved_resources {
            let resource_result = models::DeploymentResourceResult::new(
                resource_id,
                resource_name,
                version,
                tenant_id.to_string(),
                models::ResourceKey(resource_key.to_string()),
            );
            deployments.push(models::DeploymentMetadataResult::new(
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Null,
                nanobpm_gateway_rest::types::Nullable::Present(resource_result),
            ));
        }

        let result = models::DeploymentResult::new(
            models::DeploymentKey(deployment_key),
            tenant_id.to_string(),
            deployments,
        );
        // Deployments don't create jobs, but a freshly available process means a
        // later createProcessInstance can; nothing to notify here.
        Ok((result, events))
    }

    /// Parses and deploys `resources` on this node, the deployment
    /// partition's owner: the ONE owner-side deploy body shared by the REST
    /// handler and the forwarded `Deploy` frame. A deployment the gateway
    /// itself refuses — its resources do not parse, or it is too large to
    /// replicate — never reaches an engine, so it records its `FAIL` audit
    /// entry where the refusal is decided (#2815): here for a parse failure,
    /// and inside the caller-preserving deploy owner for a size refusal, so
    /// a cancelled request still records it; an engine rejection records its own
    /// ([`Journal::apply_command_attributed_at`]). A transient refusal (a
    /// saturated owner queue, no partition leader) refuses no command and is
    /// not audited.
    async fn deploy_on_owner(
        &self,
        resources: &[(String, String)],
        tenant_id: &str,
    ) -> Result<models::DeploymentResult, (u16, String)> {
        let parsed = match deploy_resources::parse_deploy_resources(resources) {
            Ok(parsed) => parsed,
            Err((_, detail)) => {
                self.audit_gateway_deploy_rejection();
                return Err((400, detail));
            }
        };
        for warning in &parsed.warnings {
            tracing::warn!("deployment: {warning}");
        }
        match self
            .deploy_resources_locally_with_forms(
                parsed.processes,
                &parsed.process_resource_names,
                parsed.decisions,
                &parsed.drg_resource_names,
                parsed.forms,
                parsed.generic_resources,
                tenant_id,
            )
            .await
        {
            Ok((result, _events)) => Ok(result),
            // A size refusal was audited where it was decided — the owner
            // task for the Raft checks, so a cancelled caller still records
            // it — never again here (#2815).
            Err((title, detail)) => Err((deploy_error_status(title), detail)),
        }
    }

    /// Records the `FAIL` audit entry (#2815) of a deployment the gateway
    /// refused, attributed to the request's caller. A request with no caller
    /// is not audited, like every other command.
    fn audit_gateway_deploy_rejection(&self) {
        let Some(caller) = nano_server_storage::caller_scope::current() else {
            return;
        };
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let deploy = Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle::default());
        self.store
            .record_gateway_audit_rejection(deploy.kind(), &caller, now_ms);
    }

    /// Runs a forwarded deploy on the partition-0 owner: parses, deploys locally,
    /// broadcasts to peers (inside the detached deploy owner), and returns the deployment JSON. Invoked by the
    /// `Deploy` falcon frame handler. `Err` is `(status, detail)`.
    #[allow(
        clippy::expect_used,
        reason = "infallible by construction: the deployment result is a serde-derived struct that always serializes to Value"
    )]
    pub async fn deploy_centralized(
        &self,
        resources: Vec<(String, String)>,
        tenant_id: String,
    ) -> Result<serde_json::Value, (u16, String)> {
        let result = self.deploy_on_owner(&resources, &tenant_id).await?;
        // The peer broadcast runs inside the detached deploy owner, so it
        // survives caller cancellation (#1855 review).
        Ok(serde_json::to_value(result).expect("deployment result serializes"))
    }

    /// Forwards a deploy to the partition-0 owner over the Falcon protocol and
    /// decodes its deployment JSON. Used when a gateway that does not own
    /// partition 0 receives an HTTP deploy. `Err` is `(status, detail)`. An
    /// older owner that may misread the deployment is not asked
    /// ([`admit_deploy_forward`]).
    pub(crate) async fn forward_deploy(
        &self,
        owner: u32,
        resources: Vec<(String, String)>,
        tenant_id: String,
    ) -> Result<models::DeploymentResult, (u16, String)> {
        let link = self.peers.link(owner).await.map_err(|e| {
            (
                e.http_status(),
                format!("deploy-partition owner unreachable: {e}"),
            )
        })?;
        if let Err((title, detail)) = admit_deploy_forward(&resources, |f| link.supports(f)) {
            let status = deploy_error_status(title);
            // No engine sees a permanent refusal decided here (#2815).
            if status == 400 {
                self.audit_gateway_deploy_rejection();
            }
            return Err((status, detail));
        }
        let res = link
            .deploy(resources, Some(tenant_id))
            .await
            .map_err(|e| (e.http_status(), format!("deploy forward failed: {e}")))?;
        if res.status != 200 {
            let detail = res
                .body
                .as_ref()
                .and_then(|b| b.as_str().map(str::to_string))
                .unwrap_or_else(|| "deployment rejected by owner".to_string());
            return Err((res.status, detail));
        }
        let body = res
            .body
            .ok_or((502u16, "owner returned no deployment body".to_string()))?;
        serde_json::from_value(body)
            .map_err(|e| (502u16, format!("malformed deployment response: {e}")))
    }

    /// The kind of `resource_key`'s deletion while it is still draining
    /// somewhere in the cluster (#3209), else `Ok(None)`: decided and not yet
    /// finalized on the deployment partition itself, or tombstoned there
    /// with a process-deletion copy still owed to another partition in the
    /// release outbox (that partition's finalize confirms it). Read together
    /// with a journal barrier and reported only once that state is durable
    /// (#3209 review): draining state enters the engine before its write is
    /// acknowledged, so a deletion that timed out on a stalled writer must
    /// not be reported as an idempotent success a restart would lose.
    /// `Ok(None)` on an unreachable engine, so the caller falls through to
    /// the logged begin, which refuses retryably; 503 when not durable, or
    /// (Raft) when a local hit cannot be confirmed by a quorum read.
    /// Read-only authorization preflight of the deciding `DeleteResource`
    /// on partition 0's engine (#2828 review), run before the deletion
    /// attempt and its fences are committed. A refusal maps exactly as the
    /// deciding command's would (403). An unreadable or timed-out partition
    /// fails closed (503) BEFORE anything shared is committed, so a caller
    /// whose preflight stalls never fences the process against new
    /// instances ([`deletion_preflight_outcome`]).
    async fn preflight_deletion_authorization(
        &self,
        resource_key: Key,
        drain: bool,
        delete_history: bool,
        caller: Option<&nanobpmn_engine_core::CallerClaims>,
    ) -> Result<(), (u16, String)> {
        // #2703 review: a newly elected partition-0 leader may not yet have
        // applied its predecessor's committed grant changes (a revocation),
        // so the grants are read only after partition 0's read barrier proves
        // every entry committed before this term is applied. Only a genuinely
        // non-Raft deployment (whose actor applies synchronously) skips it.
        let barrier =
            async { !self.deploys_through_raft() || self.partition0_read_barrier().await };
        self.preflight_deletion_authorization_with(
            resource_key,
            drain,
            delete_history,
            caller,
            barrier,
        )
        .await
    }

    /// [`Self::preflight_deletion_authorization`] with partition 0's read
    /// barrier injected. The barrier completes BEFORE the grants are read; a
    /// failed or timed-out barrier fails closed (503), so the check never
    /// decides on authorization state older than the current term.
    pub(crate) async fn preflight_deletion_authorization_with(
        &self,
        resource_key: Key,
        drain: bool,
        delete_history: bool,
        caller: Option<&nanobpmn_engine_core::CallerClaims>,
        barrier: impl std::future::Future<Output = bool>,
    ) -> Result<(), (u16, String)> {
        let Some(caller) = caller.cloned() else {
            return Ok(());
        };
        if !barrier.await {
            return deletion_preflight_outcome(None);
        }
        let handle = if self.deploys_through_raft() {
            match self.engine_handle_for(0) {
                Some(h) => h,
                None => return deletion_preflight_outcome(None),
            }
        } else {
            self.engine.deploy_partition().clone()
        };
        let command = Command::DeleteResource {
            resource_key,
            distributed: None,
            attempt: 0,
            delete_history,
            drain,
        };
        let verdict = crate::store_read::within(
            ENGINE_HEALTH_PROBE_BOUND,
            handle.try_with(move |journal| {
                journal.preflight_authorization_audited(&command, Some(&caller))
            }),
        )
        .await
        .ok()
        .flatten();
        deletion_preflight_outcome(verdict)
    }

    async fn draining_deletion_kind_on_deploy_partition(
        &self,
        resource_key: Key,
    ) -> Result<Option<nanobpmn_engine_core::DeletedResourceKind>, (u16, String)> {
        let handle = if self.deploys_through_raft() {
            match self.engine_handle_for(0) {
                Some(h) => h,
                None => return Ok(None),
            }
        } else {
            self.engine.deploy_partition().clone()
        };
        let read_local = || async {
            crate::store_read::within(
                ENGINE_HEALTH_PROBE_BOUND,
                handle.try_with(move |journal| {
                    let state = journal.engine().state();
                    let kind = draining_deletion_kind_in(state, resource_key);
                    let barrier = kind.map(|_| journal.barrier());
                    (kind, barrier)
                }),
            )
            .await
            .ok()
            .flatten()
        };
        let mut read = read_local().await;
        // #3209 review: in Raft mode local durability is not a linearizable
        // read. A freshly elected partition-0 leader may still hold draining
        // state whose finalize its predecessor already committed, so a local
        // hit is confirmed through a quorum read barrier and re-read once the
        // leader has applied up to the read index. No quorum: retryable 503.
        if self.deploys_through_raft() && matches!(read, Some((Some(_), _))) {
            if !self.partition0_read_barrier().await {
                return Err((
                    503,
                    "resource deletion unavailable: cannot confirm the draining deletion with a quorum read"
                        .to_string(),
                ));
            }
            read = read_local().await;
        }
        let Some((Some(kind), Some(barrier))) = read else {
            return Ok(None);
        };
        if matches!(
            crate::store_read::within(ENGINE_HEALTH_PROBE_BOUND, barrier.wait_durable()).await,
            Ok(true)
        ) {
            Ok(Some(kind))
        } else {
            Err((
                503,
                "resource deletion unavailable: the draining deletion is not yet durable"
                    .to_string(),
            ))
        }
    }

    /// Proposes a deployment through partition 0's log (#2224), returning its
    /// events AND the requested resources' metadata resolved in the SAME
    /// engine turn as the apply (#2244) — so a concurrent redeploy (e.g. on a
    /// new leader after a failover) can never interleave between the apply and
    /// the read-back and mix metadata across deployments.
    async fn propose_deployment(
        &self,
        command: Command,
    ) -> Result<
        (
            Arc<Vec<Event>>,
            Option<nano_server_raft::deploy_resolution::DeploymentResolution>,
        ),
        (u16, String),
    > {
        self.propose_partition_outcome(0, command, false, None)
            .await
            .map(|(events, reads)| (events, reads.deployment))
    }
}

#[cfg(test)]
#[path = "resources_tests.rs"]
pub(super) mod tests;
