//! Cluster and admin REST handlers: cluster status and topology, cluster
//! variables, exporting control, usage metrics (`system`), license, clock,
//! secrets and the audit log, with their area-only helpers. Moved verbatim out
//! of `main.rs` (#4174, ADR 0064); the only change is `pub(crate)` on items
//! that `main.rs`, the generated `stub_impls` or tests outside this module
//! call. The searches of these areas live in `search/`.

use crate::*;

/// Camunda's default cap on a metadata bag's serialized (UTF-8 JSON) size: 100
/// entries of a maximum-length name (256) plus a maximum-length value (8192), per
/// the spec's `CreateClusterVariableRequest.metadata` description.
pub(crate) const CLUSTER_VARIABLE_MAX_METADATA_BYTES: usize = 100 * (256 + 8192);

/// The engine kind for a REST kind (`JSON` when the request omits it — Camunda
/// 8.10: "Defaults to JSON if not specified").
fn cluster_variable_engine_kind(
    kind: Option<models::ClusterVariableKindEnum>,
) -> nanobpmn_engine_core::ClusterVariableKind {
    match kind {
        Some(models::ClusterVariableKindEnum::SecretReference) => {
            nanobpmn_engine_core::ClusterVariableKind::SecretReference
        }
        _ => nanobpmn_engine_core::ClusterVariableKind::Json,
    }
}

/// The engine metadata bag for a REST metadata bag (string/number scalars).
fn cluster_variable_engine_metadata(
    metadata: &ClusterVariableMetadata,
) -> std::collections::BTreeMap<String, Value> {
    metadata
        .iter()
        .map(|(k, v)| {
            (
                k.clone(),
                json_to_value(&serde_json::to_value(v).unwrap_or(serde_json::Value::Null)),
            )
        })
        .collect()
}

/// Projects a stored cluster variable into the create / update / single-get
/// `ClusterVariableResult` (always the full, untruncated value).
pub(crate) fn cluster_variable_result(v: &StoredClusterVariable) -> models::ClusterVariableResult {
    let (scope, tenant_id) = cluster_variable_scope(&v.tenant_id);
    models::ClusterVariableResult {
        name: v.name.clone(),
        scope,
        tenant_id,
        metadata: v.metadata.clone(),
        kind: cluster_variable_kind(v),
        value: cluster_variable_value_string(&v.value),
    }
}

/// The 500 `ProblemDetail` for a cluster-variable write that failed for a
/// reason other than its documented 404 / 409 (e.g. a peer that cannot yet take
/// the replicated commands during a rolling upgrade, or a quorum loss). The
/// underlying status is kept in the detail.
///
/// An authorization denial (`403`) keeps the engine's `FORBIDDEN` problem
/// instead, which `engine_forbidden::layer` answers with `403` (#3440).
pub(crate) fn cluster_variable_internal((status, detail): (u16, String)) -> models::ProblemDetail {
    engine_forbidden::or_forbidden(status, detail, |detail| {
        problem(
            "Cluster variable write failed",
            500,
            format!("({status}) {detail}"),
        )
    })
}

/// Validates a create/update metadata bag against the serialized-size cap
/// ([`CLUSTER_VARIABLE_MAX_METADATA_BYTES`]); the 100-entry cap is enforced by
/// the generated `maxProperties` validator before the handler runs. An omitted
/// bag is empty.
fn cluster_variable_metadata(
    metadata: &Option<ClusterVariableMetadata>,
) -> Result<ClusterVariableMetadata, models::ProblemDetail> {
    let metadata = metadata.clone().unwrap_or_default();
    let size = serde_json::to_vec(&metadata).map_or(usize::MAX, |b| b.len());
    if size > CLUSTER_VARIABLE_MAX_METADATA_BYTES {
        return Err(rejection(
            ProblemKind::InvalidArgument,
            format!(
                "The provided metadata exceeds the maximum serialized size of \
                 {CLUSTER_VARIABLE_MAX_METADATA_BYTES} bytes"
            ),
        ));
    }
    Ok(metadata)
}

impl ServerImpl {
    /// Returns the variable for `(tenant, name)`, if any. The lookup runs
    /// INSIDE the engine actor turn and clones only the matching record —
    /// cloning the whole state here would make a single-variable GET cost
    /// grow with the entire configuration store and block the actor on the
    /// copy (PR #1670 review). The full-state clone is reserved for search
    /// and expression snapshots ([`Self::cluster_variable_state`]).
    pub(crate) async fn cluster_variable_get(
        &self,
        tenant: Option<&str>,
        name: &str,
    ) -> Option<StoredClusterVariable> {
        let (t, n) = (tenant.map(str::to_string), name.to_string());
        self.state_read_handle()
            .await
            .with(move |j| {
                j.engine()
                    .cluster_variables()
                    .get(t.as_deref(), &n)
                    .map(|v| StoredClusterVariable::from_engine(t.as_deref(), &n, v))
            })
            .await
    }

    /// Creates a variable: 409 when `(tenant, name)` already exists.
    pub(crate) async fn cluster_variable_create(
        &self,
        tenant: Option<&str>,
        name: &str,
        value: Value,
        kind: Option<models::ClusterVariableKindEnum>,
        metadata: ClusterVariableMetadata,
    ) -> Result<StoredClusterVariable, (u16, String)> {
        self.cluster_variable_mutate(Command::CreateClusterVariable {
            tenant_id: tenant.map(str::to_string),
            name: name.to_string(),
            value,
            kind: cluster_variable_engine_kind(kind),
            metadata: cluster_variable_engine_metadata(&metadata),
            distributed: false,
            revision: 0,
        })
        .await?
        .ok_or_else(|| (500, "cluster variable vanished after create".to_string()))
    }

    /// Replaces a variable's value and metadata (id and kind preserved): 404
    /// when absent. An omitted metadata bag clears it (Camunda parity).
    pub(crate) async fn cluster_variable_update(
        &self,
        tenant: Option<&str>,
        name: &str,
        value: Value,
        metadata: ClusterVariableMetadata,
    ) -> Result<StoredClusterVariable, (u16, String)> {
        self.cluster_variable_mutate(Command::UpdateClusterVariable {
            tenant_id: tenant.map(str::to_string),
            name: name.to_string(),
            value,
            metadata: cluster_variable_engine_metadata(&metadata),
        })
        .await?
        .ok_or_else(|| (500, "cluster variable vanished after update".to_string()))
    }

    /// Deletes a variable: 404 when absent.
    pub(crate) async fn cluster_variable_delete(
        &self,
        tenant: Option<&str>,
        name: &str,
    ) -> Result<(), (u16, String)> {
        self.cluster_variable_mutate(Command::DeleteClusterVariable {
            tenant_id: tenant.map(str::to_string),
            name: name.to_string(),
            distributed: false,
            revision: 0,
        })
        .await
        .map(|_| ())
    }

    /// The single cluster-variable write funnel (#1657). Applies `command` on
    /// the authoritative partition 0 (which validates), then fans the
    /// resulting record out to every other partition as an idempotent
    /// `distributed` upsert / delete, each through that partition's replicated
    /// command path. Returns the post-apply record (`None` once deleted).
    ///
    /// Rolling-upgrade gate (ADR 0066): the new command variants are Raft
    /// entries an older binary cannot decode, so nothing is emitted unless
    /// every peer advertises [`falcon::cluster_join::FEATURE_CLUSTER_VARIABLES`]
    /// on its `/cluster` join handshake (#1661); otherwise
    /// the write fails closed with 503 and no partition is touched. Writes from
    /// this gateway are serialized so its fan-outs never interleave.
    ///
    /// Consistency contract (#3606): partition 0 is the sole authority —
    /// every mutation validates and commits there first, stamped with a
    /// monotonic revision, and records a pending distribution in the SAME
    /// proposal. The node that writes partition 0 then distributes it
    /// (`config_distribution`): it applies a revisioned copy of partition
    /// 0's current record on every other partition and acknowledges it on
    /// partition 0. A partition applies a copy only when it is newer than
    /// the revision it holds (kept after a delete as a tombstone), so copies
    /// racing through different gateways, or a resumed distribution and a
    /// live one, converge on the latest write in any delivery order, and a
    /// stale update cannot resurrect a deleted variable. An interrupted
    /// distribution surfaces as the request's error but stays pending on
    /// partition 0; the background resumer re-drives it until acknowledged,
    /// so no client re-issue is needed. Peers must also advertise
    /// [`falcon::cluster_join::FEATURE_CONFIG_DISTRIBUTION`].
    ///
    /// Untagged legacy journal (ADR 0066): with `NANOBPMN_JOURNAL_SEGMENTED=0`
    /// and more than one partition the journal records no producing
    /// partition, so an interrupted fan-out could not be told apart on restart
    /// (broadcasting would install a copy that never committed; key routing
    /// would lose it). There the rule is FAIL CLOSED, not "re-issue the write":
    /// every create/update/delete is rejected with 503 before any partition is
    /// touched ([`check_cluster_variable_journal_mode`], warned once at
    /// startup), and recovery refuses any such record
    /// ([`seglog::check_cluster_variable_attribution`]). Remedy: segmented
    /// journals, or a single partition.
    pub(crate) async fn cluster_variable_mutate(
        &self,
        command: Command,
    ) -> Result<Option<StoredClusterVariable>, (u16, String)> {
        let _serialized = self.cluster_variable_writes.lock().await;
        check_cluster_variable_journal_mode(
            legacy_journal_in_use(),
            self.engine.partition_count() as u64,
        )?;
        for node in self.engine.peer_nodes() {
            let link = self.peer_link(node).await.map_err(|(_, m)| {
                (
                    503,
                    format!("cluster variables unavailable: peer {node} unreachable: {m}"),
                )
            })?;
            if !link.supports(falcon::cluster_join::FEATURE_CLUSTER_VARIABLES)
                || !link.supports(falcon::cluster_join::FEATURE_CONFIG_DISTRIBUTION)
            {
                return Err((
                    503,
                    format!(
                        "cluster variables unavailable: peer {node} does not support \
                         replicated cluster variables yet (rolling upgrade in progress)"
                    ),
                ));
            }
        }
        let (tenant, name) = cluster_variable_target(&command)
            .ok_or_else(|| (500, "not a cluster-variable command".to_string()))?;
        self.check_authoritative_copy_fits(&command)?;
        // Partition 0 commits the write and, on the node that writes it,
        // distributes it to every other partition (#3606: revisioned copies,
        // pending until acknowledged — see `config_distribution`).
        let record = self.apply_cluster_variable_on(0, command).await?;
        Ok(record.map(|v| StoredClusterVariable::from_engine(tenant.as_deref(), &name, &v)))
    }
}

// Nano accepts both Camunda 8.10 cluster-variable kinds (#1296). A
// `SECRET_REFERENCE` variable's value is ordinary JSON that may carry
// `camunda.secrets.<name>` reference text; it is stored and returned verbatim
// and never resolved server-side — resolution happens at job activation,
// host-side (upstream: the value "contain[s] camunda.secrets.X references that
// are resolved at job activation time", `ClusterVariableKindEnum`).
impl ServerImpl {
    /// POST /v2/cluster-variables/global — create a global-scoped cluster
    /// variable. 200 with the created resource, or 409 when one already exists.
    pub(crate) async fn create_global_cluster_variable_impl(
        &self,
        body: &models::CreateClusterVariableRequest,
    ) -> Result<apis::cluster_variable::CreateGlobalClusterVariableResponse, ()> {
        use apis::cluster_variable::CreateGlobalClusterVariableResponse as Resp;
        let metadata = match cluster_variable_metadata(&body.metadata) {
            Ok(m) => m,
            Err(p) => return Ok(Resp::Status400_TheProvidedDataIsNotValid(p)),
        };
        let value = json_to_value(&body.value.0);
        match self
            .cluster_variable_create(None, &body.name, value, body.kind, metadata)
            .await
        {
            Ok(stored) => Ok(Resp::Status200_ClusterVariableCreated(
                cluster_variable_result(&stored),
            )),
            Err((409, _)) => Ok(Resp::Status409_AClusterVariableWithThisNameAlreadyExists(
                rejection(
                    ProblemKind::AlreadyExists,
                    format!(
                        "A global cluster variable named '{}' already exists.",
                        body.name
                    ),
                ),
            )),
            Err((413, detail)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            ))),
            Err(e) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    cluster_variable_internal(e),
                ),
            ),
        }
    }

    /// POST /v2/cluster-variables/tenants/{tenantId} — create a tenant-scoped
    /// cluster variable. 200 with the created resource, or 409 when one already
    /// exists for that tenant.
    pub(crate) async fn create_tenant_cluster_variable_impl(
        &self,
        path_params: &models::CreateTenantClusterVariablePathParams,
        body: &models::CreateClusterVariableRequest,
    ) -> Result<apis::cluster_variable::CreateTenantClusterVariableResponse, ()> {
        use apis::cluster_variable::CreateTenantClusterVariableResponse as Resp;
        let metadata = match cluster_variable_metadata(&body.metadata) {
            Ok(m) => m,
            Err(p) => return Ok(Resp::Status400_TheProvidedDataIsNotValid(p)),
        };
        let tenant = path_params.tenant_id.as_str();
        let value = json_to_value(&body.value.0);
        match self
            .cluster_variable_create(Some(tenant), &body.name, value, body.kind, metadata)
            .await
        {
            Ok(stored) => Ok(Resp::Status200_ClusterVariableCreated(
                cluster_variable_result(&stored),
            )),
            Err((409, _)) => Ok(
                Resp::Status409_AClusterVariableWithThisNameAlreadyExistsForTheGivenTenant(
                    rejection(
                        ProblemKind::AlreadyExists,
                        format!(
                            "A cluster variable named '{}' already exists for tenant '{tenant}'.",
                            body.name
                        ),
                    ),
                ),
            ),
            Err((413, detail)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            ))),
            Err(e) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    cluster_variable_internal(e),
                ),
            ),
        }
    }

    /// PUT /v2/cluster-variables/global/{name} — update a global-scoped cluster
    /// variable's value. 200 with the updated resource, or 404 when absent.
    pub(crate) async fn update_global_cluster_variable_impl(
        &self,
        path_params: &models::UpdateGlobalClusterVariablePathParams,
        body: &models::UpdateClusterVariableRequest,
    ) -> Result<apis::cluster_variable::UpdateGlobalClusterVariableResponse, ()> {
        use apis::cluster_variable::UpdateGlobalClusterVariableResponse as Resp;
        let metadata = match cluster_variable_metadata(&body.metadata) {
            Ok(m) => m,
            Err(p) => return Ok(Resp::Status400_TheProvidedDataIsNotValid(p)),
        };
        let value = json_to_value(&body.value.0);
        match self
            .cluster_variable_update(None, &path_params.name, value, metadata)
            .await
        {
            Ok(stored) => Ok(Resp::Status200_ClusterVariableUpdatedSuccessfully(
                cluster_variable_result(&stored),
            )),
            Err((404, _)) => Ok(Resp::Status404_ClusterVariableNotFound(rejection(
                ProblemKind::NotFound,
                format!("No global cluster variable named '{}'.", path_params.name),
            ))),
            Err((413, detail)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            ))),
            Err(e) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    cluster_variable_internal(e),
                ),
            ),
        }
    }

    /// PUT /v2/cluster-variables/tenants/{tenantId}/{name} — update a
    /// tenant-scoped cluster variable's value. 200 with the updated resource, or
    /// 404 when absent for that tenant.
    pub(crate) async fn update_tenant_cluster_variable_impl(
        &self,
        path_params: &models::UpdateTenantClusterVariablePathParams,
        body: &models::UpdateClusterVariableRequest,
    ) -> Result<apis::cluster_variable::UpdateTenantClusterVariableResponse, ()> {
        use apis::cluster_variable::UpdateTenantClusterVariableResponse as Resp;
        let metadata = match cluster_variable_metadata(&body.metadata) {
            Ok(m) => m,
            Err(p) => return Ok(Resp::Status400_TheProvidedDataIsNotValid(p)),
        };
        let tenant = path_params.tenant_id.as_str();
        let value = json_to_value(&body.value.0);
        match self
            .cluster_variable_update(Some(tenant), &path_params.name, value, metadata)
            .await
        {
            Ok(stored) => Ok(Resp::Status200_ClusterVariableUpdatedSuccessfully(
                cluster_variable_result(&stored),
            )),
            Err((404, _)) => Ok(Resp::Status404_ClusterVariableNotFound(rejection(
                ProblemKind::NotFound,
                format!(
                    "No cluster variable named '{}' for tenant '{tenant}'.",
                    path_params.name
                ),
            ))),
            Err((413, detail)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            ))),
            Err(e) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    cluster_variable_internal(e),
                ),
            ),
        }
    }

    /// GET /v2/cluster-variables/global/{name} — fetch a global-scoped cluster
    /// variable with its full value. 200 or 404.
    pub(crate) async fn get_global_cluster_variable_impl(
        &self,
        path_params: &models::GetGlobalClusterVariablePathParams,
    ) -> Result<apis::cluster_variable::GetGlobalClusterVariableResponse, ()> {
        use apis::cluster_variable::GetGlobalClusterVariableResponse as Resp;
        match self.cluster_variable_get(None, &path_params.name).await {
            Some(v) => Ok(Resp::Status200_ClusterVariableFound(
                cluster_variable_result(&v),
            )),
            None => Ok(Resp::Status404_ClusterVariableNotFound(rejection(
                ProblemKind::NotFound,
                format!("No global cluster variable named '{}'.", path_params.name),
            ))),
        }
    }

    /// GET /v2/cluster-variables/tenants/{tenantId}/{name} — fetch a
    /// tenant-scoped cluster variable with its full value. 200 or 404.
    pub(crate) async fn get_tenant_cluster_variable_impl(
        &self,
        path_params: &models::GetTenantClusterVariablePathParams,
    ) -> Result<apis::cluster_variable::GetTenantClusterVariableResponse, ()> {
        use apis::cluster_variable::GetTenantClusterVariableResponse as Resp;
        let tenant = path_params.tenant_id.as_str();
        match self
            .cluster_variable_get(Some(tenant), &path_params.name)
            .await
        {
            Some(v) => Ok(Resp::Status200_ClusterVariableFound(
                cluster_variable_result(&v),
            )),
            None => Ok(Resp::Status404_ClusterVariableNotFound(rejection(
                ProblemKind::NotFound,
                format!(
                    "No cluster variable named '{}' for tenant '{tenant}'.",
                    path_params.name
                ),
            ))),
        }
    }

    /// DELETE /v2/cluster-variables/global/{name} — delete a global-scoped
    /// cluster variable. 204 or 404.
    pub(crate) async fn delete_global_cluster_variable_impl(
        &self,
        path_params: &models::DeleteGlobalClusterVariablePathParams,
    ) -> Result<apis::cluster_variable::DeleteGlobalClusterVariableResponse, ()> {
        use apis::cluster_variable::DeleteGlobalClusterVariableResponse as Resp;
        match self.cluster_variable_delete(None, &path_params.name).await {
            Ok(()) => Ok(Resp::Status204_ClusterVariableDeletedSuccessfully),
            Err((404, _)) => Ok(Resp::Status404_ClusterVariableNotFound(rejection(
                ProblemKind::NotFound,
                format!("No global cluster variable named '{}'.", path_params.name),
            ))),
            Err((413, detail)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            ))),
            Err(e) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    cluster_variable_internal(e),
                ),
            ),
        }
    }

    /// DELETE /v2/cluster-variables/tenants/{tenantId}/{name} — delete a
    /// tenant-scoped cluster variable. 204 or 404.
    pub(crate) async fn delete_tenant_cluster_variable_impl(
        &self,
        path_params: &models::DeleteTenantClusterVariablePathParams,
    ) -> Result<apis::cluster_variable::DeleteTenantClusterVariableResponse, ()> {
        use apis::cluster_variable::DeleteTenantClusterVariableResponse as Resp;
        let tenant = path_params.tenant_id.as_str();
        match self
            .cluster_variable_delete(Some(tenant), &path_params.name)
            .await
        {
            Ok(()) => Ok(Resp::Status204_ClusterVariableDeletedSuccessfully),
            Err((404, _)) => Ok(Resp::Status404_ClusterVariableNotFound(rejection(
                ProblemKind::NotFound,
                format!(
                    "No cluster variable named '{}' for tenant '{tenant}'.",
                    path_params.name
                ),
            ))),
            Err((413, detail)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            ))),
            Err(e) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    cluster_variable_internal(e),
                ),
            ),
        }
    }
}

/// Folds every replica's exporting-phase read of one partition (#3740): all
/// phases when every replica answered, else the first failure (a replica that
/// cannot be checked is never skipped, so the status fails closed). An empty
/// replica set is unavailability too.
fn collect_replica_exporting_phases(
    reads: Vec<Result<nanobpmn_engine_core::ExportingPhase, (u16, String)>>,
) -> Result<Vec<nanobpmn_engine_core::ExportingPhase>, (u16, String)> {
    if reads.is_empty() {
        return Err((
            503,
            "exporting status unavailable: partition has no replica".to_string(),
        ));
    }
    reads.into_iter().collect()
}

/// Maps a failed exporting pause / resume (#3276) onto its REST problem:
/// `Ok` for the `500` variant, `Err` for the `503` one. An authorization
/// refusal (`403`, the engine's `EXPORTER:PAUSE` check, possibly relayed by
/// the partition leader) keeps its `FORBIDDEN` problem under the `500`
/// variant, which [`engine_forbidden`] answers as `403` — it must never
/// become a retryable `503`.
fn exporting_phase_error(
    (status, detail): (u16, String),
) -> Result<models::ProblemDetail, models::ProblemDetail> {
    match status {
        403 => Ok(rejection(ProblemKind::Forbidden, detail)),
        500 => Ok(problem("Internal error", 500, detail)),
        _ => Err(rejection(ProblemKind::Unavailable, detail)),
    }
}

/// Low bits of an exporting revision reserved for the issuing node's id.
const EXPORTING_REVISION_NODE_BITS: u32 = 16;

/// The revision of a new exporting pause/resume request (#3427): the
/// wall-clock time in milliseconds in the high bits and the issuing node's id
/// in the low [`EXPORTING_REVISION_NODE_BITS`], bumped past the last revision
/// this gateway issued so its own requests are strictly increasing even if the
/// clock steps back. The node id makes revisions from different gateways
/// unique (totally ordered by clock, then node), so two concurrent requests in
/// the same millisecond never tie: partitions ignore a revision older than
/// the one they last applied, and every partition picks the same winner.
pub(crate) fn next_exporting_revision(now_millis: u64, last: u64, node_id: u64) -> u64 {
    let mask = (1u64 << EXPORTING_REVISION_NODE_BITS) - 1;
    let node = node_id & mask;
    let tick = now_millis.max((last >> EXPORTING_REVISION_NODE_BITS).saturating_add(1));
    let tick = tick.min(u64::MAX >> EXPORTING_REVISION_NODE_BITS);
    (tick << EXPORTING_REVISION_NODE_BITS) | node
}

/// What a pause/resume fan-out does when partition `partition` (0-based, in
/// fan-out order) reports a stale-revision 409 after `attempts` re-mints
/// (#3427 review): re-mint only while no partition has been written in this
/// fan-out and the retry budget remains; otherwise stay fenced (409).
pub(crate) fn exporting_fanout_remints(partition: u64, attempts: u32) -> bool {
    partition == 0 && attempts < EXPORTING_REVISION_REMINT_ATTEMPTS
}

/// How many times one pause/resume request re-mints its revision above a
/// partition's stale-revision floor (#3427) before surfacing the 409.
pub(crate) const EXPORTING_REVISION_REMINT_ATTEMPTS: u32 = 3;

/// Inverse of [`stale_exporting_revision_detail`]; `None` for any other 409.
pub(crate) fn parse_stale_exporting_revision(detail: &str) -> Option<u64> {
    detail
        .strip_prefix(STALE_EXPORTING_REVISION_PREFIX)?
        .parse()
        .ok()
}

pub(crate) fn unix_millis_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

impl ServerImpl {
    /// `GET /v2/exporting` (#3206, #3276, #3740): the physical tenant's
    /// exporting phase, aggregated over the APPLIED phase of every replica of
    /// every partition ([`nanobpmn_engine_core::aggregate_exporting_phases`]):
    /// a single phase only when every replica reports it, else `MIXED` (e.g. a
    /// follower still `EXPORTING` after the quorum committed `PAUSED`). A
    /// replica that cannot be checked makes the status unknowable: 503.
    pub(crate) async fn get_exporting_status_impl(
        &self,
    ) -> Result<apis::exporting::GetExportingStatusResponse, ()> {
        use apis::exporting::GetExportingStatusResponse as Resp;
        use nanobpmn_engine_core::AggregatedExportingPhase as A;
        let mut phases = Vec::new();
        for p in 0..self.engine.partition_count() as u64 {
            let reads = self.exporting_replica_reads(p).await;
            match collect_replica_exporting_phases(reads) {
                Ok(replica_phases) => phases.extend(replica_phases),
                // A `403` (no `EXPORTER:PAUSE`, #3276 review) stays FORBIDDEN
                // and reveals no phase; anything else is unavailability.
                Err(e) => {
                    return Ok(match exporting_phase_error(e) {
                        Ok(p) => {
                            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)
                        }
                        Err(p) => Resp::Status503_TheServiceIsCurrentlyUnavailable(p),
                    });
                }
            }
        }
        let code = match nanobpmn_engine_core::aggregate_exporting_phases(&phases) {
            A::Exporting => models::ExportingStatusCode::Exporting,
            A::Paused => models::ExportingStatusCode::Paused,
            A::SoftPaused => models::ExportingStatusCode::SoftPaused,
            A::Mixed => models::ExportingStatusCode::Mixed,
        };
        Ok(
            Resp::Status200_TheCurrentExportingStatusOfThePhysicalTenant(
                models::ExportingStatusResponse::new(code),
            ),
        )
    }

    /// `POST /v2/exporting/pause[?soft=true]` (#3276).
    pub(crate) async fn pause_exporting_impl(
        &self,
        query_params: &models::PauseExportingQueryParams,
    ) -> Result<apis::exporting::PauseExportingResponse, ()> {
        use apis::exporting::PauseExportingResponse as Resp;
        let phase = if query_params.soft.unwrap_or(false) {
            nanobpmn_engine_core::ExportingPhase::SoftPaused
        } else {
            nanobpmn_engine_core::ExportingPhase::Paused
        };
        Ok(match self.set_exporting_phase_everywhere(phase).await {
            Ok(()) => Resp::Status204_ExportingWasSuccessfullyPaused,
            Err(e) => match exporting_phase_error(e) {
                Ok(p) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p),
                Err(p) => Resp::Status503_TheServiceIsCurrentlyUnavailable(p),
            },
        })
    }

    /// `POST /v2/exporting/resume` (#3276).
    pub(crate) async fn resume_exporting_impl(
        &self,
    ) -> Result<apis::exporting::ResumeExportingResponse, ()> {
        use apis::exporting::ResumeExportingResponse as Resp;
        Ok(
            match self
                .set_exporting_phase_everywhere(nanobpmn_engine_core::ExportingPhase::Exporting)
                .await
            {
                Ok(()) => Resp::Status204_ExportingWasSuccessfullyResumed,
                Err(e) => match exporting_phase_error(e) {
                    Ok(p) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p),
                    Err(p) => Resp::Status503_TheServiceIsCurrentlyUnavailable(p),
                },
            },
        )
    }

    /// Sets `phase` on EVERY partition (#3276), each through its own
    /// replicated log ([`Command::SetExportingPhase`]), like Zeebe's
    /// cluster-wide pause/resume. Refused (503) before any partition is
    /// touched while a peer does not advertise
    /// [`falcon::cluster_join::FEATURE_EXPORTING_CONTROL`] (rolling upgrade).
    /// Idempotent per partition, so an interrupted fan-out converges on retry
    /// (the status reads `MIXED` until it does).
    ///
    /// The mutex serializes fan-outs from THIS gateway only. Across gateways
    /// (#3427) each request carries a revision ([`next_exporting_revision`]:
    /// wall-clock milliseconds with this node's id in the low bits, so it is
    /// strictly increasing per gateway and unique across gateways) and every
    /// partition ignores a revision older than the one it last applied, so a
    /// stale fan-out still in flight cannot overwrite a newer one: the
    /// partitions converge on the request with the highest revision.
    pub(crate) async fn set_exporting_phase_everywhere(
        &self,
        phase: nanobpmn_engine_core::ExportingPhase,
    ) -> Result<(), (u16, String)> {
        check_exporting_phase_request(
            legacy_journal_in_use(),
            self.engine.partition_count() as u64,
            phase,
        )?;
        let mut last_revision = self.exporting_phase_writes.lock().await;
        // Every cluster member, not just static partition owners: with one
        // partition at RF 3 the owner set is this node alone, yet every
        // replica applies the record.
        if !self
            .peers
            .all_peers_support(falcon::cluster_join::FEATURE_EXPORTING_CONTROL)
            .await
            || !self
                .peers
                .all_peers_support(falcon::cluster_join::FEATURE_EXPORTING_REVISION)
                .await
            || (phase == nanobpmn_engine_core::ExportingPhase::SoftPaused
                && !self
                    .peers
                    .all_peers_support(falcon::cluster_join::FEATURE_EXPORTING_SOFT_PAUSE)
                    .await)
        {
            return Err((
                503,
                "exporting control unavailable: a cluster member is unreachable or does not \
                 support replicated exporting control yet (rolling upgrade in progress)"
                    .to_string(),
            ));
        }
        // A partition that rejects the revision as stale (this gateway's
        // in-memory counter restarted below a persisted revision, e.g. after a
        // clock step back across a restart) reports its floor; re-mint above
        // it and redo the fan-out (idempotent per partition). Bounded: each
        // retry's revision exceeds every floor seen so far.
        let node_id = u64::from(self.engine.topology().node_id);
        let mut attempts = 0u32;
        'fanout: loop {
            let revision = next_exporting_revision(unix_millis_now(), *last_revision, node_id);
            *last_revision = revision;
            for p in 0..self.engine.partition_count() as u64 {
                match self.exporting_phase_on(p, Some(phase), revision).await {
                    Ok(_) => {}
                    Err((409, detail)) => {
                        let Some(floor) = parse_stale_exporting_revision(&detail) else {
                            return Err((409, detail));
                        };
                        *last_revision = (*last_revision).max(floor);
                        // Re-mint only while NO partition has been written in
                        // this fan-out: once one has, a stale reply means a
                        // newer request overtook this one mid-fan-out, and
                        // re-minting would undo it (#3427 review). Stay fenced.
                        if !exporting_fanout_remints(p, attempts) {
                            return Err((409, detail));
                        }
                        attempts += 1;
                        continue 'fanout;
                    }
                    Err(e) => return Err(e),
                }
            }
            return Ok(());
        }
    }

    /// Every replica's applied exporting phase of partition `p` (#3740), one
    /// read per member of its replica set. Single-homed (no Raft) partitions
    /// have one copy, read through [`Self::exporting_phase_on`]. Fails closed
    /// (a 503 entry) for any member, observer learners included, that cannot
    /// answer the per-replica frame (rolling upgrade): it is never skipped.
    async fn exporting_replica_reads(
        &self,
        p: u64,
    ) -> Vec<Result<nanobpmn_engine_core::ExportingPhase, (u16, String)>> {
        if !self.raft_replicated() {
            return vec![self.exporting_phase_on(p, None, 0).await];
        }
        // Every member, observer learners included: an observer applies every
        // partition too, so it must agree before the status reads PAUSED.
        let replicas = self.engine.topology().members_of(p);
        let local = self.engine.topology().node_id;
        let mut reads = Vec::with_capacity(replicas.len());
        for node in replicas {
            reads.push(if node == local {
                self.exporting_replica_phase_local(p).await
            } else {
                self.exporting_replica_phase_on(node, p).await
            });
        }
        reads
    }

    /// Asks replica `node` for its applied exporting phase of partition `p`
    /// (#3740). An unreachable replica is a 503, never skipped.
    async fn exporting_replica_phase_on(
        &self,
        node: u32,
        p: u64,
    ) -> Result<nanobpmn_engine_core::ExportingPhase, (u16, String)> {
        let unreachable = |e: String| {
            (
                503,
                format!("exporting status unavailable: replica {node} of partition {p}: {e}"),
            )
        };
        let link = self
            .peers
            .link(node)
            .await
            .map_err(|e| unreachable(e.to_string()))?;
        // Checked per target (observers included): an older peer cannot
        // answer the frame, so the status fails closed rather than skipping it.
        if !link.supports(falcon::cluster_join::FEATURE_EXPORTING_REPLICA_STATUS) {
            return Err((
                503,
                format!(
                    "exporting status unavailable: replica {node} of partition {p} cannot report \
                     its exporting phase yet (rolling upgrade in progress)"
                ),
            ));
        }
        match link.exporting_replica_phase(p).await {
            Ok(r) if r.status == 200 => decode_peer_body(r.body.unwrap_or_default())
                .map_err(|e| (502, format!("malformed exporting-phase reply: {e}"))),
            Ok(r) => Err((r.status, peer_detail(&r))),
            Err(e) => Err(unreachable(e.to_string())),
        }
    }

    /// Sets (`Some`) and/or reads the replicated exporting phase of global
    /// partition `p` (#3276): locally when this node leads it, else through
    /// the leader's `ExportingPhase` peer frame. Returns the phase after the
    /// (optional) change.
    async fn exporting_phase_on(
        &self,
        p: u64,
        phase: Option<nanobpmn_engine_core::ExportingPhase>,
        revision: u64,
    ) -> Result<nanobpmn_engine_core::ExportingPhase, (u16, String)> {
        let key = nanobpmn_engine_core::compose_key(p, 0);
        let Some(node) = self.route_by_leader(key) else {
            return self.exporting_phase_local(p, phase, revision).await;
        };
        let link = self.peer_link(node).await?;
        match link.exporting_phase(p, phase, revision).await {
            Ok(r) if r.status == 200 => decode_peer_body(r.body.unwrap_or_default())
                .map_err(|e| (502, format!("malformed exporting-phase reply: {e}"))),
            Ok(r) => Err((r.status, peer_detail(&r))),
            Err(e) => Err((503, e.to_string())),
        }
    }
}

/// Parses `host` and `port` from a peer base URL like `http://10.0.0.1:8080` (or
/// bare `10.0.0.1:8080`). Returns `None` when no host/port can be extracted (e.g.
/// the empty self-address of a single-node topology), so the caller can fall back.
pub(crate) fn parse_host_port(url: &str) -> Option<(String, i32)> {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or(url);
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port) = authority.rsplit_once(':')?;
    if host.is_empty() {
        return None;
    }
    let port: i32 = port.parse().ok()?;
    Some((host.to_string(), port))
}

/// Races `getStatus`'s quorum probes, each yielding `(index, confirmed)`,
/// and returns the index of the FIRST confirmed one without waiting for the
/// rest (Camunda `StatusController`: UP once any partition has a healthy
/// leader, #2925 review); `None` once every probe has answered unconfirmed.
pub(crate) async fn first_confirmed_probe<F>(probes: impl IntoIterator<Item = F>) -> Option<usize>
where
    F: std::future::Future<Output = (usize, bool)>,
{
    let mut pending: futures_util::stream::FuturesUnordered<F> = probes.into_iter().collect();
    while let Some((idx, ok)) = futures_util::StreamExt::next(&mut pending).await {
        if ok {
            return Some(idx);
        }
    }
    None
}

/// Pure kernel behind `getStatus`'s probe fan-out (#2925 review): which nodes
/// to ask to confirm a quorum-backed leader of one partition. The locally
/// known live leader (if any) is asked first, then every OTHER configured
/// replica except this node (`me`). A known leader never short-circuits the
/// remote probes: an isolated former leader can keep `current_leader =
/// Some(me)` while the other replicas elect a healthy replacement, and only
/// a remote probe can find it. Only the replica that actually leads with a
/// live majority answers 200, so extra targets cannot make the check pass
/// wrongly. Duplicates are dropped.
pub(crate) fn status_probe_targets(
    local_leader: Option<u64>,
    replicas: &[u64],
    me: u64,
) -> Vec<u64> {
    let mut out: Vec<u64> = Vec::with_capacity(replicas.len().saturating_add(1));
    if let Some(l) = local_leader {
        out.push(l);
    }
    let mut i = 0;
    while i < replicas.len() {
        let r = replicas[i];
        if r != me && !out.contains(&r) {
            out.push(r);
        }
        i += 1;
    }
    out
}

/// How one partition's locally hosted Raft group vouches for a leader, as
/// gathered by `get_status_impl` (#2863, #2925 review).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartitionLeaderHealth {
    /// No Raft group for the partition is hosted here.
    NotHosted,
    /// The group knows no live leader (electing, shut down or failed).
    Leaderless,
    /// The group's live leader (this node or a peer) just confirmed a live
    /// majority with a quorum round-trip.
    LeaderQuorumConfirmed,
    /// The group knows a live leader, but it did not confirm a majority in
    /// time (lost quorum, unreachable, or no probe support): it may not be
    /// able to commit.
    LeaderUnconfirmed,
}

/// Pure decision behind `getStatus` (#2863). With Raft off, partitions are
/// served in-process by static ownership, so the tenant is UP iff any
/// partition exists. With Raft on, it is UP iff some hosted group's leader
/// just confirmed a live majority. A leaderless, shut-down or unconfirmed
/// group (or no registered group at all) never counts as healthy, so the
/// check fails closed.
pub(crate) fn cluster_status_up_decision(
    hosted: &[PartitionLeaderHealth],
    raft_replicated: bool,
) -> bool {
    if !raft_replicated {
        return !hosted.is_empty();
    }
    let mut i = 0;
    while i < hosted.len() {
        match hosted[i] {
            PartitionLeaderHealth::LeaderQuorumConfirmed => return true,
            PartitionLeaderHealth::NotHosted
            | PartitionLeaderHealth::Leaderless
            | PartitionLeaderHealth::LeaderUnconfirmed => {}
        }
        i += 1;
    }
    false
}

/// The license Nano reports: a Camunda cluster without a license key.
fn unlicensed_license_response() -> models::LicenseResponse {
    models::LicenseResponse {
        valid_license: false,
        license_type: "unknown".to_string(),
        is_commercial: false,
        expires_at: types::Nullable::Null,
    }
}

impl ServerImpl {
    /// Health of the default physical tenant (Zeebe `getStatus`, #2863): 204
    /// when at least one partition has a leader that can commit, else 503.
    /// The decision is [`cluster_status_up_decision`] over every configured
    /// partition, classified by
    /// [`PartitionLeaderHealth`]. A known leader never counts on its own:
    /// openraft keeps a leader that lost its quorum in `Leader` state, and it
    /// keeps heartbeating the followers it still reaches, so neither the
    /// leader's nor a connected follower's view proves a majority (#2925
    /// review). A group this node LEADS counts once a local quorum round-trip
    /// (`ensure_linearizable`) confirms a live majority; a group this node
    /// FOLLOWS counts once its leader answers the same check over the
    /// `ConfirmLeaderQuorum` peer probe. A partition this node does not host,
    /// or hosts with a leaderless (e.g. stopped) local group, is probed at
    /// each of its configured remote replicas (`replicas_of`), so the
    /// answer does not depend on which gateway is asked. All probes run concurrently under ONE
    /// shared [`write_forward_timeout`] deadline, so a call is bounded by one
    /// forward timeout however many partitions are hosted, and the call returns
    /// 204 at the first confirmed probe (Camunda `StatusController`: UP once any
    /// partition has a healthy leader) instead of waiting for the slow ones.
    pub(crate) async fn get_status_impl(&self) -> Result<apis::cluster::GetStatusResponse, ()> {
        use apis::cluster::GetStatusResponse as Resp;
        let n = self.engine.topology().num_partitions;
        let me = u64::from(self.engine.topology().node_id);
        let mut hosted: Vec<PartitionLeaderHealth> = Vec::with_capacity(n as usize);
        // (index into `hosted`, partition, candidate leader node): the local
        // group's live leader plus every other configured replica
        // (`status_probe_targets`); each must be quorum-confirmed to count.
        let mut pending: Vec<(usize, u64, u64)> = Vec::new();
        // Every partition is also asked at its configured remote replicas —
        // even when a local leader is known, since an isolated former leader
        // can keep a stale `Some(me)` while the others elect a healthy
        // replacement. The tenant-wide contract is "any
        // partition has a healthy leader", so only the replica that leads with
        // a live majority answers 200; followers and down nodes leave it
        // unconfirmed (#2925 review).
        for p in 0..n {
            let replicas: Vec<u64> = self
                .engine
                .topology()
                .replicas_of(p)
                .into_iter()
                .map(u64::from)
                .collect();
            let (fallback, local_leader) = match self.raft.get(p) {
                None => (PartitionLeaderHealth::NotHosted, None),
                Some(part) => (
                    PartitionLeaderHealth::Leaderless,
                    live_current_leader(&part.raft.metrics().borrow_watched()),
                ),
            };
            let targets = status_probe_targets(local_leader, &replicas, me);
            if targets.is_empty() {
                hosted.push(fallback);
            } else {
                for t in targets {
                    pending.push((hosted.len(), p, t));
                }
                hosted.push(PartitionLeaderHealth::LeaderUnconfirmed);
            }
        }
        let replicated = self.raft_replicated();
        if replicated && !pending.is_empty() {
            let deadline = tokio::time::Instant::now() + write_forward_timeout();
            let probes = pending.iter().map(|&(idx, p, leader)| async move {
                let ok = matches!(
                    tokio::time::timeout_at(
                        deadline,
                        self.leader_quorum_confirmed(p, leader, me, deadline)
                    )
                    .await,
                    Ok(true)
                );
                (idx, ok)
            });
            // Camunda's StatusController answers UP as soon as ONE partition
            // has a healthy leader, so stop at the first confirmed probe
            // rather than wait out every (possibly timing-out) probe during a
            // partial outage (#2925 review).
            if let Some(idx) = first_confirmed_probe(probes).await
                && let Some(h) = hosted.get_mut(idx)
            {
                *h = PartitionLeaderHealth::LeaderQuorumConfirmed;
            }
        }
        if cluster_status_up_decision(&hosted, replicated) {
            Ok(Resp::Status204_TheDefaultPhysicalTenantIsUPAndHasAtLeastOnePartitionWithAHealthyLeader)
        } else {
            Ok(Resp::Status503_TheDefaultPhysicalTenantIsDOWNAndDoesNotHaveAnyPartitionWithAHealthyLeader)
        }
    }

    /// Whether Raft `partition`'s `leader` confirms a live majority before
    /// `deadline`: a local quorum round-trip when this node (`me`) leads, else
    /// the leader's `ConfirmLeaderQuorum` peer probe. A leader that is
    /// unreachable, does not advertise
    /// [`FEATURE_LEADER_QUORUM_PROBE`](nano_falcon_protocol::cluster_join::FEATURE_LEADER_QUORUM_PROBE)
    /// or answers anything but 200 is unconfirmed (fail closed).
    async fn leader_quorum_confirmed(
        &self,
        partition: u64,
        leader: u64,
        me: u64,
        deadline: tokio::time::Instant,
    ) -> bool {
        if leader == me {
            let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
            return self.confirm_local_leader_quorum(partition, budget).await;
        }
        let Ok(node) = u32::try_from(leader) else {
            return false;
        };
        let Ok(link) = self.peers.link(node).await else {
            return false;
        };
        if !link.supports(nano_falcon_protocol::cluster_join::FEATURE_LEADER_QUORUM_PROBE) {
            return false;
        }
        let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
        matches!(
            link.confirm_leader_quorum(partition, budget).await,
            Ok(r) if r.status == 200
        )
    }

    /// License status (Zeebe `getLicense`, #2863). Nano carries no Camunda
    /// license, so it answers as a Camunda cluster started without a license
    /// key does: not valid, type `unknown`, not commercial, no expiry.
    pub(crate) async fn get_license_impl(&self) -> Result<apis::license::GetLicenseResponse, ()> {
        Ok(
            apis::license::GetLicenseResponse::Status200_ObtainsTheCurrentStatusOfTheCamundaLicense(
                unlicensed_license_response(),
            ),
        )
    }

    /// Reports the cluster as this gateway knows it now ([`live_topology`],
    /// #4888): one broker per node it hears from, each advertising
    /// every partition it is a replica of (deterministic `replicas_of` placement).
    /// Partition ids are surfaced 1-based (Camunda convention) over nano's 0-based
    /// internal partitions. A partition's `leader` is the node that reports to
    /// lead it; none is reported when no node does. `replication_factor` is the
    /// cluster's `effective_rf()`. A single-node cluster reports one broker
    /// leading every partition at RF=1. It never waits for a peer: clients call
    /// it to detect Nano.
    pub(crate) async fn get_topology_impl(&self) -> Result<apis::cluster::GetTopologyResponse, ()> {
        use apis::cluster::GetTopologyResponse as Resp;

        let version = env!("NANOBPM_VERSION").to_string();
        let topology = self.engine.topology();
        let num_nodes = topology.num_nodes();
        let num_partitions = topology.num_partitions;

        // host:port for a broker. Peer URLs are `http://host:port`; for a
        // single-node cluster `peers[0]` is unset, so fall back to this node's
        // bound PORT. `self` (this node) always reports its own bound port.
        let self_port: i32 = std::env::var("PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(8080);
        let host_port = |node: u32| -> (String, i32) {
            if node == topology.node_id {
                return ("0.0.0.0".to_string(), self_port);
            }
            let url = topology
                .peers
                .get(node as usize)
                .map(String::as_str)
                .unwrap_or("");
            parse_host_port(url).unwrap_or(("0.0.0.0".to_string(), self_port))
        };

        let live = self.live_topology();
        let brokers: Vec<models::BrokerInfo> = (0..num_nodes)
            .filter(|&node| live.is_listed(node))
            .map(|node| {
                // Every partition this node is a replica of (leader OR follower),
                // not just the ones it owns.
                // An observer (ADR 0072) is a learner of every partition: it
                // lists them all as `follower` (the upstream role enum has no
                // `learner`) with its lag when this gateway leads the
                // partition. It leads only after a promotion.
                let observer = topology.is_observer(node);
                let partitions: Vec<models::Partition> = (0..num_partitions)
                    .filter(|p| observer || topology.replicas_of(*p).contains(&node))
                    .map(|p| (p, live.replica(node, p)))
                    .map(|(p, replica)| models::Partition {
                        // 1-based partition id (Camunda convention).
                        partition_id: (p + 1) as i32,
                        role: replica.role.to_string(),
                        health: replica.health.to_string(),
                        // The state in the cluster configuration, not the live
                        // one: every replica is a permanent member, there is no
                        // joining/leaving/learner phase to advertise.
                        state: "active".to_string(),
                        nano_replication_lag: if observer {
                            observer_replication_lag(self, p, node)
                                .map(|lag| i64::try_from(lag).unwrap_or(i64::MAX))
                        } else {
                            None
                        },
                    })
                    .collect();
                let (host, port) = host_port(node);
                models::BrokerInfo {
                    // Unzoned cluster: the broker id is the node id as a string.
                    broker_id: node.to_string(),
                    node_id: node as i32,
                    host,
                    port,
                    partitions,
                    version: version.clone(),
                    nano_observer: observer.then_some(true),
                }
            })
            .collect();

        let topology_response = models::TopologyResponse {
            brokers,
            cluster_id: types::Nullable::Null,
            cluster_size: num_nodes as i32,
            partitions_count: num_partitions as i32,
            replication_factor: topology.effective_rf() as i32,
            gateway_version: version.clone(),
            last_completed_change_id: String::new(),
            // Advertise that this is a nanobpmn gateway (a superset of the Camunda
            // Orchestration Cluster API). Its presence lets SDK clients detect nano
            // from a single /v2/topology call and upgrade to the Falcon protocol.
            nano: Some(models::NanoEngineInfo {
                engine: "nanobpmn".to_string(),
                version: Some(version),
                // One engine version (#1871): `@nanobpm/engine-wasm` is stamped
                // with this crate's server/Cargo.toml version and published from
                // the same `v*` tag, so this names the exact wasm build of the
                // engine this server runs.
                engine_wasm_version: Some(env!("CARGO_PKG_VERSION").to_string()),
                falcon_path: "/falcon".to_string(),
            }),
        };

        Ok(
            Resp::Status200_ObtainsTheCurrentTopologyOfTheClusterTheGatewayIsPartOf(
                topology_response,
            ),
        )
    }
}

/// How often a gateway restarts one peer's paging after the peer lost its
/// snapshot (409) before failing the request.
const USAGE_METRICS_PEER_ATTEMPTS: u32 = 3;

/// Why collecting one peer's usage pages failed.
#[derive(Debug)]
pub(crate) enum PeerUsageError {
    /// The peer no longer holds the paging snapshot (409): restartable.
    SnapshotGone,
    /// Anything else: fails the request.
    Failed(String),
}

impl PeerUsageError {
    fn describe(self, node: u32) -> String {
        match self {
            Self::SnapshotGone => {
                format!("usage metrics from peer {node}: its paging snapshot kept expiring")
            }
            Self::Failed(detail) => detail,
        }
    }
}

/// Collects every page of one peer's usage totals (#3357 review) through
/// `fetch(after, snapshot)`, binding each continuation to the snapshot id
/// the first page returned. The cursor must strictly advance and every page
/// must name the first page's snapshot; a 409 is [`PeerUsageError::SnapshotGone`].
pub(crate) async fn collect_peer_usage_pages<F, Fut, E>(
    node: u32,
    mut fetch: F,
) -> Result<nanobpmn_engine_core::UsageTotals, PeerUsageError>
where
    F: FnMut(Option<(String, String)>, Option<u64>) -> Fut,
    Fut: std::future::Future<Output = Result<nano_server_raft::peer::PeerResult, E>>,
    E: std::fmt::Display,
{
    let mut totals = nanobpmn_engine_core::UsageTotals::default();
    let mut after: Option<(String, String)> = None;
    let mut snapshot: Option<u64> = None;
    loop {
        let res = fetch(after.clone(), snapshot).await.map_err(|e| {
            PeerUsageError::Failed(format!("usage metrics from peer {node} failed: {e}"))
        })?;
        if res.status == 409 && after.is_some() {
            return Err(PeerUsageError::SnapshotGone);
        }
        let page = usage_metrics_page_from_peer(node, res.status, res.body)
            .map_err(PeerUsageError::Failed)?;
        match (snapshot, page.snapshot) {
            (_, None) => {
                return Err(PeerUsageError::Failed(format!(
                    "usage metrics from peer {node} answered without a snapshot id"
                )));
            }
            (Some(want), Some(got)) if want != got => {
                return Err(PeerUsageError::Failed(format!(
                    "usage metrics from peer {node} answered from a different snapshot"
                )));
            }
            (_, Some(got)) => snapshot = Some(got),
        }
        totals.merge(&page.totals);
        match page.next {
            None => return Ok(totals),
            Some(next) if after.as_ref().is_some_and(|a| &next <= a) => {
                return Err(PeerUsageError::Failed(format!(
                    "usage metrics from peer {node} did not advance its page cursor"
                )));
            }
            Some(next) => after = Some(next),
        }
    }
}

/// Decodes a peer's `QueryUsageMetrics` reply: anything but a 200 with a
/// well-formed page is an error, never a smaller count (#3278).
pub(crate) fn usage_metrics_page_from_peer(
    node: u32,
    status: u16,
    body: Option<serde_json::Value>,
) -> Result<UsageMetricsPage, String> {
    if status != 200 {
        return Err(format!("usage metrics from peer {node} answered {status}"));
    }
    // No payload is not evidence of zero usage: fail closed (500).
    let body =
        body.ok_or_else(|| format!("usage metrics from peer {node} answered without a body"))?;
    serde_json::from_value(body)
        .map_err(|e| format!("malformed usage metrics from peer {node}: {e}"))
}

/// Maps merged usage totals onto the REST `UsageMetricsResponse` (#3278):
/// overall counts (assignees distinct across tenants), the number of tenants
/// with usage, and — only when `with_tenants` — the per-tenant breakdown.
/// The inclusive `[start, end]` usage window in epoch milliseconds, or `None`
/// when it lies wholly before the epoch (#3357). A pre-epoch start clamps to 0.
fn usage_window_ms(
    start: &chrono::DateTime<chrono::Utc>,
    end: &chrono::DateTime<chrono::Utc>,
) -> Option<(u64, u64)> {
    let end = u64::try_from(end.timestamp_millis()).ok()?;
    Some((u64::try_from(start.timestamp_millis()).unwrap_or(0), end))
}

pub(crate) fn usage_metrics_response(
    totals: &nanobpmn_engine_core::UsageTotals,
    with_tenants: bool,
) -> models::UsageMetricsResponse {
    let count = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    let item = |b: &nanobpmn_engine_core::UsageBucket| {
        models::UsageMetricsResponseItem::new(
            count(b.process_instances),
            count(b.decision_instances),
            count(b.assignees.len() as u64),
        )
    };
    let overall = totals.overall();
    let tenants = if with_tenants {
        totals
            .tenants
            .iter()
            .map(|(tenant, bucket)| (tenant.clone(), item(bucket)))
            .collect()
    } else {
        std::collections::HashMap::new()
    };
    let mut response = models::UsageMetricsResponse::new(
        count(overall.process_instances),
        count(overall.decision_instances),
        count(overall.assignees.len() as u64),
        count(totals.active_tenants()),
        tenants,
    );
    // A window reaching before some ledger's coverage is answered, but flagged
    // (#3357 review): never a silently partial count. A complete window keeps
    // the stock Camunda shape (both fields absent).
    if totals.incomplete {
        response.incomplete = Some(true);
        response.coverage_start_time = usage_coverage_start_time(totals.coverage_starts_at);
    }
    response
}

/// The instant from which every merged usage ledger is complete, or `None`
/// while some ledger's coverage is unknown (or out of the timestamp range).
fn usage_coverage_start_time(coverage_starts_at: u64) -> Option<chrono::DateTime<chrono::Utc>> {
    if coverage_starts_at == nanobpmn_engine_core::COVERAGE_UNKNOWN {
        return None;
    }
    i64::try_from(coverage_starts_at)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
}

impl ServerImpl {
    /// `GET /v2/system/usage-metrics` (#3278): Zeebe's usage metrics — started
    /// root process instances, evaluated decision instances and distinct task
    /// assignees — over the inclusive `[startTime, endTime]` window, from the
    /// partitions' durable usage ledgers (so pruned or deleted instances still
    /// count), merged across every node of the cluster. Assignees are distinct
    /// cluster-wide. `tenantId` restricts the counts to one tenant;
    /// `withTenants` adds the per-tenant breakdown. Any peer that cannot answer
    /// fails the request (500) rather than reporting a partial count.
    pub(crate) async fn get_usage_metrics_impl(
        &self,
        query: &models::GetUsageMetricsQueryParams,
    ) -> Result<apis::system::GetUsageMetricsResponse, ()> {
        use apis::system::GetUsageMetricsResponse as Resp;
        if query.end_time < query.start_time {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                "The endTime must not be before the startTime.".to_string(),
            )));
        }
        // A window wholly before 1970 holds no usage: the ledger's first
        // bucket is the epoch, so clamping its end to 0 would wrongly count it.
        let Some((start, end)) = usage_window_ms(&query.start_time, &query.end_time) else {
            return Ok(Resp::Status200_TheUsageMetricsSearchResult(
                usage_metrics_response(
                    &nanobpmn_engine_core::UsageTotals::default(),
                    query.with_tenants.unwrap_or(false),
                ),
            ));
        };
        let mut totals = match self.cluster_usage_totals(start, end).await {
            Ok(totals) => totals,
            Err(detail) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Usage metrics unavailable",
                        500,
                        detail,
                    )),
                );
            }
        };
        if let Some(tenant) = &query.tenant_id {
            totals.retain_tenant(tenant);
        }
        Ok(Resp::Status200_TheUsageMetricsSearchResult(
            usage_metrics_response(&totals, query.with_tenants.unwrap_or(false)),
        ))
    }

    /// The cluster-wide usage totals (#3278): this node's partitions merged
    /// with every peer's `QueryUsageMetrics` answer. A peer that is
    /// unreachable, predates the frame or answers non-200 is an error, never a
    /// silently smaller count.
    async fn cluster_usage_totals(
        &self,
        start: u64,
        end: u64,
    ) -> Result<nanobpmn_engine_core::UsageTotals, String> {
        let mut totals = self
            .local_usage_totals(start, end)
            .await
            .map_err(|(_, detail)| detail)?;
        for node in self.engine.peer_nodes() {
            let link = self
                .peer_link(node)
                .await
                .map_err(|(_, m)| format!("peer {node} unreachable: {m}"))?;
            if !link.supports(nano_falcon_protocol::cluster_join::FEATURE_USAGE_METRICS) {
                return Err(format!(
                    "peer {node} cannot report usage metrics yet (rolling upgrade in progress)"
                ));
            }
            // Page through the peer's assignees (#3357 review) so no reply
            // outgrows the transport. Every page comes from the snapshot the
            // first page took; when the peer lost it (409) the peer's whole
            // collection restarts (bounded), so pages of two snapshots never
            // mix.
            let mut attempt = 0;
            let peer_totals = loop {
                attempt += 1;
                match collect_peer_usage_pages(node, |after, snapshot| {
                    let link = &link;
                    async move { link.query_usage_metrics(start, end, after, snapshot).await }
                })
                .await
                {
                    Ok(peer_totals) => break peer_totals,
                    Err(PeerUsageError::SnapshotGone) if attempt < USAGE_METRICS_PEER_ATTEMPTS => {}
                    Err(e) => return Err(e.describe(node)),
                }
            };
            totals.merge(&peer_totals);
        }
        Ok(totals)
    }
}

impl ServerImpl {
    /// `GET /v2/audit-logs/{auditLogKey}` (#2705): one entry of the
    /// user-operations audit log, from this node's read model.
    pub(crate) async fn get_audit_log_impl(
        &self,
        path_params: &models::GetAuditLogPathParams,
    ) -> Result<apis::audit_log::GetAuditLogResponse, ()> {
        use apis::audit_log::GetAuditLogResponse as Resp;
        let raw = &path_params.audit_log_key;
        let row = raw
            .parse::<u64>()
            .ok()
            .and_then(|k| self.store.audit_log(k));
        // #4136: an entry of a category the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::AuditLog).await;
        Ok(match row {
            Some(row) if !visible.admits(&row.category) => {
                Resp::Status403_Forbidden(ReadFamily::AuditLog.forbidden())
            }
            Some(row) => Resp::Status200_TheAuditLogEntryIsSuccessfullyReturned(
                nanobpmn_search::audit_log::audit_log_result(&row),
            ),
            None => Resp::Status404_TheAuditLogWithTheGivenKeyWasNotFound(rejection(
                ProblemKind::NotFound,
                format!("Audit log with key '{raw}' not found"),
            )),
        })
    }

    /// `listSecrets` (#3206): every secret name the configured store holds,
    /// as `camunda.secrets.<name>` references. Names a reference cannot carry
    /// (see [`secrets::listable_secret_reference`]) are omitted. No configured
    /// store has no secrets, so it lists none.
    pub(crate) async fn list_secrets_impl(&self) -> Result<apis::secret::ListSecretsResponse, ()> {
        let references = self
            .secret_store
            .as_ref()
            .map(|store| store.names())
            .unwrap_or_default()
            .iter()
            .filter_map(|name| secrets::listable_secret_reference(name))
            .collect();
        Ok(
            apis::secret::ListSecretsResponse::Status200_TheReferencesTheCallerIsAuthorizedToSee(
                models::SecretListResult { references },
            ),
        )
    }

    /// `POST /v2/clock/reset` (#3206): reset the engine clock to system time.
    /// Nano's engine clock is the system clock (`pinClock` is not served), so
    /// the clock is always at system time and the reset succeeds as a no-op.
    pub(crate) async fn reset_clock_impl(&self) -> Result<apis::clock::ResetClockResponse, ()> {
        Ok(apis::clock::ResetClockResponse::Status204_TheClockWasSuccessfullyResetToTheSystemTime)
    }
}

#[cfg(test)]
#[path = "cluster_admin_tests.rs"]
mod tests;
