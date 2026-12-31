//! Implements the generated `nanobpm-console-api` per-tag `Api` traits for
//! [`ServerImpl`] by delegating to the hand-written console handler logic in
//! [`super`]. The generated router (`nanobpm_console_api::server::new`) is
//! mounted alongside the reduced hand-written router in `main.rs`.
//!
//! ## Strategy
//! The OpenAPI spec was authored *from* the hand-written DTOs, so the generated
//! models serialize to identical JSON. Each trait method therefore delegates to
//! a `nano_server_console::` core function (which returns a DTO or a `serde_json::Value`) and
//! round-trips through `serde_json` into the generated response model.
//!
//! ## Deviations from the hand-written handlers
//! * **RunStatus `crashed` → `error`**: the project `Phase` enum serializes
//!   `crashed`, but the spec's `RunStatus` has no such variant (it uses
//!   `error`). [`fix_run_status`] remaps it on any `RunState`-bearing value
//!   (identified by the presence of a `compiling` key) before conversion.
//! * **Collapsed status codes**: the spec exposes fewer status codes than some
//!   handlers produce. Where a handler's error status has no matching response
//!   variant it is mapped to the nearest available one (e.g. `500`/`400` on
//!   `GetModel` → `404`; list endpoints that only declare `200` fall back to an
//!   empty/default `200` body).

use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use headers::Host;
use http::Method;
use nanobpm_console_api::apis;
use nanobpm_console_api::models;
use nanobpm_console_api::types::Nullable;

use crate::ServerImpl;

/// `listInstances`: the page, a 400 for one that is too deep to read, a 500
/// for a failed read.
fn instance_page_response(
    page: Result<nano_server_console::InstancePage, nanobpmn_search::process_instance::PageError>,
) -> Result<apis::instances::ListInstancesResponse, ()> {
    use apis::instances::ListInstancesResponse as Resp;
    match page {
        Ok(page) => Ok(Resp::Status200_OnePageOfProcessInstances(from_dto(page))),
        Err(e) if e.is_client_error() => Ok(Resp::Status400_InvalidRequest(e.detail())),
        Err(e) => {
            tracing::error!("console: reading process instances failed: {}", e.detail());
            Err(())
        }
    }
}

/// Maps a console `state` filter string onto the REST state filter the shared
/// search layer applies (#2169). Accepts exactly the spec's enum values
/// (`Active` / `Suspended` / `Completed` / `Terminated`) — the names the
/// console projects for a row — so "filter by what you see" holds. An
/// unrecognized value yields `None`, i.e. no state constraint (unfiltered).
fn console_instance_state_filter(
    state: &str,
) -> Option<nanobpm_gateway_rest::models::ProcessInstanceStateFilterProperty> {
    use nanobpm_gateway_rest::models::ProcessInstanceStateEnum as S;
    let state = match state {
        "Active" => S::Active,
        "Suspended" => S::Suspended,
        "Completed" => S::Completed,
        "Terminated" => S::Terminated,
        _ => return None,
    };
    Some(
        nanobpm_gateway_rest::models::ProcessInstanceStateFilterProperty::ProcessInstanceStateEnum(
            state,
        ),
    )
}

// --- conversion helpers ---------------------------------------------------

/// Serialize a hand-written DTO and deserialize it into the generated model.
/// Safe because the spec's JSON property names/shapes match the DTOs.
#[allow(
    clippy::expect_used,
    reason = "infallible by construction: a concrete DTO serializes to Value and \
the generated model mirrors the DTO shape (compile-time spec parity); a mismatch \
is a codegen bug to surface loudly, not a runtime-recoverable condition"
)]
fn from_dto<T, D>(dto: D) -> T
where
    D: serde::Serialize,
    T: serde::de::DeserializeOwned,
{
    serde_json::from_value(serde_json::to_value(dto).expect("dto serializes"))
        .expect("generated model matches DTO shape")
}

/// Deserialize a `serde_json::Value` (already the response body shape) into the
/// generated model.
#[allow(
    clippy::expect_used,
    reason = "infallible by construction: the value already has the generated \
model's shape; a mismatch is a codegen/spec-drift bug to surface loudly"
)]
fn from_val<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> T {
    serde_json::from_value(v).expect("generated model matches value shape")
}

/// The empty-project-listing body served when [`nano_server_console::projects_list`]
/// fails. Kept as its own function so it can be held to the generated model's
/// shape: `projects_list` answers `200` only, and the adapter round-trips the body
/// through [`from_val`], which `expect`s a match — so a missing **required** field
/// (`urbanAvailable` on the spec's list response) would panic the handler instead
/// of serving the intended empty list. Returning the typed model's body here makes
/// that drift a compile error rather than a runtime panic.
#[allow(
    clippy::expect_used,
    reason = "infallible by construction: a freshly built generated-model value \
serializes to Value; failure would be a codegen bug, not a runtime condition"
)]
fn list_projects_fallback() -> serde_json::Value {
    let empty = nanobpm_console_api::models::ProjectsResponse::new(
        Vec::new(),
        false,
        nano_server_console::urban_available(),
        nano_server_console::projects::PLATFORMS
            .iter()
            .map(|s| s.to_string())
            .collect(),
    );
    serde_json::to_value(empty).expect("fallback response serializes")
}

/// Remap the project run `status` `crashed` → `error` on every `RunState`
/// object (identified by the `compiling` discriminator key) nested in `v`.
fn fix_run_status(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::Object(map) => {
            if map.contains_key("compiling")
                && let Some(serde_json::Value::String(s)) = map.get_mut("status")
                && s == "crashed"
            {
                *s = "error".to_string();
            }
            for child in map.values_mut() {
                fix_run_status(child);
            }
        }
        serde_json::Value::Array(arr) => {
            for child in arr.iter_mut() {
                fix_run_status(child);
            }
        }
        _ => {}
    }
}

/// Flatten an optional nullable request field to a plain `Option`.
fn flatten_nullable<T: Clone>(v: &Option<Nullable<T>>) -> Option<T> {
    match v {
        Some(Nullable::Present(x)) => Some(x.clone()),
        _ => None,
    }
}

// --- error handler --------------------------------------------------------

#[async_trait]
impl apis::ErrorHandler<()> for ServerImpl {}

// --- cluster --------------------------------------------------------------

#[async_trait]
impl apis::cluster::Cluster for ServerImpl {
    async fn get_cluster_health(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::cluster::GetClusterHealthResponse, ()> {
        let dto = nano_server_console::cluster_health(self).await;
        Ok(apis::cluster::GetClusterHealthResponse::Status200_ClusterHealth(from_dto(dto)))
    }

    async fn get_cluster_metrics(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::cluster::GetClusterMetricsResponse, ()> {
        let dto = nano_server_console::cluster_metrics(self).await;
        Ok(apis::cluster::GetClusterMetricsResponse::Status200_ClusterMetrics(from_dto(dto)))
    }

    async fn get_metrics(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::cluster::GetMetricsResponse, ()> {
        let dto = nano_server_console::build_local_metrics(self);
        Ok(apis::cluster::GetMetricsResponse::Status200_MetricsSnapshot(from_dto(dto)))
    }

    async fn get_topology(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::cluster::GetTopologyResponse, ()> {
        let dto = nano_server_console::topology(self);
        Ok(apis::cluster::GetTopologyResponse::Status200_ClusterTopology(from_dto(dto)))
    }
}

// --- config ---------------------------------------------------------------

#[async_trait]
impl apis::config::Config for ServerImpl {
    async fn get_ide_config(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::config::GetIdeConfigResponse, ()> {
        // Only 200 is declared; the sole error path is a task-join failure, so
        // fall back to computing the config on the current thread.
        let v = nano_server_console::config_ide()
            .await
            .unwrap_or_else(|_| nano_server_console::config::ide_config_json());
        Ok(apis::config::GetIdeConfigResponse::Status200_IDEConfig(
            from_val(v),
        ))
    }

    async fn get_server_config(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::config::GetServerConfigResponse, ()> {
        let v = nano_server_console::config_server(self);
        Ok(apis::config::GetServerConfigResponse::Status200_ServerConfig(from_val(v)))
    }

    async fn set_sla_mode(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::SetSlaRequest,
    ) -> Result<apis::config::SetSlaModeResponse, ()> {
        match nano_server_console::config_server_sla(self, &body.mode).await {
            Ok(v) => {
                Ok(apis::config::SetSlaModeResponse::Status200_UpdatedServerConfig(from_val(v)))
            }
            Err((_, msg)) => Ok(apis::config::SetSlaModeResponse::Status400_InvalidRequest(
                msg,
            )),
        }
    }
}

// --- extensions -----------------------------------------------------------

#[async_trait]
impl apis::server::Server for ServerImpl {
    async fn get_server_update(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::server::GetServerUpdateResponse, ()> {
        // Only 200 is declared; the handler is offline-soft and never errors.
        let v = nano_server_console::server_update()
            .await
            .unwrap_or_else(|_| serde_json::json!({}));
        Ok(apis::server::GetServerUpdateResponse::Status200_ServerUpdateStatus(from_val(v)))
    }
}

#[async_trait]
impl apis::extensions::Extensions for ServerImpl {
    async fn get_extensions(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::extensions::GetExtensionsResponse, ()> {
        let v = nano_server_console::extensions_list();
        Ok(apis::extensions::GetExtensionsResponse::Status200_ExtensionsOverview(from_val(v)))
    }

    async fn get_marketplace(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::GetMarketplaceQueryParams,
    ) -> Result<apis::extensions::GetMarketplaceResponse, ()> {
        // Only 200 is declared; on a registry error fall back to empty entries.
        // `refresh=true` is the explicit "check now" that bypasses the cache TTL
        // (still single-flight — see nano_server_console::extensions).
        let force = query_params.refresh.unwrap_or(false);
        let v = nano_server_console::extensions_marketplace(force)
            .await
            .unwrap_or_else(|_| serde_json::json!({ "entries": [] }));
        Ok(apis::extensions::GetMarketplaceResponse::Status200_MarketplaceListing(from_val(v)))
    }

    async fn get_extension_readme(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::GetExtensionReadmeQueryParams,
    ) -> Result<apis::extensions::GetExtensionReadmeResponse, ()> {
        match nano_server_console::extensions_readme(query_params.pkg.clone()).await {
            Ok(v) => {
                Ok(apis::extensions::GetExtensionReadmeResponse::Status200_PackREADME(from_val(v)))
            }
            Err((_, msg)) => {
                Ok(apis::extensions::GetExtensionReadmeResponse::Status404_NotFound(msg))
            }
        }
    }

    async fn get_extension_changelog(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::GetExtensionChangelogQueryParams,
    ) -> Result<apis::extensions::GetExtensionChangelogResponse, ()> {
        match nano_server_console::extensions_changelog(
            query_params.pkg.clone(),
            query_params.from.clone(),
            query_params.to.clone(),
        )
        .await
        {
            Ok(v) => Ok(
                apis::extensions::GetExtensionChangelogResponse::Status200_PackChangelog(from_val(
                    v,
                )),
            ),
            Err((status, msg)) => {
                use apis::extensions::GetExtensionChangelogResponse as Resp;
                if status == http::StatusCode::INTERNAL_SERVER_ERROR {
                    Ok(Resp::Status500_InternalError(msg))
                } else {
                    Ok(Resp::Status404_NotFound(msg))
                }
            }
        }
    }

    async fn install_extension(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::ExtPkgRequest,
    ) -> Result<apis::extensions::InstallExtensionResponse, ()> {
        match nano_server_console::extensions_install(body.pkg.clone()).await {
            Ok(v) => Ok(
                apis::extensions::InstallExtensionResponse::Status201_InstalledExtension(from_val(
                    v,
                )),
            ),
            Err((_, msg)) => {
                Ok(apis::extensions::InstallExtensionResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn install_urban_toolkit(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::extensions::InstallUrbanToolkitResponse, ()> {
        match nano_server_console::ensure_urban_toolkit().await {
            Ok(available) => Ok(
                apis::extensions::InstallUrbanToolkitResponse::Status200_UrbanToolkitAvailabilityAfterEnsuringInstallation(
                    models::UrbanToolkitStatus { available },
                ),
            ),
            Err((_, msg)) => Ok(
                apis::extensions::InstallUrbanToolkitResponse::Status400_InvalidRequest(msg),
            ),
        }
    }

    async fn remove_extension(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::ExtPkgRequest,
    ) -> Result<apis::extensions::RemoveExtensionResponse, ()> {
        match nano_server_console::extensions_remove(&body.pkg) {
            Ok(_) => Ok(apis::extensions::RemoveExtensionResponse::Status204_Removed),
            Err((_, msg)) => {
                Ok(apis::extensions::RemoveExtensionResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn trust_extension(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::TrustRequest,
    ) -> Result<apis::extensions::TrustExtensionResponse, ()> {
        let yolo = flatten_nullable(&body.yolo);
        let approve = flatten_nullable(&body.approve);
        let revoke = flatten_nullable(&body.revoke);
        // Only 200 is declared; on a save error fall back to the current view.
        let v = nano_server_console::extensions_trust(yolo, approve, revoke)
            .unwrap_or_else(|_| nano_server_console::extensions_list());
        Ok(
            apis::extensions::TrustExtensionResponse::Status200_UpdatedExtensionsOverview(
                from_val(v),
            ),
        )
    }
}

// --- instances ------------------------------------------------------------

#[async_trait]
impl apis::instances::Instances for ServerImpl {
    async fn get_instance(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetInstancePathParams,
    ) -> Result<apis::instances::GetInstanceResponse, ()> {
        match nano_server_console::instance_detail(self, &path_params.key).await {
            Ok(Some(dto)) => {
                Ok(apis::instances::GetInstanceResponse::Status200_InstanceDetail(from_dto(dto)))
            }
            Ok(None) => Ok(apis::instances::GetInstanceResponse::Status404_NotFound(
                "no such instance".to_string(),
            )),
            Err(nano_server_console::ArchiveLookupIncomplete(why)) => Ok(
                apis::instances::GetInstanceResponse::Status503_TheInstanceIsNotInTheHotReadModelAndTheHistoryArchiveCouldNotBeFullyRead(why),
            ),
        }
    }

    async fn list_instances(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::ListInstancesQueryParams,
    ) -> Result<apis::instances::ListInstancesResponse, ()> {
        let page = query_params.page.map(|p| p as i64).unwrap_or(0);
        let page_size = query_params.page_size.map(|p| p as i64).unwrap_or(50);
        let filter = nanobpm_gateway_rest::models::ProcessInstanceFilter {
            state: query_params
                .state
                .as_deref()
                .and_then(console_instance_state_filter),
            has_incident: query_params.has_incident,
            // Definition dimensions (#2874): the same filter fields, so the
            // same matcher, as `POST /v2/process-instances/search`.
            process_definition_id: query_params
                .process_definition_id
                .clone()
                .map(nanobpm_gateway_rest::models::StringFilterProperty::String),
            process_definition_version: query_params
                .process_definition_version
                .map(nanobpm_gateway_rest::models::IntegerFilterProperty::I32),
            process_definition_key: query_params.process_definition_key.clone().map(|k| {
                nanobpm_gateway_rest::models::ProcessDefinitionKeyFilterProperty::ProcessDefinitionKey(
                    nanobpm_gateway_rest::models::ProcessDefinitionKey(k),
                )
            }),
            ..nanobpm_gateway_rest::models::ProcessInstanceFilter::new()
        };
        // No console filter → pass `None` so the page is pushed into the
        // store's bounded `key DESC LIMIT/OFFSET` query (#2169).
        let filter = (filter.state.is_some()
            || filter.has_incident.is_some()
            || filter.process_definition_id.is_some()
            || filter.process_definition_version.is_some()
            || filter.process_definition_key.is_some())
        .then_some(filter);
        let source = self.read_source();
        if query_params.include.as_deref() == Some("archive") {
            // Fused history view (#1783): hot + archived rows, with a
            // completeness notice. The cold side filters on the same
            // recognized state name the hot filter was built from.
            let state = query_params
                .state
                .clone()
                .filter(|s| console_instance_state_filter(s).is_some());
            let dto = nano_server_console::instances_with_archive(
                self,
                page,
                page_size,
                state,
                query_params.has_incident,
                {
                    let filter = filter
                        .clone()
                        .unwrap_or_else(nanobpm_gateway_rest::models::ProcessInstanceFilter::new);
                    move |row: &nano_server_storage::readstore::ProcessInstanceRow| {
                        nanobpmn_search::process_instance::match_process_instance_definition(
                            &filter, row,
                        )
                    }
                },
                |offset, limit| {
                    nanobpmn_search::process_instance::process_instance_rows_page(
                        &source,
                        filter.as_ref(),
                        offset,
                        limit,
                    )
                },
            )
            .await;
            return instance_page_response(dto);
        }
        let dto = nano_server_console::instances(page, page_size, |offset, limit| {
            nanobpmn_search::process_instance::process_instance_rows_page(
                &source,
                filter.as_ref(),
                offset,
                limit,
            )
        });
        instance_page_response(dto)
    }

    async fn list_process_definitions(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::ListProcessDefinitionsQueryParams,
    ) -> Result<apis::instances::ListProcessDefinitionsResponse, ()> {
        // One summary per process id, aggregated in SQL (#4309): the
        // version rows are never materialised.
        let groups = self.store.process_definition_groups().map_err(|e| {
            tracing::error!(error = %e, "console: reading process definition groups failed");
        })?;
        let dto = nano_server_console::process_definition_groups(
            &groups,
            query_params.page.map(i64::from).unwrap_or(0),
            query_params.page_size.map(i64::from).unwrap_or(50),
            query_params.search.as_deref(),
        );
        Ok(
            apis::instances::ListProcessDefinitionsResponse::Status200_OnePageOfProcesses(
                from_dto(dto),
            ),
        )
    }

    async fn list_process_definition_versions(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::ListProcessDefinitionVersionsQueryParams,
    ) -> Result<apis::instances::ListProcessDefinitionVersionsResponse, ()> {
        // Only the requested id's versions, read keyed by process id (#4309).
        let rows = self
            .store
            .process_definitions_by_process_ids(std::slice::from_ref(
                &query_params.process_definition_id,
            ))
            .map_err(|e| {
                tracing::error!(error = %e, "console: reading process definition versions failed");
            })?;
        let dto = nano_server_console::process_definition_versions(
            &rows,
            &query_params.process_definition_id,
            query_params.page.map(i64::from).unwrap_or(0),
            query_params.page_size.map(i64::from).unwrap_or(50),
        );
        Ok(
            apis::instances::ListProcessDefinitionVersionsResponse::Status200_OnePageOfVersions(
                from_dto(dto),
            ),
        )
    }

    async fn resolve_incident(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::ResolveIncidentPathParams,
    ) -> Result<apis::instances::ResolveIncidentResponse, ()> {
        use apis::instances::ResolveIncidentResponse as Resp;

        use crate::ResolveIncidentOutcome as Out;

        let incident_key: u64 = match path_params.incident_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_NotFound(format!(
                    "Incident key '{}' is not a valid key.",
                    path_params.incident_key
                )));
            }
        };

        // Console operator action: no operationReference (that is a client
        // idempotency token on the public v2 API). Operate-style one-click retry:
        // a JobNoRetries incident's parked job is granted a retry before the
        // shared resolve core runs, so the single button doesn't dead-end on the
        // engine's Zeebe-parity "update its retries first" guard.
        Ok(
            match nano_server_raft::caller::operator_origin(
                self.resolve_incident_operator(incident_key),
            )
            .await
            {
                Out::Resolved => Resp::Status204_TheIncidentWasResolved,
                Out::NotFound(d) => Resp::Status404_NotFound(d),
                Out::NotResolvable(d) => Resp::Status409_AlreadyExists(d),
                // A transient Raft condition (handoff pause / leader election) is
                // retryable — surface it as 503, not a 500 internal fault.
                Out::Unavailable(d) => Resp::Status503_TheServiceIsCurrentlyUnavailable(d),
                Out::Forbidden(d) => Resp::Status403_Forbidden(d),
                Out::Internal(d) => Resp::Status500_InternalError(d),
            },
        )
    }

    async fn cancel_instance(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::CancelInstancePathParams,
    ) -> Result<apis::instances::CancelInstanceResponse, ()> {
        use apis::instances::CancelInstanceResponse as Resp;

        use crate::CancelInstanceOutcome as Out;

        let instance_key: u64 = match path_params.key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_NotFound(format!(
                    "Instance key '{}' is not a valid key.",
                    path_params.key
                )));
            }
        };

        // Console operator action: reuses the same engine-command + leader-forward
        // core as `POST /v2/process-instances/{key}/cancellation`.
        Ok(
            match nano_server_raft::caller::operator_origin(
                self.cancel_instance_core(instance_key, None),
            )
            .await
            {
                Out::Canceled => Resp::Status204_TheInstanceWasCancelled,
                Out::NotFound(d) => Resp::Status404_NotFound(d),
                Out::Unavailable(d) => Resp::Status503_TheServiceIsCurrentlyUnavailable(d),
                Out::Forbidden(d) => Resp::Status403_Forbidden(d),
                Out::Internal(d) => Resp::Status500_InternalError(d),
            },
        )
    }

    async fn suspend_instance(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::SuspendInstancePathParams,
    ) -> Result<apis::instances::SuspendInstanceResponse, ()> {
        use apis::instances::SuspendInstanceResponse as Resp;

        use crate::TransitionInstanceOutcome as Out;

        let instance_key: u64 = match path_params.key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status400_InvalidRequest(format!(
                    "Instance key '{}' is not a valid key.",
                    path_params.key
                )));
            }
        };

        // Console operator action: reuses the same engine-command + leader-forward
        // core as `POST /v2/process-instances/{key}/suspension`.
        Ok(
            match nano_server_raft::caller::operator_origin(
                self.suspend_instance_core(instance_key, None),
            )
            .await
            {
                Out::Ok => Resp::Status204_TheInstanceWasSuspended,
                Out::Conflict(d) => Resp::Status400_InvalidRequest(d),
                Out::NotFound(d) => Resp::Status404_NotFound(d),
                Out::Unavailable(d) => Resp::Status503_TheServiceIsCurrentlyUnavailable(d),
                Out::Forbidden(d) => Resp::Status403_Forbidden(d),
                Out::Internal(d) => Resp::Status500_InternalError(d),
            },
        )
    }

    async fn resume_instance(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::ResumeInstancePathParams,
    ) -> Result<apis::instances::ResumeInstanceResponse, ()> {
        use apis::instances::ResumeInstanceResponse as Resp;

        use crate::TransitionInstanceOutcome as Out;

        let instance_key: u64 = match path_params.key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status400_InvalidRequest(format!(
                    "Instance key '{}' is not a valid key.",
                    path_params.key
                )));
            }
        };

        // Console operator action: reuses the same engine-command + leader-forward
        // core as `POST /v2/process-instances/{key}/resumption`.
        Ok(
            match nano_server_raft::caller::operator_origin(
                self.resume_instance_core(instance_key, None),
            )
            .await
            {
                Out::Ok => Resp::Status204_TheInstanceWasResumed,
                Out::Conflict(d) => Resp::Status400_InvalidRequest(d),
                Out::NotFound(d) => Resp::Status404_NotFound(d),
                Out::Unavailable(d) => Resp::Status503_TheServiceIsCurrentlyUnavailable(d),
                Out::Forbidden(d) => Resp::Status403_Forbidden(d),
                Out::Internal(d) => Resp::Status500_InternalError(d),
            },
        )
    }

    async fn set_instance_variables(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        _path_params: &models::SetInstanceVariablesPathParams,
        body: &models::SetInstanceVariablesRequest,
    ) -> Result<apis::instances::SetInstanceVariablesResponse, ()> {
        use apis::instances::SetInstanceVariablesResponse as Resp;

        use crate::SetVariablesOutcome as Out;

        let scope_key: u64 = match body.scope_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status400_InvalidRequest(format!(
                    "Scope key '{}' is not a valid key.",
                    body.scope_key
                )));
            }
        };

        // The generated `types::Object` wraps the raw JSON value in `.0`; forward
        // it verbatim so the engine (or a peer) re-derives identical values.
        let variables: serde_json::Map<String, serde_json::Value> = body
            .variables
            .iter()
            .map(|(name, obj)| (name.clone(), obj.0.clone()))
            .collect();
        let local = body.local.unwrap_or(false);

        Ok(
            match nano_server_raft::caller::operator_origin(
                self.set_variables_core(scope_key, variables, local, None),
            )
            .await
            {
                Out::Updated => Resp::Status204_TheVariablesWereMerged,
                Out::ScopeNotFound(d) => Resp::Status404_NotFound(d),
                Out::Unavailable(d) => Resp::Status503_TheServiceIsCurrentlyUnavailable(d),
                Out::Forbidden(d) => Resp::Status403_Forbidden(d),
                Out::Internal(d) => Resp::Status500_InternalError(d),
            },
        )
    }
}

// --- traces ---------------------------------------------------------------

#[async_trait]
impl apis::traces::Traces for ServerImpl {
    async fn get_trace(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetTracePathParams,
    ) -> Result<apis::traces::GetTraceResponse, ()> {
        match nano_server_console::trace_detail(self, &path_params.key) {
            Some(dto) => Ok(apis::traces::GetTraceResponse::Status200_InstanceTrace(
                from_dto(dto),
            )),
            None => Ok(apis::traces::GetTraceResponse::Status404_NotFound(
                "no such trace".to_string(),
            )),
        }
    }

    async fn get_trace_otel(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetTraceOtelPathParams,
    ) -> Result<apis::traces::GetTraceOtelResponse, ()> {
        match nano_server_console::trace_otel(self, &path_params.key) {
            Some(v) => Ok(apis::traces::GetTraceOtelResponse::Status200_OpaqueOTLP(
                from_val(v),
            )),
            None => Ok(apis::traces::GetTraceOtelResponse::Status404_NotFound(
                "no such trace".to_string(),
            )),
        }
    }

    async fn list_traces(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::ListTracesQueryParams,
    ) -> Result<apis::traces::ListTracesResponse, ()> {
        let limit = query_params.limit.map(|l| l as usize).unwrap_or(100);
        let dtos = nano_server_console::traces(self, limit);
        Ok(apis::traces::ListTracesResponse::Status200_TraceSummaries(
            from_dto(dtos),
        ))
    }

    async fn get_trace_config(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::traces::GetTraceConfigResponse, ()> {
        Ok(
            apis::traces::GetTraceConfigResponse::Status200_TraceConfiguration(from_dto(
                nano_server_console::trace_config(self),
            )),
        )
    }

    async fn set_trace_config(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::TraceConfigUpdate,
    ) -> Result<apis::traces::SetTraceConfigResponse, ()> {
        let variables = flatten_nullable(&body.capture_variables);
        let stimuli = flatten_nullable(&body.capture_stimuli);
        let dto = nano_server_console::set_trace_config(self, variables, stimuli);
        Ok(
            apis::traces::SetTraceConfigResponse::Status200_UpdatedTraceConfiguration(from_dto(
                dto,
            )),
        )
    }
}

// --- models ---------------------------------------------------------------

#[async_trait]
impl apis::models::Models for ServerImpl {
    async fn create_model(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::CreateModelRequest,
    ) -> Result<apis::models::CreateModelResponse, ()> {
        match nano_server_console::model_create(self, body.name.clone(), body.xml.clone()) {
            Ok(v) => Ok(apis::models::CreateModelResponse::Status201_ModelCreated(
                from_val(v),
            )),
            Err((code, msg)) if code == http::StatusCode::CONFLICT => Ok(
                apis::models::CreateModelResponse::Status409_AlreadyExists(msg),
            ),
            Err((_, msg)) => Ok(apis::models::CreateModelResponse::Status400_InvalidRequest(
                msg,
            )),
        }
    }

    async fn delete_model(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::DeleteModelPathParams,
    ) -> Result<apis::models::DeleteModelResponse, ()> {
        match nano_server_console::model_delete(&path_params.name) {
            Ok(_) => Ok(apis::models::DeleteModelResponse::Status204_Deleted),
            Err((_, msg)) => Ok(apis::models::DeleteModelResponse::Status404_NotFound(msg)),
        }
    }

    async fn get_model(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetModelPathParams,
    ) -> Result<apis::models::GetModelResponse, ()> {
        match nano_server_console::model_get(self, &path_params.name) {
            Ok(v) => Ok(apis::models::GetModelResponse::Status200_Model(from_val(v))),
            Err((_, msg)) => Ok(apis::models::GetModelResponse::Status404_NotFound(msg)),
        }
    }

    async fn list_models(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::models::ListModelsResponse, ()> {
        // Only 200 is declared; on a workspace error fall back to empty.
        let v = nano_server_console::models(self).unwrap_or_else(|_| serde_json::json!([]));
        Ok(apis::models::ListModelsResponse::Status200_ModelSummaries(
            from_val(v),
        ))
    }

    async fn save_model(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::SaveModelPathParams,
        body: &String,
    ) -> Result<apis::models::SaveModelResponse, ()> {
        match nano_server_console::model_save(self, &path_params.name, body.clone()) {
            Ok(v) => Ok(apis::models::SaveModelResponse::Status200_SavedModel(
                from_val(v),
            )),
            Err((_, msg)) => Ok(apis::models::SaveModelResponse::Status400_InvalidRequest(
                msg,
            )),
        }
    }
}

// --- lib ------------------------------------------------------------------

#[async_trait]
impl apis::lib::Lib for ServerImpl {
    async fn create_lib_file(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::CreateFileRequest,
    ) -> Result<apis::lib::CreateLibFileResponse, ()> {
        match nano_server_console::lib_file_create(&body.path) {
            Ok(_) => Ok(apis::lib::CreateLibFileResponse::Status201_Created),
            Err((code, msg)) if code == http::StatusCode::CONFLICT => Ok(
                apis::lib::CreateLibFileResponse::Status409_AlreadyExists(msg),
            ),
            Err((_, msg)) => Ok(apis::lib::CreateLibFileResponse::Status400_InvalidRequest(
                msg,
            )),
        }
    }

    async fn delete_lib_file(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::DeleteLibFileQueryParams,
    ) -> Result<apis::lib::DeleteLibFileResponse, ()> {
        match nano_server_console::lib_file_delete(&query_params.path) {
            Ok(_) => Ok(apis::lib::DeleteLibFileResponse::Status204_Deleted),
            Err((_, msg)) => Ok(apis::lib::DeleteLibFileResponse::Status400_InvalidRequest(
                msg,
            )),
        }
    }

    async fn get_lib_file(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::GetLibFileQueryParams,
    ) -> Result<apis::lib::GetLibFileResponse, ()> {
        match nano_server_console::lib_file_get(&query_params.path) {
            Ok(contents) => Ok(apis::lib::GetLibFileResponse::Status200_FileContents(
                contents,
            )),
            Err((code, msg)) if code == http::StatusCode::NOT_FOUND => {
                Ok(apis::lib::GetLibFileResponse::Status404_NotFound(msg))
            }
            Err((_, msg)) => Ok(apis::lib::GetLibFileResponse::Status400_InvalidRequest(msg)),
        }
    }

    async fn list_lib_files(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::lib::ListLibFilesResponse, ()> {
        // Only 200 is declared; on error fall back to empty.
        let v =
            nano_server_console::lib_list().unwrap_or_else(|_| serde_json::json!({ "files": [] }));
        Ok(apis::lib::ListLibFilesResponse::Status200_LibraryFilePaths(
            from_val(v),
        ))
    }

    async fn save_lib_file(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        query_params: &models::SaveLibFileQueryParams,
        body: &String,
    ) -> Result<apis::lib::SaveLibFileResponse, ()> {
        match nano_server_console::lib_file_save(&query_params.path, body) {
            Ok(_) => Ok(apis::lib::SaveLibFileResponse::Status204_Saved),
            Err((_, msg)) => Ok(apis::lib::SaveLibFileResponse::Status400_InvalidRequest(
                msg,
            )),
        }
    }
}

// --- workers --------------------------------------------------------------

#[async_trait]
impl apis::workers::Workers for ServerImpl {
    async fn create_worker(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::CreateWorkerRequest,
    ) -> Result<apis::workers::CreateWorkerResponse, ()> {
        let job_type = flatten_nullable(&body.job_type);
        match nano_server_console::worker_create(body.name.clone(), job_type).await {
            Ok(v) => Ok(apis::workers::CreateWorkerResponse::Status201_WorkerCreated(from_val(v))),
            Err((code, msg)) if code == http::StatusCode::CONFLICT => {
                Ok(apis::workers::CreateWorkerResponse::Status409_AlreadyExists(msg))
            }
            Err((_, msg)) => Ok(apis::workers::CreateWorkerResponse::Status400_InvalidRequest(msg)),
        }
    }

    async fn create_worker_file(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::CreateWorkerFilePathParams,
        body: &models::CreateFileRequest,
    ) -> Result<apis::workers::CreateWorkerFileResponse, ()> {
        match nano_server_console::worker_file_create(&path_params.name, &body.path) {
            Ok(_) => Ok(apis::workers::CreateWorkerFileResponse::Status201_Created),
            Err((code, msg)) if code == http::StatusCode::CONFLICT => {
                Ok(apis::workers::CreateWorkerFileResponse::Status409_AlreadyExists(msg))
            }
            Err((code, msg)) if code == http::StatusCode::NOT_FOUND => Ok(
                apis::workers::CreateWorkerFileResponse::Status404_NotFound(msg),
            ),
            Err((_, msg)) => {
                Ok(apis::workers::CreateWorkerFileResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn delete_worker(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::DeleteWorkerPathParams,
    ) -> Result<apis::workers::DeleteWorkerResponse, ()> {
        match nano_server_console::worker_delete(&path_params.name).await {
            Ok(_) => Ok(apis::workers::DeleteWorkerResponse::Status204_Deleted),
            Err((_, msg)) => Ok(apis::workers::DeleteWorkerResponse::Status404_NotFound(msg)),
        }
    }

    async fn delete_worker_file(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::DeleteWorkerFilePathParams,
        query_params: &models::DeleteWorkerFileQueryParams,
    ) -> Result<apis::workers::DeleteWorkerFileResponse, ()> {
        match nano_server_console::worker_file_delete(&path_params.name, &query_params.path) {
            Ok(_) => Ok(apis::workers::DeleteWorkerFileResponse::Status204_Deleted),
            Err((_, msg)) => {
                Ok(apis::workers::DeleteWorkerFileResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn get_worker(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetWorkerPathParams,
    ) -> Result<apis::workers::GetWorkerResponse, ()> {
        match nano_server_console::worker_get(&path_params.name).await {
            Ok(v) => Ok(apis::workers::GetWorkerResponse::Status200_WorkerSummary(
                from_val(v),
            )),
            Err((_, msg)) => Ok(apis::workers::GetWorkerResponse::Status404_NotFound(msg)),
        }
    }

    async fn get_worker_file(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetWorkerFilePathParams,
        query_params: &models::GetWorkerFileQueryParams,
    ) -> Result<apis::workers::GetWorkerFileResponse, ()> {
        match nano_server_console::worker_file_get(&path_params.name, &query_params.path) {
            Ok(contents) => {
                Ok(apis::workers::GetWorkerFileResponse::Status200_FileContents(contents))
            }
            Err((code, msg)) if code == http::StatusCode::NOT_FOUND => Ok(
                apis::workers::GetWorkerFileResponse::Status404_NotFound(msg),
            ),
            Err((_, msg)) => {
                Ok(apis::workers::GetWorkerFileResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn get_worker_sdk(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::workers::GetWorkerSdkResponse, ()> {
        Ok(
            apis::workers::GetWorkerSdkResponse::Status200_WorkerSDKSource(
                nano_server_console::worker_sdk_source(),
            ),
        )
    }

    async fn list_workers(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::workers::ListWorkersResponse, ()> {
        // Only 200 is declared; on a workspace error fall back to empty.
        let v = nano_server_console::workers_list()
            .await
            .unwrap_or_else(|_| serde_json::json!({ "workers": [], "nodeAvailable": false }));
        Ok(
            apis::workers::ListWorkersResponse::Status200_WorkersPlusRuntimeAvailability(from_val(
                v,
            )),
        )
    }

    async fn save_worker_file(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::SaveWorkerFilePathParams,
        query_params: &models::SaveWorkerFileQueryParams,
        body: &String,
    ) -> Result<apis::workers::SaveWorkerFileResponse, ()> {
        match nano_server_console::worker_file_save(&path_params.name, &query_params.path, body) {
            Ok(_) => Ok(apis::workers::SaveWorkerFileResponse::Status204_Saved),
            Err((_, msg)) => {
                Ok(apis::workers::SaveWorkerFileResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn start_worker(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::StartWorkerPathParams,
    ) -> Result<apis::workers::StartWorkerResponse, ()> {
        match nano_server_console::worker_start(&path_params.name).await {
            Ok(v) => {
                Ok(apis::workers::StartWorkerResponse::Status200_WorkerRuntimeState(from_val(v)))
            }
            Err((_, msg)) => Ok(apis::workers::StartWorkerResponse::Status404_NotFound(msg)),
        }
    }

    async fn stop_worker(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::StopWorkerPathParams,
    ) -> Result<apis::workers::StopWorkerResponse, ()> {
        match nano_server_console::worker_stop(&path_params.name).await {
            Ok(v) => {
                Ok(apis::workers::StopWorkerResponse::Status200_WorkerRuntimeState(from_val(v)))
            }
            Err((_, msg)) => Ok(apis::workers::StopWorkerResponse::Status404_NotFound(msg)),
        }
    }
}

// --- projects -------------------------------------------------------------

#[async_trait]
impl apis::projects::Projects for ServerImpl {
    async fn compile_project(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::CompileProjectPathParams,
        body: &models::CompileRequest,
    ) -> Result<apis::projects::CompileProjectResponse, ()> {
        let targets = body.targets.clone().unwrap_or_default();
        match nano_server_console::project_compile(&path_params.name, targets) {
            Ok(v) => Ok(
                apis::projects::CompileProjectResponse::Status200_WhetherACompileWasStarted(
                    from_val(v),
                ),
            ),
            Err((_, msg)) => Ok(apis::projects::CompileProjectResponse::Status404_NotFound(
                msg,
            )),
        }
    }

    async fn create_project(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::CreateProjectRequest,
    ) -> Result<apis::projects::CreateProjectResponse, ()> {
        let description = body.description.clone().unwrap_or_default();
        let template = flatten_nullable(&body.template).unwrap_or_else(|| "starter".to_string());
        let options = flatten_nullable(&body.options).unwrap_or_default();
        match nano_server_console::project_create(&body.name, &description, &template, &options) {
            Ok(v) => {
                // Code-first projects (ADR 0048): generate the initial laid-out
                // `resources/processes/*.bpmn` from the scaffolded `workflows/*.ts`
                // so a brand-new project opens with a rendered model. It needs a
                // Node round-trip (npm fetch); both paths below are best-effort and
                // only log on failure — they never fail the create. How they run
                // differs per template: the `workflow-starter` path is fire-and-
                // forget (spawned, so the create response isn't blocked on the Node
                // round-trip), while the pack-template path awaits (see below).
                //
                // Both post-create refresh paths key off the created config's
                // *slug* (`v["name"]`), never `body.name`: a display name like
                // "Home Heating" is scaffolded on disk under its slug
                // ("home-heating"), and `project_dir`/`generate_models` reject the
                // spaced display name with "invalid project name" — so using
                // `body.name` here would silently skip the regen for spaced names.
                let created_slug = v.get("name").and_then(|n| n.as_str()).map(str::to_string);
                if template == "workflow-starter" {
                    if let Some(project) = created_slug {
                        tokio::spawn(async move {
                            nano_server_console::regenerate_workflow_models(&project).await;
                        });
                    }
                } else if let Some(project) = created_slug {
                    // Post-create refresh (#1036): a pack-template / Urban app
                    // ships neither `node_modules/` nor the derived
                    // `nano-generated/` facade, so without this its first Run's
                    // OpenAPI request 500s with "delegate failed to load" until
                    // `npm i && urban gen` are run by hand. Run the *same* refresh
                    // the update path uses (`finalize_after_update`) so the first
                    // run is instant. Await it (mirroring the update handler) so
                    // the app is ready before the response, and use the created
                    // config's slug (not the display name). Best-effort: it guards
                    // deps/gen internally, so a non-Urban builtin starter is a
                    // cheap no-op, and a flaky install/gen only logs a warning —
                    // it never fails the create the maker already succeeded at.
                    let outcome = nano_server_console::projects::finalize_after_update(
                        &project,
                        nano_server_console::projects::DepsRefresh::Auto,
                    )
                    .await;
                    if let Some(error) = &outcome.error {
                        tracing::warn!(project = %project, error = %error, "post-create dependency install failed");
                    }
                    for warning in &outcome.warnings {
                        tracing::warn!(project = %project, warning = %warning, "post-create refresh");
                    }
                }
                Ok(apis::projects::CreateProjectResponse::Status201_ProjectCreated(from_val(v)))
            }
            Err((code, msg)) if code == http::StatusCode::CONFLICT => {
                Ok(apis::projects::CreateProjectResponse::Status409_AlreadyExists(msg))
            }
            Err((_, msg)) => {
                Ok(apis::projects::CreateProjectResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn import_project(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        body: &models::ImportProjectRequest,
    ) -> Result<apis::projects::ImportProjectResponse, ()> {
        let name = body.name.trim().to_string();
        let path = body.path.trim().to_string();
        let out = tokio::task::spawn_blocking(move || {
            nano_server_console::projects::import_project_ref(&name, &path)
        })
        .await
        .unwrap_or_else(|e| Err(format!("import task panicked: {e}")));
        match out {
            Ok(r) => Ok(
                apis::projects::ImportProjectResponse::Status200_ProjectReferenceRegistered(
                    from_dto(r),
                ),
            ),
            // The only 409 `import_project_ref` produces is the workspace-name
            // conflict, whose message starts with this exact phrase — match it
            // precisely so an unrelated error can't be misclassified as 409.
            Err(e) if e.starts_with("a workspace project named") => {
                Ok(apis::projects::ImportProjectResponse::Status409_AlreadyExists(e))
            }
            Err(e) => Ok(apis::projects::ImportProjectResponse::Status400_InvalidRequest(e)),
        }
    }

    async fn create_project_path(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::CreateProjectPathPathParams,
        body: &models::CreateProjectPathRequest,
    ) -> Result<apis::projects::CreateProjectPathResponse, ()> {
        let dir = body.dir.unwrap_or(false);
        match nano_server_console::project_path_create(&path_params.name, &body.path, dir) {
            Ok(_) => Ok(apis::projects::CreateProjectPathResponse::Status201_Created),
            Err((code, msg)) if code == http::StatusCode::CONFLICT => {
                Ok(apis::projects::CreateProjectPathResponse::Status409_AlreadyExists(msg))
            }
            Err((code, msg)) if code == http::StatusCode::FORBIDDEN => {
                Ok(apis::projects::CreateProjectPathResponse::Status403_Forbidden(msg))
            }
            Err((_, msg)) => {
                Ok(apis::projects::CreateProjectPathResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn delete_project(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::DeleteProjectPathParams,
    ) -> Result<apis::projects::DeleteProjectResponse, ()> {
        match nano_server_console::project_delete(&path_params.name).await {
            Ok(_) => Ok(apis::projects::DeleteProjectResponse::Status204_Deleted),
            Err((_, msg)) => Ok(apis::projects::DeleteProjectResponse::Status404_NotFound(
                msg,
            )),
        }
    }

    async fn delete_project_path(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::DeleteProjectPathPathParams,
        query_params: &models::DeleteProjectPathQueryParams,
    ) -> Result<apis::projects::DeleteProjectPathResponse, ()> {
        match nano_server_console::project_path_delete(&path_params.name, &query_params.path) {
            Ok(_) => Ok(apis::projects::DeleteProjectPathResponse::Status204_Deleted),
            Err((code, msg)) if code == http::StatusCode::FORBIDDEN => {
                Ok(apis::projects::DeleteProjectPathResponse::Status403_Forbidden(msg))
            }
            Err((_, msg)) => {
                Ok(apis::projects::DeleteProjectPathResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn get_project(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetProjectPathParams,
    ) -> Result<apis::projects::GetProjectResponse, ()> {
        match nano_server_console::project_detail(&path_params.name).await {
            Ok(mut v) => {
                fix_run_status(&mut v);
                Ok(apis::projects::GetProjectResponse::Status200_ProjectDetail(
                    from_val(v),
                ))
            }
            Err((_, msg)) => Ok(apis::projects::GetProjectResponse::Status404_NotFound(msg)),
        }
    }

    async fn get_project_config(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetProjectConfigPathParams,
    ) -> Result<apis::projects::GetProjectConfigResponse, ()> {
        match nano_server_console::project_config_get(&path_params.name) {
            Ok(v) => {
                Ok(apis::projects::GetProjectConfigResponse::Status200_ProjectConfig(from_val(v)))
            }
            Err((_, msg)) => Ok(apis::projects::GetProjectConfigResponse::Status404_NotFound(msg)),
        }
    }

    async fn get_run_configs(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetRunConfigsPathParams,
    ) -> Result<apis::projects::GetRunConfigsResponse, ()> {
        match nano_server_console::project_run_configs_list(&path_params.name) {
            Ok(v) => Ok(
                apis::projects::GetRunConfigsResponse::Status200_RunConfigurationsPlusTheActiveId(
                    from_val(v),
                ),
            ),
            Err((_, msg)) => Ok(apis::projects::GetRunConfigsResponse::Status404_NotFound(
                msg,
            )),
        }
    }

    async fn list_project_files(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::ListProjectFilesPathParams,
    ) -> Result<apis::projects::ListProjectFilesResponse, ()> {
        match nano_server_console::project_files(&path_params.name) {
            Ok(v) => Ok(apis::projects::ListProjectFilesResponse::Status200_FileTree(from_val(v))),
            Err((_, msg)) => Ok(apis::projects::ListProjectFilesResponse::Status404_NotFound(msg)),
        }
    }

    async fn list_projects(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
    ) -> Result<apis::projects::ListProjectsResponse, ()> {
        // Only 200 is declared; on error fall back to empty.
        let mut v = nano_server_console::projects_list()
            .await
            .unwrap_or_else(|_| list_projects_fallback());
        fix_run_status(&mut v);
        Ok(
            apis::projects::ListProjectsResponse::Status200_ProjectsPlusRuntimeAvailability(
                from_val(v),
            ),
        )
    }

    async fn rename_project(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::RenameProjectPathParams,
        body: &models::RenameProjectRequest,
    ) -> Result<apis::projects::RenameProjectResponse, ()> {
        match nano_server_console::project_rename(&path_params.name, &body.new_name).await {
            Ok(v) => Ok(
                apis::projects::RenameProjectResponse::Status200_UpdatedProjectConfig(from_val(v)),
            ),
            Err((code, msg)) if code == http::StatusCode::CONFLICT => {
                Ok(apis::projects::RenameProjectResponse::Status409_AlreadyExists(msg))
            }
            Err((_, msg)) => {
                Ok(apis::projects::RenameProjectResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn update_project_from_template(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::UpdateProjectFromTemplatePathParams,
        body: &Option<models::UpdateFromTemplateRequest>,
    ) -> Result<apis::projects::UpdateProjectFromTemplateResponse, ()> {
        use apis::projects::UpdateProjectFromTemplateResponse as R;
        let name = path_params.name.clone();
        let apply = body.as_ref().and_then(|b| b.apply).unwrap_or(false);
        let version = body.as_ref().and_then(|b| b.version.clone());
        // Conflict resolution: specific take-upstream paths and/or a bulk
        // "take theirs" for every conflict. `resolveConflicts: mine` is the
        // default (keep local) and needs no explicit handling.
        let resolution = nano_server_console::projects::ConflictResolution {
            take_theirs: body
                .as_ref()
                .and_then(|b| b.take_theirs.clone())
                .unwrap_or_default()
                .into_iter()
                .collect(),
            all_theirs: body
                .as_ref()
                .and_then(|b| b.resolve_conflicts.as_deref())
                .map(|r| r.eq_ignore_ascii_case("theirs"))
                .unwrap_or(false),
        };
        // npm pack + filesystem work — keep it off the async runtime.
        let update_name = name.clone();
        let res = tokio::task::spawn_blocking(move || {
            nano_server_console::projects::update_from_template(
                &update_name,
                apply,
                version.as_deref(),
                &resolution,
            )
        })
        .await;
        match res {
            Ok(Ok(mut plan)) => {
                // On a clean apply, refresh the project (npm install + `urban gen`)
                // so it runs without the maker manually re-installing deps and
                // regenerating artifacts after a pack update. A failed install
                // is reported as `postUpdate.ok: false` + `error` (the files are
                // written but the app cannot boot, #4427); a failed gen is a
                // warning.
                if apply && plan.applied && plan.conflicts.is_empty() {
                    plan.post_update = Some(
                        nano_server_console::projects::finalize_after_update(
                            &name,
                            plan.deps_refresh(),
                        )
                        .await,
                    );
                }
                #[allow(
                    clippy::expect_used,
                    reason = "infallible by construction: the overlay plan is a \
serde-derived struct that always serializes to Value"
                )]
                let v = serde_json::to_value(plan).expect("update plan serializes");
                Ok(R::Status200_TheOverlayPlan(from_val(v)))
            }
            Ok(Err(msg)) if msg == "not found" => Ok(R::Status404_NotFound(msg)),
            Ok(Err(msg)) => Ok(R::Status400_InvalidRequest(msg)),
            // A JoinError means the blocking update task itself panicked/was
            // cancelled — not a client error. Keep the 400 (no 5xx variant on
            // this op) but make the message name the failure mode explicitly so
            // operators can triage it, mirroring the `import task panicked`
            // convention on the import handler above.
            Err(e) => Ok(R::Status400_InvalidRequest(format!(
                "update task panicked: {e}"
            ))),
        }
    }

    async fn run_project(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::RunProjectPathParams,
    ) -> Result<apis::projects::RunProjectResponse, ()> {
        match nano_server_console::project_run(&path_params.name).await {
            Ok(mut v) => {
                fix_run_status(&mut v);
                Ok(apis::projects::RunProjectResponse::Status200_RunState(
                    from_val(v),
                ))
            }
            Err((_, msg)) => Ok(apis::projects::RunProjectResponse::Status404_NotFound(msg)),
        }
    }

    async fn save_project_config(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::SaveProjectConfigPathParams,
        body: &models::ProjectConfig,
    ) -> Result<apis::projects::SaveProjectConfigResponse, ()> {
        #[allow(
            clippy::expect_used,
            reason = "infallible by construction: the request body is a \
serde-derived struct that always serializes to Value"
        )]
        let cfg: nano_server_console::projects::ProjectConfig =
            from_val(serde_json::to_value(body).expect("config serializes"));
        match nano_server_console::project_config_put(&path_params.name, cfg) {
            Ok(v) => Ok(
                apis::projects::SaveProjectConfigResponse::Status200_SavedProjectConfig(from_val(
                    v,
                )),
            ),
            // A stale redacted placeholder (#3085) is a conflict, not a bad request.
            Err((code, msg)) if code == http::StatusCode::CONFLICT => {
                Ok(apis::projects::SaveProjectConfigResponse::Status409_AlreadyExists(msg))
            }
            Err((_, msg)) => {
                Ok(apis::projects::SaveProjectConfigResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn save_project_file(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::SaveProjectFilePathParams,
        query_params: &models::SaveProjectFileQueryParams,
        body: &String,
    ) -> Result<apis::projects::SaveProjectFileResponse, ()> {
        match nano_server_console::project_file_save(&path_params.name, &query_params.path, body) {
            Ok(_) => {
                // Regenerate the typed SDK when a process model is saved: the
                // model is the source of truth for worker/message I/O + custom
                // headers (ADR 0033 §3), so a saved `.bpmn` must re-derive
                // `worker-io.d.ts` et al. or the generated types drift from the
                // model. Best-effort — the save already succeeded and the types
                // are an authoring-time contract only (mirrors the DDL/migrate
                // regen triggers on the data path).
                if nano_server_console::is_model_resource(&path_params.name, &query_params.path) {
                    nano_server_console::regenerate_domain_types(&path_params.name).await;
                } else if nano_server_console::is_workflow_source(&query_params.path) {
                    // Code-first inverse (ADR 0048): a `workflows/*.ts` save
                    // (re)generates the laid-out `resources/processes/*.bpmn` the
                    // SDK derives, then refreshes the types from them. Fire-and-
                    // forget — it needs a Node round-trip (npm fetch + auto-layout)
                    // we must not block the save response on; best-effort.
                    let project = path_params.name.clone();
                    tokio::spawn(async move {
                        nano_server_console::regenerate_workflow_models(&project).await;
                    });
                }
                Ok(apis::projects::SaveProjectFileResponse::Status204_Saved)
            }
            Err((code, msg)) if code == http::StatusCode::FORBIDDEN => {
                Ok(apis::projects::SaveProjectFileResponse::Status403_Forbidden(msg))
            }
            Err((_, msg)) => {
                Ok(apis::projects::SaveProjectFileResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn set_active_run_config(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::SetActiveRunConfigPathParams,
        body: &models::ActiveRunConfigRequest,
    ) -> Result<apis::projects::SetActiveRunConfigResponse, ()> {
        let id = flatten_nullable(&body.id);
        match nano_server_console::project_active_run_config_put(&path_params.name, id) {
            Ok(v) => {
                Ok(apis::projects::SetActiveRunConfigResponse::Status200_TheActiveRun(from_val(v)))
            }
            Err((code, msg)) if code == http::StatusCode::NOT_FOUND => {
                Ok(apis::projects::SetActiveRunConfigResponse::Status404_NotFound(msg))
            }
            Err((_, msg)) => {
                Ok(apis::projects::SetActiveRunConfigResponse::Status400_InvalidRequest(msg))
            }
        }
    }

    async fn stop_project(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::StopProjectPathParams,
    ) -> Result<apis::projects::StopProjectResponse, ()> {
        match nano_server_console::project_stop(&path_params.name).await {
            Ok(mut v) => {
                fix_run_status(&mut v);
                Ok(apis::projects::StopProjectResponse::Status200_RunState(
                    from_val(v),
                ))
            }
            Err((_, msg)) => Ok(apis::projects::StopProjectResponse::Status404_NotFound(msg)),
        }
    }
}

// --- data (datasources / DB Manager, ADR 0024) ----------------------------

/// Map a datasource `ApiResult` error to a data response's collapsed status set
/// (only 400/404 exist on these operations): `NOT_FOUND` → 404, everything else
/// (bad SQL/unknown source → 400; no-runtime → 503; gateway → 500) → 400.
macro_rules! data_ok_or {
    ($res:expr, $ok:path, $bad:path, $nf:path) => {
        match $res {
            Ok(v) => Ok($ok(from_val(v))),
            Err((code, msg)) if code == http::StatusCode::NOT_FOUND => Ok($nf(msg)),
            Err((_, msg)) => Ok($bad(msg)),
        }
    };
}

/// [`data_ok_or!`] for the datasource-gateway operations, which additionally
/// declare `503` + `Retry-After`: gateway back-pressure
/// ([`nano_server_console::data_busy_retry_after`]) → 503 (#1837); the rest
/// collapse exactly as in [`data_ok_or!`].
/// `$busy` is the bare variant name of the caller's `R` response enum (a
/// struct variant can't be built from a `path` fragment).
macro_rules! data_gateway_ok_or {
    ($res:expr, $ok:path, $bad:path, $nf:path, $busy:ident) => {
        match $res {
            Ok(v) => Ok($ok(from_val(v))),
            Err(e) => match nano_server_console::data_busy_retry_after(&e) {
                Some(secs) => Ok(R::$busy {
                    body: e.1,
                    retry_after: Some(secs),
                }),
                None if e.0 == http::StatusCode::NOT_FOUND => Ok($nf(e.1)),
                None => Ok($bad(e.1)),
            },
        }
    };
}

#[async_trait]
impl apis::data::Data for ServerImpl {
    async fn get_data_sources(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetDataSourcesPathParams,
    ) -> Result<apis::data::GetDataSourcesResponse, ()> {
        use apis::data::GetDataSourcesResponse as R;
        data_gateway_ok_or!(
            nano_server_console::project_data_sources(&path_params.name).await,
            R::Status200_DatasourcesPlusTheDefaultSourceName,
            R::Status400_InvalidRequest,
            R::Status404_NotFound,
            Status503_TheDatasourceGatewayIsSaturated
        )
    }

    async fn get_data_schema(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetDataSchemaPathParams,
    ) -> Result<apis::data::GetDataSchemaResponse, ()> {
        use apis::data::GetDataSchemaResponse as R;
        data_gateway_ok_or!(
            nano_server_console::project_data_schema(&path_params.name, &path_params.source).await,
            R::Status200_DatasourceSchema,
            R::Status400_InvalidRequest,
            R::Status404_NotFound,
            Status503_TheDatasourceGatewayIsSaturated
        )
    }

    async fn query_data(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::QueryDataPathParams,
        body: &models::DataQueryRequest,
    ) -> Result<apis::data::QueryDataResponse, ()> {
        use apis::data::QueryDataResponse as R;
        let params = body
            .params
            .as_ref()
            .map(|ps| ps.iter().map(|o| o.0.clone()).collect())
            .unwrap_or_default();
        data_gateway_ok_or!(
            nano_server_console::project_data_query(
                &path_params.name,
                &path_params.source,
                &body.sql,
                params
            )
            .await,
            R::Status200_QueryResult,
            R::Status400_InvalidRequest,
            R::Status404_NotFound,
            Status503_TheDatasourceGatewayIsSaturated
        )
    }

    async fn exec_data(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::ExecDataPathParams,
        body: &models::DataQueryRequest,
    ) -> Result<apis::data::ExecDataResponse, ()> {
        use apis::data::ExecDataResponse as R;
        let params = body
            .params
            .as_ref()
            .map(|ps| ps.iter().map(|o| o.0.clone()).collect())
            .unwrap_or_default();
        data_gateway_ok_or!(
            nano_server_console::project_data_exec(
                &path_params.name,
                &path_params.source,
                &body.sql,
                params
            )
            .await,
            R::Status200_ExecResult,
            R::Status400_InvalidRequest,
            R::Status404_NotFound,
            Status503_TheDatasourceGatewayIsSaturated
        )
    }

    async fn exec_data_script(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::ExecDataScriptPathParams,
        body: &models::DataScriptRequest,
    ) -> Result<apis::data::ExecDataScriptResponse, ()> {
        use apis::data::ExecDataScriptResponse as R;
        data_gateway_ok_or!(
            nano_server_console::project_data_script(
                &path_params.name,
                &path_params.source,
                body.statements.clone(),
            )
            .await,
            R::Status200_ScriptResult,
            R::Status400_InvalidRequest,
            R::Status404_NotFound,
            Status503_TheDatasourceGatewayIsSaturated
        )
    }

    async fn get_data_migrations(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetDataMigrationsPathParams,
    ) -> Result<apis::data::GetDataMigrationsResponse, ()> {
        use apis::data::GetDataMigrationsResponse as R;
        data_gateway_ok_or!(
            nano_server_console::project_data_migrations(&path_params.name, &path_params.source)
                .await,
            R::Status200_MigrationStatus,
            R::Status400_InvalidRequest,
            R::Status404_NotFound,
            Status503_TheDatasourceGatewayIsSaturated
        )
    }

    async fn migrate_data(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::MigrateDataPathParams,
    ) -> Result<apis::data::MigrateDataResponse, ()> {
        use apis::data::MigrateDataResponse as R;
        data_gateway_ok_or!(
            nano_server_console::project_data_migrate(&path_params.name, &path_params.source).await,
            R::Status200_MigrationsApplied,
            R::Status400_InvalidRequest,
            R::Status404_NotFound,
            Status503_TheDatasourceGatewayIsSaturated
        )
    }

    async fn regenerate_domain_types(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::RegenerateDomainTypesPathParams,
    ) -> Result<apis::data::RegenerateDomainTypesResponse, ()> {
        use apis::data::RegenerateDomainTypesResponse as R;
        data_gateway_ok_or!(
            nano_server_console::project_data_domaintypes(&path_params.name, &path_params.source)
                .await,
            R::Status200_TheEmittedDomainTypes,
            R::Status400_InvalidRequest,
            R::Status404_NotFound,
            Status503_TheDatasourceGatewayIsSaturated
        )
    }

    async fn preview_domain_types(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::PreviewDomainTypesPathParams,
        body: &models::DomainTypesPreviewRequest,
    ) -> Result<apis::data::PreviewDomainTypesResponse, ()> {
        use apis::data::PreviewDomainTypesResponse as R;
        let shapes = serde_json::to_value(&body.shapes).unwrap_or(serde_json::Value::Null);
        // Preserve "meta omitted" as `None` (vs an explicit empty `meta: []`): an
        // omitted field lets `run_data_op` fall back to the saved-model `nano:meta`
        // scan, while `meta: []` explicitly previews an emptied in-editor list.
        let meta = body
            .meta
            .as_ref()
            .map(|m| serde_json::to_value(m).unwrap_or(serde_json::Value::Null));
        data_gateway_ok_or!(
            nano_server_console::project_data_preview_domaintypes(
                &path_params.name,
                &path_params.source,
                shapes,
                meta
            )
            .await,
            R::Status200_TheResolvedDomainTextAndPer,
            R::Status400_InvalidRequest,
            R::Status404_NotFound,
            Status503_TheDatasourceGatewayIsSaturated
        )
    }
}

#[async_trait]
impl apis::triggers::Triggers for ServerImpl {
    async fn add_trigger(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::AddTriggerPathParams,
        body: &models::AddTriggerRequest,
    ) -> Result<apis::triggers::AddTriggerResponse, ()> {
        use apis::triggers::AddTriggerResponse as R;
        let config: std::collections::BTreeMap<String, String> = flatten_nullable(&body.config)
            .map(|m| m.into_iter().collect())
            .unwrap_or_default();
        let connection = flatten_nullable(&body.connection);
        let action = serde_json::Value::Object(
            body.action
                .iter()
                .map(|(k, v)| (k.clone(), v.0.clone()))
                .collect(),
        );
        data_ok_or!(
            nano_server_console::project_trigger_add(
                &path_params.name,
                &body.id,
                &body.r_type,
                &config,
                connection.as_deref(),
                &action,
            )
            .await,
            R::Status200_TriggerAdded,
            R::Status400_InvalidRequest,
            R::Status404_NotFound
        )
    }

    async fn enqueue_trigger_event(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::EnqueueTriggerEventPathParams,
        body: &models::TriggerEnqueueRequest,
    ) -> Result<apis::triggers::EnqueueTriggerEventResponse, ()> {
        use apis::triggers::EnqueueTriggerEventResponse as R;
        let event_body = serde_json::Value::Object(
            body.body
                .iter()
                .map(|(k, v)| (k.clone(), v.0.clone()))
                .collect(),
        );
        let idem = flatten_nullable(&body.idempotency_key);
        data_ok_or!(
            nano_server_console::project_trigger_enqueue(
                &path_params.name,
                &body.trigger_id,
                idem,
                event_body
            )
            .await,
            R::Status200_EnqueueOutcome,
            R::Status400_InvalidRequest,
            R::Status404_NotFound
        )
    }

    async fn get_trigger_inbox(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetTriggerInboxPathParams,
    ) -> Result<apis::triggers::GetTriggerInboxResponse, ()> {
        use apis::triggers::GetTriggerInboxResponse as R;
        data_ok_or!(
            nano_server_console::project_trigger_inbox(&path_params.name).await,
            R::Status200_InboxStatus,
            R::Status400_InvalidRequest,
            R::Status404_NotFound
        )
    }

    async fn get_triggers(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetTriggersPathParams,
    ) -> Result<apis::triggers::GetTriggersResponse, ()> {
        use apis::triggers::GetTriggersResponse as R;
        data_ok_or!(
            nano_server_console::project_triggers(&path_params.name).await,
            R::Status200_Triggers,
            R::Status400_InvalidRequest,
            R::Status404_NotFound
        )
    }
}

#[async_trait]
impl apis::connectors::Connectors for ServerImpl {
    async fn add_connector(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::AddConnectorPathParams,
        body: &models::AddConnectorRequest,
    ) -> Result<apis::connectors::AddConnectorResponse, ()> {
        use apis::connectors::AddConnectorResponse as R;
        let config: std::collections::BTreeMap<String, String> = flatten_nullable(&body.config)
            .map(|m| m.into_iter().collect())
            .unwrap_or_default();
        let connection = flatten_nullable(&body.connection);
        data_ok_or!(
            nano_server_console::project_connector_add(
                &path_params.name,
                &body.r_type,
                connection.as_deref(),
                &config,
            ),
            R::Status200_ConnectorEnabled,
            R::Status400_InvalidRequest,
            R::Status404_NotFound
        )
    }

    async fn get_connectors(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        path_params: &models::GetConnectorsPathParams,
    ) -> Result<apis::connectors::GetConnectorsResponse, ()> {
        use apis::connectors::GetConnectorsResponse as R;
        data_ok_or!(
            nano_server_console::project_connectors(&path_params.name),
            R::Status200_Connectors,
            R::Status400_InvalidRequest,
            R::Status404_NotFound
        )
    }
}

// ---------------------------------------------------------------------------
// The console seam (ADR 0064 Phase 3, Option B).
//
// `nano-server-console` reaches this binary's `ServerImpl` exclusively through
// the object-safe `ConsoleServer` trait, so the god-object type never crosses
// the crate boundary. The console router receives an `Arc<dyn ConsoleServer>`.
// ---------------------------------------------------------------------------
#[async_trait]
impl nano_server_console::ConsoleServer for ServerImpl {
    fn store(&self) -> &std::sync::Arc<crate::readstore::ReadModel> {
        &self.store
    }

    fn change_signal(&self) -> &std::sync::Arc<crate::readstore::ReadModel> {
        // The reads cover every partition then (`voter_route`, #4808).
        self.voter_reads.as_ref().map_or(&self.store, |v| v.view())
    }

    fn archive_partitions(&self) -> Option<std::collections::BTreeSet<u64>> {
        use nano_server_storage::history_cold::ColdSource;
        // Only a partition's owner writes its segments to a directory, but a
        // read of the voter stores covers every partition.
        (self.local_reads && matches!(self.history_cold, ColdSource::Dir(_))).then(|| {
            (0..self.engine.topology().num_partitions)
                .filter(|p| self.engine.local_for_partition(*p).is_some())
                .collect()
        })
    }

    fn trace_store(&self) -> &nano_trace_store::TraceStore {
        self.trace_store.as_ref()
    }

    fn cluster_topology(&self) -> &crate::cluster::Topology {
        self.engine.topology()
    }

    fn sla_mode(&self) -> crate::backpressure::SlaMode {
        ServerImpl::sla_mode(self)
    }

    async fn switch_sla_mode(&self, mode: crate::backpressure::SlaMode) {
        ServerImpl::switch_sla_mode(self, mode).await
    }

    fn raft_enabled(&self) -> bool {
        crate::raft_enabled()
    }

    fn active_backlog(&self) -> i64 {
        ServerImpl::active_backlog(self)
    }

    fn recovery_counts(&self) -> crate::cluster::RecoveryCounts {
        crate::recovery_counts(self)
    }

    fn raft_partition_metrics(&self, partition: u64) -> Option<(Option<u32>, u64)> {
        use openraft::async_runtime::WatchReceiver as _;
        let part = self.raft_registry().get(partition)?;
        let term = part.raft.metrics().borrow_watched().current_term;
        Some((part.current_leader().map(|id| id as u32), term))
    }

    fn observer_replication_lag(&self, partition: u64, node: u32) -> Option<u64> {
        crate::observer_replication_lag(self, partition, node)
    }

    fn history_cold(&self) -> nano_server_storage::history_cold::ColdSource {
        self.history_cold.clone()
    }

    async fn instance_job_overlay(
        &self,
        partition: u64,
        keys: Vec<u64>,
    ) -> std::collections::HashMap<u64, nano_server_console::LiveJob> {
        let Some(handle) = self.engine_handle_for(partition) else {
            return std::collections::HashMap::new();
        };
        handle
            .with(move |journal| {
                let mut m = std::collections::HashMap::new();
                for k in keys {
                    if let Some(job) = journal.engine().job(k) {
                        m.insert(
                            k,
                            nano_server_console::LiveJob {
                                state: format!("{:?}", job.state),
                                worker: job.worker.clone(),
                                deadline_ms: job.deadline,
                                activated_at_ms: job.activated_at,
                            },
                        );
                    }
                }
                m
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #4434: the conflict explanations and the lockfile warning flag survive
    /// the generated wire model, which drops fields the spec does not declare.
    #[test]
    fn update_plan_conflict_details_round_trip_through_the_wire_model() {
        use nano_server_console::projects::{ConflictDetail, ConflictReason, UpdatePlan};
        let reasons = [
            (ConflictReason::Diverged, "diverged"),
            (ConflictReason::LockfileMismatch, "lockfile-mismatch"),
            (ConflictReason::Symlink, "symlink"),
            (ConflictReason::Unreadable, "unreadable"),
        ];
        let plan = UpdatePlan {
            lockfile_mismatch: true,
            conflict_details: reasons
                .iter()
                .map(|(reason, _)| ConflictDetail {
                    path: "f".into(),
                    reason: *reason,
                    message: "why".into(),
                    can_take_upstream: false,
                })
                .collect(),
            ..Default::default()
        };
        let sent = serde_json::to_value(&plan).unwrap();
        let wire: models::UpdatePlan = from_val(sent.clone());
        let wire = serde_json::to_value(wire).unwrap();
        assert_eq!(wire["lockfileMismatch"], true);
        assert_eq!(wire["conflictDetails"], sent["conflictDetails"]);
        for (i, (_, name)) in reasons.iter().enumerate() {
            assert_eq!(wire["conflictDetails"][i]["reason"], *name);
        }
    }

    /// #3085: serialises every test here that points the process-global
    /// `NANOBPMN_PROJECTS_DIR` at its own fixture, so in-process `cargo test`
    /// cannot race them. Held across the awaits; restores the prior value on
    /// drop.
    static PROJECTS_DIR_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    struct ProjectsDirGuard {
        prev: Option<std::ffi::OsString>,
        _lock: tokio::sync::MutexGuard<'static, ()>,
    }

    impl ProjectsDirGuard {
        async fn set(root: &std::path::Path) -> Self {
            let lock = PROJECTS_DIR_LOCK.lock().await;
            let prev = std::env::var_os("NANOBPMN_PROJECTS_DIR");
            // SAFETY: every env-mutating test in this module holds
            // PROJECTS_DIR_LOCK, so no sibling test mutates it concurrently.
            unsafe { std::env::set_var("NANOBPMN_PROJECTS_DIR", root) };
            Self { prev, _lock: lock }
        }
    }

    impl Drop for ProjectsDirGuard {
        fn drop(&mut self) {
            // SAFETY: still holding PROJECTS_DIR_LOCK (field dropped after this).
            unsafe {
                match self.prev.take() {
                    Some(v) => std::env::set_var("NANOBPMN_PROJECTS_DIR", v),
                    None => std::env::remove_var("NANOBPMN_PROJECTS_DIR"),
                }
            }
        }
    }

    /// #3085: the generic file API's config-file deny is a 403 on the wire
    /// for every mutating route (save, create, delete), not a 400.
    #[tokio::test]
    async fn file_api_config_denials_are_403_through_the_adapters() {
        let root = std::env::temp_dir().join(format!("nano-3085-403-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("p")).unwrap();
        std::fs::write(
            root.join("p").join("nanobpm.project.json"),
            "{\"name\":\"p\"}",
        )
        .unwrap();
        let _env = ProjectsDirGuard::set(&root).await;
        let srv = crate::build_server_in_memory(
            vec![crate::Journal::in_memory()],
            crate::cluster::Topology::single(1),
        );
        let host = Host::from(http::uri::Authority::from_static("localhost"));
        let jar = CookieJar::new();
        let rel = "nanobpm.project.json".to_string();
        let save = apis::projects::Projects::save_project_file(
            &srv,
            &Method::PUT,
            &host,
            &jar,
            &models::SaveProjectFilePathParams { name: "p".into() },
            &models::SaveProjectFileQueryParams { path: rel.clone() },
            &"{}".to_string(),
        )
        .await
        .unwrap();
        assert!(
            matches!(
                save,
                apis::projects::SaveProjectFileResponse::Status403_Forbidden(_)
            ),
            "save"
        );
        let create = apis::projects::Projects::create_project_path(
            &srv,
            &Method::POST,
            &host,
            &jar,
            &models::CreateProjectPathPathParams { name: "p".into() },
            &models::CreateProjectPathRequest {
                path: "NANOBPM.project.JSON".into(),
                dir: None,
            },
        )
        .await
        .unwrap();
        assert!(
            matches!(
                create,
                apis::projects::CreateProjectPathResponse::Status403_Forbidden(_)
            ),
            "create"
        );
        let delete = apis::projects::Projects::delete_project_path(
            &srv,
            &Method::DELETE,
            &host,
            &jar,
            &models::DeleteProjectPathPathParams { name: "p".into() },
            &models::DeleteProjectPathQueryParams { path: rel },
        )
        .await
        .unwrap();
        assert!(
            matches!(
                delete,
                apis::projects::DeleteProjectPathResponse::Status403_Forbidden(_)
            ),
            "delete"
        );
        assert!(root.join("p").join("nanobpm.project.json").is_file());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// #3085: a stale redacted env placeholder on the config PUT is a 409 on
    /// the wire, not a 400, and nothing is persisted.
    #[tokio::test]
    async fn stale_redacted_config_edit_is_409_through_the_adapter() {
        let root = std::env::temp_dir().join(format!("nano-3085-409-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("p")).unwrap();
        let stored = "{\"name\":\"p\",\"env\":{\"DB_URL\":\"postgres://u:pw@h/db\"}}";
        std::fs::write(root.join("p").join("nanobpm.project.json"), stored).unwrap();
        let _env = ProjectsDirGuard::set(&root).await;
        let srv = crate::build_server_in_memory(
            vec![crate::Journal::in_memory()],
            crate::cluster::Topology::single(1),
        );
        let host = Host::from(http::uri::Authority::from_static("localhost"));
        let jar = CookieJar::new();
        let cfg: nano_server_console::projects::ProjectConfig =
            serde_json::from_value(serde_json::json!({
                "name": "p",
                "env": { "DB_URL": "postgres://u:***@other/db" }
            }))
            .unwrap();
        let body: models::ProjectConfig =
            serde_json::from_value(serde_json::to_value(&cfg).unwrap()).unwrap();
        let resp = apis::projects::Projects::save_project_config(
            &srv,
            &Method::PUT,
            &host,
            &jar,
            &models::SaveProjectConfigPathParams { name: "p".into() },
            &body,
        )
        .await
        .unwrap();
        assert!(
            matches!(
                resp,
                apis::projects::SaveProjectConfigResponse::Status409_AlreadyExists(_)
            ),
            "stale edit must be 409"
        );
        let on_disk = std::fs::read_to_string(root.join("p").join("nanobpm.project.json")).unwrap();
        assert_eq!(on_disk, stored, "nothing persisted");
        let _ = std::fs::remove_dir_all(&root);
    }

    /// #1783 end to end through the generated console handlers: an instance
    /// that exists only in the history archive is served by get-by-key with
    /// `archived` set, and `include=archive` lists it with a complete notice;
    /// hot-only listing never touches the archive.
    #[tokio::test]
    async fn archived_instances_are_served_from_the_history_archive() {
        use nano_server_storage::history_archive::DirArchive;
        use nano_server_storage::history_cold::ColdSource;

        let dir = std::env::temp_dir().join(format!("nano-1783-e2e-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        // Minted on partition 1, which this node owns (its journal below), so
        // the instance's deletion state is known here; cold reads of a
        // partition whose deletion state is unknown are refused (#2717).
        let key: u64 = nanobpmn_engine_core::compose_key(1, 77);
        let line = serde_json::json!({
            "format": 1,
            "instanceKey": key,
            "tables": {
                "process_instances": [{
                    "key": key, "process_id": "order", "process_definition_id": "order",
                    "process_definition_key": "4", "version": 2, "state": 1,
                    "start_date_ms": 1_700_000_000_000u64, "has_incident": 0, "tags": "",
                    "business_id": "b-1", "parent_process_instance_key": null,
                    "parent_element_instance_key": null, "suspended_date_ms": null
                }],
                "variables": [{
                    "key": key + 1, "instance_key": key, "scope_key": key, "name": "orderId",
                    "value": "\"o-1\"", "process_definition_id": "order",
                    "process_definition_key": "4"
                }],
                "element_instances": [{
                    "element_instance_key": key + 2, "instance_key": key,
                    "process_definition_id": "order", "process_definition_key": "4",
                    "element_id": "review", "element_name": "Review PR",
                    "element_type": "SERVICE_TASK", "state": 1,
                    "start_date_ms": 1_700_000_000_500u64, "end_date_ms": 1_700_000_000_900u64,
                    "scope_key": key, "incident_key": null, "has_incident": 0,
                    "tenant_id": "<default>"
                }]
            }
        })
        .to_string();
        DirArchive::open(&dir, 1, 1 << 20)
            .unwrap()
            .append(&[line], 1_700_000_100_000)
            .unwrap();

        let mut srv = crate::build_server_in_memory(
            vec![crate::Journal::in_memory_partition(1)],
            crate::cluster::Topology::single(1),
        );
        let host = Host::from(http::uri::Authority::from_static("localhost"));
        let jar = CookieJar::new();
        let get = |srv: &ServerImpl| {
            let srv = srv.clone();
            let host = host.clone();
            let jar = jar.clone();
            async move {
                apis::instances::Instances::get_instance(
                    &srv,
                    &Method::GET,
                    &host,
                    &jar,
                    &models::GetInstancePathParams {
                        key: key.to_string(),
                    },
                )
                .await
                .unwrap()
            }
        };
        // No archive configured: today's 404.
        assert!(matches!(
            get(&srv).await,
            apis::instances::GetInstanceResponse::Status404_NotFound(_)
        ));

        srv.history_cold = ColdSource::Dir(dir.clone());
        match get(&srv).await {
            apis::instances::GetInstanceResponse::Status200_InstanceDetail(d) => {
                assert_eq!(d.instance.key, key.to_string());
                assert_eq!(d.instance.state, "Completed");
                let a = d.instance.archived.unwrap();
                assert!(a.segment.starts_with("history-p1-"));
                assert_eq!(a.archived_at.timestamp_millis(), 1_700_000_100_000);
                assert_eq!(d.variables[0].name, "orderId");
                // Archived runs still map variable scopes to elements (#4583).
                assert_eq!(d.element_instances_total, Some(1));
                let runs = d.element_instances.unwrap();
                assert_eq!(runs[0].key, (key + 2).to_string());
                assert_eq!(runs[0].element_id, "review");
                assert_eq!(runs[0].state, "Completed");
            }
            other => panic!("expected 200, got {other:?}"),
        }

        let list = |include: Option<&str>| {
            let srv = srv.clone();
            let host = host.clone();
            let jar = jar.clone();
            let include = include.map(str::to_string);
            async move {
                match apis::instances::Instances::list_instances(
                    &srv,
                    &Method::GET,
                    &host,
                    &jar,
                    &models::ListInstancesQueryParams {
                        page: None,
                        page_size: None,
                        state: None,
                        has_incident: None,
                        process_definition_id: None,
                        process_definition_version: None,
                        process_definition_key: None,
                        include,
                    },
                )
                .await
                .unwrap()
                {
                    apis::instances::ListInstancesResponse::Status200_OnePageOfProcessInstances(
                        p,
                    ) => p,
                    other => panic!("{other:?}"),
                }
            }
        };
        let hot = list(None).await;
        assert!(hot.items.is_empty());
        assert!(hot.archive.is_none());

        let fused = list(Some("archive")).await;
        assert_eq!(fused.total, 1);
        assert_eq!(fused.items[0].key, key.to_string());
        assert!(fused.items[0].archived.is_some());
        let notice = fused.archive.unwrap();
        assert!(notice.complete && notice.available && !notice.truncated);
        assert_eq!(notice.partitions[0].partition, 1);
        assert_eq!(notice.partitions[0].segments_scanned, 1);

        // Definition filters (#2874) apply to archived rows through the same
        // matcher as the hot side: never silently ignored on the cold side.
        let by_definition = |id: &str, version: Option<i32>, def_key: Option<&str>| {
            let srv = srv.clone();
            let host = host.clone();
            let jar = jar.clone();
            let id = id.to_string();
            let def_key = def_key.map(str::to_string);
            async move {
                match apis::instances::Instances::list_instances(
                    &srv,
                    &Method::GET,
                    &host,
                    &jar,
                    &models::ListInstancesQueryParams {
                        page: None,
                        page_size: None,
                        state: None,
                        has_incident: None,
                        process_definition_id: Some(id),
                        process_definition_version: version,
                        process_definition_key: def_key,
                        include: Some("archive".to_string()),
                    },
                )
                .await
                .unwrap()
                {
                    apis::instances::ListInstancesResponse::Status200_OnePageOfProcessInstances(
                        p,
                    ) => p.total,
                    other => panic!("{other:?}"),
                }
            }
        };
        assert_eq!(by_definition("order", None, None).await, 1);
        assert_eq!(by_definition("order", Some(2), None).await, 1);
        assert_eq!(by_definition("order", Some(2), Some("4")).await, 1);
        assert_eq!(by_definition("order", Some(1), None).await, 0);
        assert_eq!(by_definition("order", None, Some("5")).await, 0);
        assert_eq!(by_definition("invoice", None, None).await, 0);

        // An unreadable segment makes get-by-key undecidable: 503, not 404.
        let segment = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .find(|e| e.file_name().to_string_lossy().ends_with(".ndjson.gz"))
            .unwrap()
            .path();
        std::fs::remove_file(&segment).unwrap();
        match get(&srv).await {
            apis::instances::GetInstanceResponse::Status503_TheInstanceIsNotInTheHotReadModelAndTheHistoryArchiveCouldNotBeFullyRead(why) => {
                assert!(why.contains("unavailable"), "{why}");
            }
            other => panic!("expected 503, got {other:?}"),
        }

        // A degraded archive is reported, never presented as complete.
        std::fs::remove_dir_all(&dir).unwrap();
        let degraded = list(Some("archive")).await.archive.unwrap();
        assert!(!degraded.complete);
        assert!(!degraded.unavailable.is_empty());
    }

    /// #1783: history deleted (#1948) after it was archived stays deleted on
    /// every cold read path. The NDJSON archive is append-only, so the read
    /// model's instance-deletion tombstone hides it from get-by-key (404) and
    /// from `include=archive` (items and total).
    #[tokio::test]
    async fn deleted_history_is_not_served_from_the_history_archive() {
        use nano_server_storage::history_archive::DirArchive;
        use nano_server_storage::history_cold::ColdSource;

        let dir = std::env::temp_dir().join(format!("nano-1783-del-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let record = |key: u64| {
            serde_json::json!({
                "format": 1,
                "instanceKey": key,
                "tables": {"process_instances": [{
                    "key": key, "process_id": "order", "process_definition_id": "order",
                    "process_definition_key": "4", "version": 2, "state": 1,
                    "start_date_ms": 1_700_000_000_000u64, "has_incident": 0, "tags": "",
                    "business_id": null, "parent_process_instance_key": null,
                    "parent_element_instance_key": null, "suspended_date_ms": null
                }]}
            })
            .to_string()
        };
        let mut srv = crate::build_server_in_memory(
            vec![crate::Journal::in_memory()],
            crate::cluster::Topology::single(1),
        );
        let (pid, shard) = srv.store.shards().remove(0);
        let deleted: u64 = (pid << 52) | 77;
        let kept: u64 = (pid << 52) | 78;
        DirArchive::open(&dir, pid, 1 << 20)
            .unwrap()
            .append(&[record(deleted), record(kept)], 1_700_000_100_000)
            .unwrap();
        srv.history_cold = ColdSource::Dir(dir.clone());
        shard
            .export(&[
                &nanobpmn_engine_core::Event::ProcessInstanceHistoryDeleted {
                    instance_key: deleted,
                },
            ])
            .unwrap();

        let host = Host::from(http::uri::Authority::from_static("localhost"));
        let jar = CookieJar::new();
        let get = |key: u64| {
            let srv = srv.clone();
            let host = host.clone();
            let jar = jar.clone();
            async move {
                apis::instances::Instances::get_instance(
                    &srv,
                    &Method::GET,
                    &host,
                    &jar,
                    &models::GetInstancePathParams {
                        key: key.to_string(),
                    },
                )
                .await
            }
        };
        assert!(matches!(
            get(deleted).await.unwrap(),
            apis::instances::GetInstanceResponse::Status404_NotFound(_)
        ));
        assert!(matches!(
            get(kept).await.unwrap(),
            apis::instances::GetInstanceResponse::Status200_InstanceDetail(_)
        ));

        let apis::instances::ListInstancesResponse::Status200_OnePageOfProcessInstances(page) =
            apis::instances::Instances::list_instances(
                &srv,
                &Method::GET,
                &host,
                &jar,
                &models::ListInstancesQueryParams {
                    page: None,
                    page_size: None,
                    state: None,
                    has_incident: None,
                    process_definition_id: None,
                    process_definition_version: None,
                    process_definition_key: None,
                    include: Some("archive".to_string()),
                },
            )
            .await
            .unwrap()
        else {
            panic!("no page");
        };
        let keys: Vec<String> = page.items.iter().map(|i| i.key.clone()).collect();
        assert_eq!(keys, vec![kept.to_string()]);
        assert_eq!(page.total, 1);
        assert!(page.archive.unwrap().complete);

        // Cold reads switched off (NANOBPMN_HISTORY_COLD_READS, the default):
        // hot-only on every path. Not even an archived instance whose deletion
        // tombstone is missing (e.g. deleted before a v31->v32 upgrade, `kept`
        // here) can come back from the archive.
        let mut off = srv.clone();
        off.history_cold = ColdSource::Disabled;
        for key in [deleted, kept] {
            assert!(matches!(
                apis::instances::Instances::get_instance(
                    &off,
                    &Method::GET,
                    &host,
                    &jar,
                    &models::GetInstancePathParams {
                        key: key.to_string(),
                    },
                )
                .await
                .unwrap(),
                apis::instances::GetInstanceResponse::Status404_NotFound(_)
            ));
        }
        let apis::instances::ListInstancesResponse::Status200_OnePageOfProcessInstances(page) =
            apis::instances::Instances::list_instances(
                &off,
                &Method::GET,
                &host,
                &jar,
                &models::ListInstancesQueryParams {
                    page: None,
                    page_size: None,
                    state: None,
                    has_incident: None,
                    process_definition_id: None,
                    process_definition_version: None,
                    process_definition_key: None,
                    include: Some("archive".to_string()),
                },
            )
            .await
            .unwrap()
        else {
            panic!("no page");
        };
        assert!(page.items.is_empty());
        assert_eq!(page.total, 0);
        let notice = page.archive.unwrap();
        assert!(!notice.available && !notice.complete);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// #4808: a read of the voter stores covers every partition, but a
    /// directory holds only the archives of the partitions this node owns. What
    /// it does not list is unknown, not absent: 503 by key, an incomplete list.
    #[tokio::test]
    async fn an_archive_held_by_another_owner_is_unavailable_not_empty() {
        use nano_server_storage::history_cold::ColdSource;
        use nanobpmn_engine_core::compose_key;

        use crate::cluster::{ClusterSettings, Topology};

        let dir = tempfile::tempdir().unwrap();
        // Node 0 of two owns partition 0.
        let topology = Topology::genesis(ClusterSettings {
            node_id: 0,
            peers: vec!["localhost:1".into(), "localhost:2".into()],
            ..ClusterSettings::single(2)
        });
        let mut srv =
            crate::build_server_in_memory(vec![crate::Journal::in_memory_partition(0)], topology);
        let voters = nano_server_storage::readstore::ReadModel::in_memory_partitions(&[0, 1]);
        srv.store = std::sync::Arc::new(voters);
        srv.local_reads = true;
        srv.history_cold = ColdSource::Dir(dir.path().to_path_buf());
        let gone = compose_key(1, 78);
        let (_, remote) = srv.store.shards().remove(1);
        remote
            .export(&[
                &nanobpmn_engine_core::Event::ProcessInstanceHistoryDeleted { instance_key: gone },
            ])
            .unwrap();

        // Nothing was archived here, and then only this node's partition.
        for archived in [false, true] {
            if archived {
                let line = serde_json::json!({
                    "format": 1, "instanceKey": compose_key(0, 77),
                    "tables": {"process_instances": [{
                        "key": compose_key(0, 77), "process_id": "order",
                        "process_definition_id": "order", "process_definition_key": "4",
                        "version": 2, "state": 1, "start_date_ms": 1_700_000_000_000u64,
                        "has_incident": 0, "tags": "", "business_id": null,
                        "parent_process_instance_key": null,
                        "parent_element_instance_key": null, "suspended_date_ms": null
                    }]}
                });
                nano_server_storage::history_archive::DirArchive::open(dir.path(), 0, 1 << 20)
                    .unwrap()
                    .append(&[line.to_string()], 1_700_000_100_000)
                    .unwrap();
            }
            let look = |key: u64| {
                let srv = &srv;
                async move { nano_server_console::instance_detail(srv, &key.to_string()).await }
            };
            // Another owner's archive may hold it.
            let unknown = look(compose_key(1, 77)).await;
            assert!(unknown.is_err(), "archived {archived}");
            // Deleted, whatever the archive holds; never archived; no such
            // partition.
            for key in [gone, compose_key(0, 79), compose_key(9, 1)] {
                assert!(matches!(look(key).await, Ok(None)), "{key}");
            }
            assert_eq!(
                matches!(look(compose_key(0, 77)).await, Ok(Some(_))),
                archived
            );
            let page = nano_server_console::instances_with_archive(
                &srv,
                0,
                50,
                None,
                None,
                |_| true,
                |_, _| Ok::<_, std::convert::Infallible>((Vec::new(), 0)),
            )
            .await
            .unwrap();
            let page = serde_json::to_value(page).unwrap();
            assert_eq!(page["total"], u64::from(archived), "{page}");
            let notice = &page["archive"];
            assert_eq!(notice["complete"], false, "{notice}");
            let missing = notice["unavailable"].as_array().unwrap();
            assert_eq!(missing.len(), 1, "{notice}");
            assert_eq!(missing[0]["file"], "manifest-p1.ndjson", "{notice}");
        }
    }

    /// #2715 regression: a warm v31->v32 read-model upgrade creates the
    /// instance-history tombstone table empty and keeps `exported_position`,
    /// so a deletion projected before the upgrade has no tombstone. An archived
    /// record appended before the upgrade is therefore unverifiable: cold
    /// reads report it unavailable (503 / incomplete page), never serve it,
    /// while a record archived after the upgrade is served normally.
    #[tokio::test]
    async fn pre_upgrade_archive_records_are_unavailable_after_a_v31_upgrade() {
        use std::sync::Arc;

        use nano_server_storage::history_archive::DirArchive;
        use nano_server_storage::history_cold::ColdSource;
        use nano_server_storage::readstore::{ReadModel, ReadStore};

        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("archive");
        let db = tmp.path().join("read-model.sqlite");
        drop(ReadStore::open(Some(&db)).unwrap());
        {
            let conn = rusqlite::Connection::open(&db).unwrap();
            conn.execute_batch(
                "DROP TABLE deleted_process_instances; \
                 UPDATE meta SET v = 31 WHERE k = 'schema_version'; \
                 UPDATE meta SET v = 5 WHERE k = 'exported_position'; \
                 DELETE FROM meta WHERE k = 'instance_history_deletion_coverage_from_ms';",
            )
            .unwrap();
        }
        let journal = crate::Journal::in_memory();
        let pid = journal.partition_id();
        let shard = Arc::new(ReadStore::open(Some(&db)).unwrap());
        assert_eq!(
            shard.exported_position(),
            5,
            "a warm upgrade keeps its cursor"
        );
        let store = Arc::new(ReadModel::from_shards(vec![(pid, shard.clone())]));
        let mut srv =
            crate::build_server(vec![journal], store, crate::cluster::Topology::single(1));
        let record = |key: u64| {
            serde_json::json!({
                "format": 1,
                "instanceKey": key,
                "tables": {"process_instances": [{
                    "key": key, "process_id": "order", "process_definition_id": "order",
                    "process_definition_key": "4", "version": 2, "state": 1,
                    "start_date_ms": 1_700_000_000_000u64, "has_incident": 0, "tags": "",
                    "business_id": null, "parent_process_instance_key": null,
                    "parent_element_instance_key": null, "suspended_date_ms": null
                }]}
            })
            .to_string()
        };
        // `old` was archived before the upgrade (and may have been deleted
        // then); `new` after it.
        let old: u64 = (pid << 52) | 77;
        let new: u64 = (pid << 52) | 78;
        let mut archive = DirArchive::open(&dir, pid, 1 << 20).unwrap();
        archive.append(&[record(old)], 1_700_000_100_000).unwrap();
        srv.history_cold = ColdSource::Dir(dir.clone());
        // #3051: startup binds every shard to the archive cold reads serve;
        // an unbound shard leaves its boundary pending (fail closed).
        assert!(
            shard
                .bind_instance_history_deletion_coverage_archive(crate::history_archive_identity(
                    Some(&crate::ArchiveTarget::Dir(dir.clone()))
                ))
                .unwrap()
        );

        let host = Host::from(http::uri::Authority::from_static("localhost"));
        let jar = CookieJar::new();
        let get = |key: u64| {
            let srv = srv.clone();
            let host = host.clone();
            let jar = jar.clone();
            async move {
                apis::instances::Instances::get_instance(
                    &srv,
                    &Method::GET,
                    &host,
                    &jar,
                    &models::GetInstancePathParams {
                        key: key.to_string(),
                    },
                )
                .await
                .unwrap()
            }
        };
        let old_res = get(old).await;
        assert!(
            !matches!(
                old_res,
                apis::instances::GetInstanceResponse::Status200_InstanceDetail(_)
                    | apis::instances::GetInstanceResponse::Status404_NotFound(_)
            ),
            "an unverifiable archived record is unavailable, not served or 404: {old_res:?}"
        );
        // That first cold lookup observed the manifest (one entry) and recorded
        // the append-order boundary; `new` is archived after it (#3046).
        let after_upgrade = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 1_000;
        archive.append(&[record(new)], after_upgrade).unwrap();
        assert!(matches!(
            get(new).await,
            apis::instances::GetInstanceResponse::Status200_InstanceDetail(_)
        ));

        let apis::instances::ListInstancesResponse::Status200_OnePageOfProcessInstances(page) =
            apis::instances::Instances::list_instances(
                &srv,
                &Method::GET,
                &host,
                &jar,
                &models::ListInstancesQueryParams {
                    page: None,
                    page_size: None,
                    state: None,
                    has_incident: None,
                    process_definition_id: None,
                    process_definition_version: None,
                    process_definition_key: None,
                    include: Some("archive".to_string()),
                },
            )
            .await
            .unwrap()
        else {
            panic!("no page");
        };
        let keys: Vec<String> = page.items.iter().map(|i| i.key.clone()).collect();
        assert_eq!(keys, vec![new.to_string()]);
        assert!(!page.archive.unwrap().complete);
    }

    /// #1837: gateway back-pressure must reach HTTP clients as `503` with a
    /// `Retry-After`, not collapse to `400`; other errors keep their mapping.
    #[test]
    fn data_gateway_busy_maps_to_503_with_retry_after() {
        use apis::data::QueryDataResponse as R;
        let map = |e: (http::StatusCode, String)| -> R {
            let res: Result<R, ()> = data_gateway_ok_or!(
                Err::<serde_json::Value, _>(e),
                R::Status200_QueryResult,
                R::Status400_InvalidRequest,
                R::Status404_NotFound,
                Status503_TheDatasourceGatewayIsSaturated
            );
            res.unwrap_or_else(|()| panic!("adapter never returns Err"))
        };
        let busy = format!(
            "{} 2 ops running and 32 queued; retry shortly",
            nano_server_console::projects::DATA_GATEWAY_BUSY_PREFIX
        );
        assert_eq!(
            map((http::StatusCode::SERVICE_UNAVAILABLE, busy.clone())),
            R::Status503_TheDatasourceGatewayIsSaturated {
                body: busy,
                retry_after: Some(
                    nano_server_console::projects::DATA_GATEWAY_BUSY_RETRY_AFTER_SECS
                ),
            }
        );
        // No-runtime is also a 503 but not transient: stays 400.
        assert_eq!(
            map((
                http::StatusCode::SERVICE_UNAVAILABLE,
                "No JavaScript runtime".into()
            )),
            R::Status400_InvalidRequest("No JavaScript runtime".into())
        );
        assert_eq!(
            map((http::StatusCode::NOT_FOUND, "no such project".into())),
            R::Status404_NotFound("no such project".into())
        );
    }

    /// Regression for the error path of `GET /console/api/projects`: the response
    /// model marks `urbanAvailable` **required**, and the adapter deserializes the
    /// body with [`from_val`] (which `expect`s a match). Before this test the
    /// fallback omitted that field, so a project-listing error *panicked* the
    /// handler instead of returning the intended empty 200.
    #[test]
    fn list_projects_fallback_satisfies_the_required_response_shape() {
        let body = list_projects_fallback();
        assert_eq!(body["projects"], serde_json::json!([]));
        // Every required field is present with the right type — the property the
        // generated `expect` relies on.
        assert!(body["nodeAvailable"].is_boolean());
        assert!(body["urbanAvailable"].is_boolean());
        assert!(body["platforms"].is_array());
    }

    /// The fallback round-trips through the exact conversion the handler performs,
    /// so a missing field fails here (loudly) rather than at request time.
    #[test]
    fn list_projects_fallback_deserializes_into_the_generated_model() {
        let model: nanobpm_console_api::models::ProjectsResponse =
            from_val(list_projects_fallback());
        assert!(model.projects.is_empty());
        assert!(!model.node_available);
        assert_eq!(
            model.platforms.len(),
            nano_server_console::projects::PLATFORMS.len()
        );
    }

    /// Drift guard (#1760): every field of the trace-store `InstanceTraceDto`
    /// (and its nested DTOs) must survive the `GET /console/api/traces/{key}`
    /// conversion through the generated `InstanceTrace` model. A DTO field the
    /// spec does not declare is silently dropped by `from_dto`, so the JSON
    /// before and after the round-trip must be identical for a fully-populated
    /// trace.
    #[test]
    fn instance_trace_dto_round_trips_every_field_through_the_generated_model() {
        use nano_server_console::trace::{
            ElementDto, IncidentDto, InstanceTraceDto, JobDto, StimulusDto, VariablesDto,
        };
        let vars = |n: i64| VariablesDto {
            truncated: false,
            bytes: 7,
            values: Some(serde_json::json!({ "n": n, "nested": { "a": [1, "x"] } })),
        };
        let dto = InstanceTraceDto {
            instance_key: "1".into(),
            process_id: "p".into(),
            version: Some(2),
            business_id: Some("b".into()),
            tags: vec!["t".into()],
            started_at: 10,
            ended_at: Some(20),
            duration_ms: Some(10),
            outcome: "completed",
            elements: vec![ElementDto {
                element_id: "task".into(),
                element_instance_key: "3".into(),
                scope: "1".into(),
                entered_at: 11,
                exited_at: Some(19),
                duration_ms: Some(8),
                incidents: 1,
                job: Some(JobDto {
                    job_type: "work".into(),
                    worker: Some("w".into()),
                    created_at: 12,
                    activated_at: Some(13),
                    completed_at: Some(18),
                    wait_ms: Some(1),
                    queue_ms: Some(1),
                    service_ms: Some(5),
                    attempts: 2,
                    failures: 1,
                }),
            }],
            incidents: vec![IncidentDto {
                element_id: "task".into(),
                element_instance_key: "3".into(),
                kind: "JobNoRetries".into(),
                reason: "r".into(),
                raised_at: 14,
                resolved_at: Some(15),
                variables: Some(vars(1)),
            }],
            path: vec!["start".into(), "task".into()],
            creation_variables: Some(vars(2)),
            terminal_variables: Some(vars(3)),
            stimuli: Some(vec![
                StimulusDto {
                    seq: 0,
                    at: 13,
                    kind: "jobComplete",
                    reference: Some("3".into()),
                    variables: Some(vars(4)),
                },
                StimulusDto {
                    seq: 1,
                    at: 16,
                    kind: "message",
                    reference: None,
                    variables: Some(VariablesDto {
                        truncated: true,
                        bytes: 99,
                        values: None,
                    }),
                },
            ]),
            stimuli_truncated: true,
        };
        let before = serde_json::to_value(&dto).unwrap();
        let model: nanobpm_console_api::models::InstanceTrace = from_dto(dto);
        let after = serde_json::to_value(&model).unwrap();
        assert_eq!(
            after, before,
            "generated InstanceTrace drops or reshapes DTO fields"
        );
    }
}
