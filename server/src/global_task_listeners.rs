//! Global user-task listener REST surface (#3277, Camunda 8.9
//! `/v2/global-task-listeners`), backed by REPLICATED engine state.
//!
//! The single source of truth is the engine's
//! [`nanobpmn_engine_core::GlobalTaskListenerState`], mutated only by the
//! replicated `Create`/`Update`/`DeleteGlobalTaskListener` commands. Writes
//! follow the cluster-variable funnel (#1657, ADR 0066): partition 0 is
//! authoritative (it validates — 409 / 404) and the resulting record is then
//! fanned out to every other partition as a revisioned `distributed` copy
//! (#3606, `config_distribution`: ordered, pending until acknowledged), so
//! each partition's user-task listener chains read their own log-derived state
//! and every replica agrees at every log position. Reads (get / search)
//! project that engine state directly — there is no second store to drift.
use nanobpm_gateway_rest::{apis, models};
use nanobpmn_engine_core::{
    Command, DEFAULT_GLOBAL_LISTENER_RETRIES, Event, GlobalListenerSource, GlobalTaskListener,
    GlobalTaskListenerEventType, MAX_JOB_TYPE_LENGTH, ProblemKind,
};
use nanobpmn_search::query;

use crate::{
    ServerImpl, check_cluster_variable_journal_mode, decode_peer_body, falcon,
    legacy_journal_in_use, peer_detail, problem, rejection,
};

/// Zeebe's default listener priority when a request omits it.
pub(crate) const DEFAULT_GLOBAL_LISTENER_PRIORITY: i32 = 50;

/// The engine event type for a REST event type (one canonical spelling: the
/// generated enum's wire string, parsed by the engine).
fn engine_event_type(
    e: &models::GlobalTaskListenerEventTypeEnum,
) -> Option<GlobalTaskListenerEventType> {
    GlobalTaskListenerEventType::parse(&e.to_string())
}

/// The REST event type for an engine event type.
fn rest_event_type(
    e: GlobalTaskListenerEventType,
) -> Option<models::GlobalTaskListenerEventTypeEnum> {
    e.as_str().parse().ok()
}

/// The REST source for an engine source.
fn rest_source(s: GlobalListenerSource) -> models::GlobalListenerSourceEnum {
    match s {
        GlobalListenerSource::Api => models::GlobalListenerSourceEnum::Api,
        GlobalListenerSource::Configuration => models::GlobalListenerSourceEnum::Configuration,
    }
}

/// Projects an engine listener into the REST `GlobalTaskListenerResult`.
pub(crate) fn global_task_listener_result(
    l: &GlobalTaskListener,
) -> models::GlobalTaskListenerResult {
    models::GlobalTaskListenerResult {
        r_type: Some(l.job_type.clone()),
        retries: Some(i32::try_from(l.retries).unwrap_or(i32::MAX)),
        after_non_global: Some(l.after_non_global),
        priority: Some(l.priority),
        event_types: Some(
            l.event_types
                .iter()
                .filter_map(|e| rest_event_type(*e))
                .collect(),
        ),
        id: l.id.clone(),
        source: rest_source(l.source),
    }
}

/// Validates a create/update body into an engine listener (Zeebe
/// `GlobalListenerValidator` parity): a non-blank job type of at most
/// [`MAX_JOB_TYPE_LENGTH`] characters, at least one
/// event type, and positive retries. `Err` is the 400 detail.
pub(crate) fn validate_global_task_listener(
    id: &str,
    job_type: Option<&str>,
    event_types: Option<&[models::GlobalTaskListenerEventTypeEnum]>,
    retries: Option<i32>,
    after_non_global: Option<bool>,
    priority: Option<i32>,
) -> Result<GlobalTaskListener, String> {
    let mut errors: Vec<String> = Vec::new();
    if id.trim().is_empty() {
        errors.push("No id provided.".to_string());
    }
    let job_type = job_type.unwrap_or_default();
    if job_type.trim().is_empty() {
        errors.push("No type provided.".to_string());
    }
    // A listener job type longer than a job type may be can never mint a
    // job: a `=`-prefixed literal is quoted as a FEEL string, whose result is
    // capped at `MAX_JOB_TYPE_LENGTH` (#3363 review). Reject it up front for
    // every literal, so whatever the registry accepts always mints.
    let type_len = job_type.chars().count();
    if type_len > MAX_JOB_TYPE_LENGTH {
        errors.push(format!(
            "The type must be at most {MAX_JOB_TYPE_LENGTH} characters, but was {type_len}."
        ));
    }
    let mut types: Vec<GlobalTaskListenerEventType> = Vec::new();
    match event_types {
        None | Some([]) => errors.push("No eventTypes provided.".to_string()),
        Some(list) => {
            for e in list {
                match engine_event_type(e) {
                    Some(t) => types.push(t),
                    None => errors.push(format!("The event type '{e}' is not supported.")),
                }
            }
        }
    }
    types.sort();
    types.dedup();
    let retries = match retries {
        None => DEFAULT_GLOBAL_LISTENER_RETRIES,
        Some(r) if r >= 1 => u32::try_from(r).unwrap_or(DEFAULT_GLOBAL_LISTENER_RETRIES),
        Some(r) => {
            errors.push(format!(
                "The value for retries is '{r}' but must be greater than 0."
            ));
            DEFAULT_GLOBAL_LISTENER_RETRIES
        }
    };
    if !errors.is_empty() {
        return Err(errors.join(" "));
    }
    Ok(GlobalTaskListener {
        id: id.to_string(),
        job_type: job_type.to_string(),
        event_types: types,
        retries,
        after_non_global: after_non_global.unwrap_or(false),
        priority: priority.unwrap_or(DEFAULT_GLOBAL_LISTENER_PRIORITY),
        source: GlobalListenerSource::Api,
    })
}

/// The listener id a global-listener command addresses.
fn global_listener_target(command: &Command) -> Option<String> {
    match command {
        Command::CreateGlobalTaskListener { listener, .. }
        | Command::UpdateGlobalTaskListener { listener } => Some(listener.id.clone()),
        Command::DeleteGlobalTaskListener { id, .. } => Some(id.clone()),
        _ => None,
    }
}

/// Whether `command` is a global-listener command (the intra-cluster
/// `ApplyClusterVariable` frame carries both configuration families).
pub(crate) fn is_global_listener_command(command: &Command) -> bool {
    global_listener_target(command).is_some()
}

/// The 500-variant problem for a failed write. An engine authorization
/// denial (`403`) keeps the engine's `FORBIDDEN` problem so
/// [`crate::engine_forbidden::guard`] answers it with `403`, not `500`.
fn internal((status, detail): (u16, String)) -> models::ProblemDetail {
    if status == ProblemKind::Forbidden.status() {
        return rejection(ProblemKind::Forbidden, detail);
    }
    problem(
        "Global listener write failed",
        500,
        format!("({status}) {detail}"),
    )
}

fn unavailable(detail: String) -> models::ProblemDetail {
    problem("Service Unavailable", 503, detail)
}

fn not_found(id: &str) -> models::ProblemDetail {
    rejection(
        ProblemKind::NotFound,
        format!("A global listener with id '{id}' was not found."),
    )
}

impl ServerImpl {
    /// Every global task listener (search), cloned from the replicated state.
    async fn global_task_listener_all(&self) -> Vec<GlobalTaskListener> {
        self.state_read_handle()
            .await
            .with(|j| j.engine().global_task_listeners().iter().cloned().collect())
            .await
    }

    /// One global task listener, looked up inside the engine actor turn.
    async fn global_task_listener_get(&self, id: &str) -> Option<GlobalTaskListener> {
        let id = id.to_string();
        self.state_read_handle()
            .await
            .with(move |j| j.engine().global_task_listeners().get(&id).cloned())
            .await
    }

    /// The single global-listener write funnel: applies `command` on the
    /// authoritative partition 0 (which validates), then fans the resulting
    /// record out to every other partition as an idempotent `distributed`
    /// upsert / delete. Same consistency contract, journal-mode guard and
    /// write serialization as [`Self::cluster_variable_mutate`]; gated on
    /// [`falcon::cluster_join::FEATURE_GLOBAL_LISTENERS`] so no entry reaches
    /// a peer that cannot decode it.
    async fn global_task_listener_mutate(
        &self,
        command: Command,
    ) -> Result<Option<GlobalTaskListener>, (u16, String)> {
        let _serialized = self.cluster_variable_writes.lock().await;
        check_cluster_variable_journal_mode(
            legacy_journal_in_use(),
            self.engine.partition_count() as u64,
        )?;
        for node in self.engine.peer_nodes() {
            let link = self.peer_link(node).await.map_err(|(_, m)| {
                (
                    503,
                    format!("global listeners unavailable: peer {node} unreachable: {m}"),
                )
            })?;
            if !link.supports(falcon::cluster_join::FEATURE_GLOBAL_LISTENERS)
                || !link.supports(falcon::cluster_join::FEATURE_CONFIG_DISTRIBUTION)
            {
                return Err((
                    503,
                    format!(
                        "global listeners unavailable: peer {node} does not support \
                         replicated global listeners yet (rolling upgrade in progress)"
                    ),
                ));
            }
        }
        if global_listener_target(&command).is_none() {
            return Err((500, "not a global-listener command".to_string()));
        }
        self.check_authoritative_copy_fits(&command)?;
        // Partition 0 commits and distributes it (#3606, `config_distribution`).
        let record = self.apply_global_task_listener_on(0, command).await?;
        Ok(record)
    }

    /// Applies a global-listener command on global partition `p`: locally
    /// when this node leads it, else forwarded to the leader.
    pub(crate) async fn apply_global_task_listener_on(
        &self,
        p: u64,
        command: Command,
    ) -> Result<Option<GlobalTaskListener>, (u16, String)> {
        let key = nanobpmn_engine_core::compose_key(p, 0);
        let Some(node) = self.route_by_leader(key) else {
            return self.apply_global_task_listener_local(p, command).await;
        };
        let link = self.peer_link(node).await?;
        if crate::config_distribution::requires_distribution_capability(&command) {
            crate::config_distribution::distribution_capability(
                p,
                node,
                link.supports(falcon::cluster_join::FEATURE_CONFIG_DISTRIBUTION),
            )?;
        }
        let deadline = crate::config_distribution::forward_deadline(p, &command);
        match link
            .apply_cluster_variable_within(p, command, deadline)
            .await
        {
            Ok(r) if r.status == 200 => decode_peer_body(r.body.unwrap_or_default())
                .map_err(|e| (502, format!("malformed global-listener reply: {e}"))),
            Ok(r) => Err((r.status, peer_detail(&r))),
            Err(e) => Err((503, e.to_string())),
        }
    }

    /// Applies a global-listener command on local partition `p` through its
    /// replicated funnel and returns the record THIS proposal committed (from
    /// its own events, never a re-read). Also the handler behind a forwarded
    /// `ApplyClusterVariable` frame carrying a global-listener command.
    pub(crate) async fn apply_global_task_listener_local(
        &self,
        p: u64,
        command: Command,
    ) -> Result<Option<GlobalTaskListener>, (u16, String)> {
        let authoritative =
            p == 0 && crate::config_distribution::is_authoritative_config_write(&command);
        if authoritative {
            // #3606: the receiving leader re-checks the copy size against ITS
            // OWN limit — a forwarded frame bypasses the gateway's check, and
            // the gateway's cap may be larger than this leader's.
            self.check_authoritative_copy_fits(&command)?;
        }
        let record = self.commit_global_task_listener_local(p, command).await?;
        if authoritative {
            // #3606: drain the pending distribution this write recorded.
            // #3778: committed is committed — a slow or failed fan-out is
            // left to the resumer and never turns this reply into a 503.
            let _ = crate::config_distribution::drain_after_commit(
                crate::config_distribution::AUTHORITATIVE_DRAIN_BOUND,
                self.distribute_pending(),
            )
            .await;
        }
        Ok(record)
    }

    /// The commit half of [`Self::apply_global_task_listener_local`].
    async fn commit_global_task_listener_local(
        &self,
        p: u64,
        command: Command,
    ) -> Result<Option<GlobalTaskListener>, (u16, String)> {
        if !is_global_listener_command(&command) {
            return Err((400, "not a global-listener command".to_string()));
        }
        check_cluster_variable_journal_mode(
            legacy_journal_in_use(),
            self.engine.partition_count() as u64,
        )?;
        let key = nanobpmn_engine_core::compose_key(p, 0);
        // Durable funnel: a non-Raft write whose journal writer vanished
        // unacknowledged is a 503, never a success that is then fanned out.
        let (events, _commit) = self
            .apply_partition_command_durable_ref(key, command, None)
            .await?;
        let mut applied = None;
        for e in events.iter() {
            match e {
                Event::GlobalTaskListenerCreated { listener, .. }
                | Event::GlobalTaskListenerUpdated { listener, .. } => {
                    applied = Some(listener.clone());
                }
                Event::GlobalTaskListenerDeleted { .. } => applied = None,
                _ => {}
            }
        }
        Ok(applied)
    }

    /// POST /v2/global-task-listeners — 201 with the created listener, 400
    /// on invalid input, 409 when the id already exists.
    pub(crate) async fn create_global_task_listener_impl(
        &self,
        body: &models::CreateGlobalTaskListenerRequest,
    ) -> Result<apis::global_listener::CreateGlobalTaskListenerResponse, ()> {
        use apis::global_listener::CreateGlobalTaskListenerResponse as Resp;
        let listener = match validate_global_task_listener(
            &body.id,
            body.r_type.as_deref(),
            body.event_types.as_deref(),
            body.retries,
            body.after_non_global,
            body.priority,
        ) {
            Ok(l) => l,
            Err(detail) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )));
            }
        };
        let command = Command::CreateGlobalTaskListener {
            listener,
            distributed: false,
            revision: 0,
        };
        Ok(match self.global_task_listener_mutate(command).await {
            Ok(Some(l)) => Resp::Status201_TheGlobalUserTaskListenerWasCreatedSuccessfully(
                global_task_listener_result(&l),
            ),
            Ok(None) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(internal(
                (500, "global listener vanished after create".to_string()),
            )),
            Err((409, _)) => Resp::Status409_AGlobalListenerWithThisIdAlreadyExists(rejection(
                ProblemKind::AlreadyExists,
                format!("A global listener with id '{}' already exists.", body.id),
            )),
            Err((413, detail)) => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            )),
            Err((503, detail)) => {
                Resp::Status503_TheServiceIsCurrentlyUnavailable(unavailable(detail))
            }
            Err(e) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(internal(e)),
        })
    }

    /// GET /v2/global-task-listeners/{id} — 200 or 404.
    pub(crate) async fn get_global_task_listener_impl(
        &self,
        path_params: &models::GetGlobalTaskListenerPathParams,
    ) -> Result<apis::global_listener::GetGlobalTaskListenerResponse, ()> {
        use apis::global_listener::GetGlobalTaskListenerResponse as Resp;
        Ok(match self.global_task_listener_get(&path_params.id).await {
            Some(l) => Resp::Status200_TheGlobalUserTaskListenerIsSuccessfullyReturned(
                global_task_listener_result(&l),
            ),
            None => Resp::Status404_TheGlobalUserTaskListenerWithTheGivenIdWasNotFound(not_found(
                &path_params.id,
            )),
        })
    }

    /// PUT /v2/global-task-listeners/{id} — replaces the listener's
    /// definition (its `source` is preserved): 200, 400 or 404.
    pub(crate) async fn update_global_task_listener_impl(
        &self,
        path_params: &models::UpdateGlobalTaskListenerPathParams,
        body: &models::UpdateGlobalTaskListenerRequest,
    ) -> Result<apis::global_listener::UpdateGlobalTaskListenerResponse, ()> {
        use apis::global_listener::UpdateGlobalTaskListenerResponse as Resp;
        let listener = match validate_global_task_listener(
            &path_params.id,
            Some(&body.r_type),
            Some(&body.event_types),
            body.retries,
            body.after_non_global,
            body.priority,
        ) {
            Ok(l) => l,
            Err(detail) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )));
            }
        };
        Ok(
            match self
                .global_task_listener_mutate(Command::UpdateGlobalTaskListener { listener })
                .await
            {
                Ok(Some(l)) => Resp::Status200_TheGlobalListenerWasUpdatedSuccessfully(
                    global_task_listener_result(&l),
                ),
                Ok(None) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    internal((500, "global listener vanished after update".to_string())),
                ),
                Err((404, _)) => {
                    Resp::Status404_TheGlobalUserTaskListenerWasNotFound(not_found(&path_params.id))
                }
                Err((413, detail)) => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                    ProblemKind::InvalidArgument,
                    detail,
                )),
                Err((503, detail)) => {
                    Resp::Status503_TheServiceIsCurrentlyUnavailable(unavailable(detail))
                }
                Err(e) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(internal(e))
                }
            },
        )
    }

    /// DELETE /v2/global-task-listeners/{id} — 204 or 404.
    pub(crate) async fn delete_global_task_listener_impl(
        &self,
        path_params: &models::DeleteGlobalTaskListenerPathParams,
    ) -> Result<apis::global_listener::DeleteGlobalTaskListenerResponse, ()> {
        use apis::global_listener::DeleteGlobalTaskListenerResponse as Resp;
        let command = Command::DeleteGlobalTaskListener {
            id: path_params.id.clone(),
            distributed: false,
            revision: 0,
        };
        Ok(match self.global_task_listener_mutate(command).await {
            Ok(_) => Resp::Status204_TheGlobalListenerWasDeletedSuccessfully,
            Err((404, _)) => {
                Resp::Status404_TheGlobalUserTaskListenerWasNotFound(not_found(&path_params.id))
            }
            Err((413, detail)) => Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                detail,
            )),
            Err((503, detail)) => {
                Resp::Status503_TheServiceIsCurrentlyUnavailable(unavailable(detail))
            }
            Err(e) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(internal(e)),
        })
    }

    /// POST /v2/global-task-listeners/search — filter, sort and paginate the
    /// replicated registry.
    pub(crate) async fn search_global_task_listeners_impl(
        &self,
        body: &Option<models::GlobalTaskListenerSearchQueryRequest>,
    ) -> Result<apis::global_listener::SearchGlobalTaskListenersResponse, ()> {
        use apis::global_listener::SearchGlobalTaskListenersResponse as Resp;
        let all = self.global_task_listener_all().await;
        let (items, page) = page_or_400!(search_global_task_listeners(all, body.as_ref()), Resp);
        Ok(Resp::Status200_TheGlobalUserTaskListenerSearchResult(
            models::GlobalTaskListenerSearchQueryResult::new(page, items),
        ))
    }
}

/// The pure search pipeline over a registry snapshot (filter → sort →
/// paginate). The default order is by id (the registry's key order).
pub(crate) fn search_global_task_listeners(
    mut matched: Vec<GlobalTaskListener>,
    body: Option<&models::GlobalTaskListenerSearchQueryRequest>,
) -> Result<
    (
        Vec<models::GlobalTaskListenerResult>,
        models::SearchQueryPageResponse,
    ),
    query::InvalidCursor,
> {
    let filter = body.and_then(|q| q.filter.as_ref());
    matched.retain(|l| match filter {
        None => true,
        Some(f) => {
            let types: Vec<&str> = l.event_types.iter().map(|e| e.as_str()).collect();
            query::match_string(&f.id, &l.id)
                && query::match_string(&f.r_type, &l.job_type)
                && query::match_integer(&f.retries, Some(i64::from(l.retries)))
                && query::match_global_task_listener_event_types(&f.event_types, &types)
                && f.after_non_global
                    .is_none_or(|want| want == l.after_non_global)
                && query::match_integer(&f.priority, Some(i64::from(l.priority)))
                && query::match_global_listener_source(&f.source, l.source.as_str())
        }
    });
    let sort = query::sort_keys(
        body.and_then(|q| q.sort.as_ref()),
        |r: &models::GlobalTaskListenerSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    let project = |l: &GlobalTaskListener, field: &str| match field {
        "id" => query::SortVal::Str(l.id.clone()),
        "type" => query::SortVal::Str(l.job_type.clone()),
        "afterNonGlobal" => query::SortVal::Num(i128::from(l.after_non_global)),
        "priority" => query::SortVal::Num(i128::from(l.priority)),
        "source" => query::SortVal::Str(l.source.as_str().to_string()),
        _ => query::SortVal::Str(l.id.clone()),
    };
    // Ties break on the (unique) listener id, and the cursor encodes the sort
    // values plus that id, so paging stays stable when listeners are created
    // or deleted between pages (#3607) — an ordinal cursor would skip or
    // repeat rows.
    query::sort_items(&mut matched, &sort, project, |l| l.id.clone());
    let page = query::paginate_seek(
        matched,
        body.and_then(|q| q.page.as_ref()),
        &sort,
        project,
        |l| l.id.clone(),
    )?;
    let items = page.items.iter().map(global_task_listener_result).collect();
    Ok((items, page.response))
}

#[cfg(test)]
mod tests;
