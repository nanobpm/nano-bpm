//! `agent_wait` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

impl ServerImpl {
    /// Every open wait state in the read model whose type `wants` accepts —
    /// the single collector behind `searchElementInstanceWaitStates` and
    /// `getProcessInstanceWaitStateStatistics` (#3206). It scans every job,
    /// subscription, user task and timer across all instances, or — with
    /// `instance` set — only that process instance's rows, read through the
    /// `instance_key` indexes so a per-instance poll never loads the retained
    /// history of every other instance.
    pub(crate) fn collect_wait_states(
        &self,
        wants: &dyn Fn(models::WaitStateTypeEnum) -> bool,
        instance: Option<u64>,
    ) -> Vec<WaitState> {
        // `elementType` and `tenantId` are resolved from the element-instance
        // read model (the jobs/subscriptions rows do not carry them) by a
        // primary-key lookup per open wait state (#3634) — never by loading
        // every element instance into a map, which on a long-lived engine is
        // the whole retained history.
        let resolve = |eik: u64, fallback_element_id: &str| -> (String, String, String) {
            match self.store.element_instance(eik) {
                Some(ei) => (
                    ei.element_type,
                    if ei.tenant_id.is_empty() {
                        "<default>".to_string()
                    } else {
                        ei.tenant_id
                    },
                    ei.element_id,
                ),
                None => (
                    "UNKNOWN".to_string(),
                    "<default>".to_string(),
                    fallback_element_id.to_string(),
                ),
            }
        };

        let mut states: Vec<WaitState> = Vec::new();

        // JOB wait states: an element instance parked on an activatable/locked
        // job (`Created`/`Activated`). Failed/terminal jobs are not wait states.
        // Only open rows are read (the open-row partial index, #3634).
        let jobs = if wants(models::WaitStateTypeEnum::Job) {
            self.store.open_jobs(instance)
        } else {
            Vec::new()
        };
        for job in jobs {
            use nanobpmn_engine_core::JobState;
            if !matches!(job.state, JobState::Created | JobState::Activated) {
                continue;
            }
            let (element_type, tenant_id, element_id) =
                resolve(job.element_instance_key, &job.element_id);
            let (job_kind, listener_event_type_enum) = job_kind_enums(&job.kind);
            // `listenerEventType` is only meaningful for listener jobs.
            let listener_event_type = if matches!(job_kind, models::JobKindEnum::BpmnElement) {
                types::Nullable::Null
            } else {
                types::Nullable::Present(listener_event_type_enum)
            };
            states.push(WaitState {
                element_instance_key: job.element_instance_key,
                source_key: job.key,
                process_instance_key: job.instance_key,
                element_id,
                element_type,
                tenant_id,
                details: models::JobWaitStateDetails::new(
                    models::JobKey(job.key.to_string()),
                    job.job_type.clone(),
                    job_kind,
                    listener_event_type,
                    types::Nullable::Present(job.retries),
                )
                .into(),
            });
        }

        // MESSAGE wait states: an element instance parked on an open message
        // subscription. Correlation key is null for start events (never tracked
        // here) so an empty stored key projects as null.
        let message_subscriptions = if wants(models::WaitStateTypeEnum::Message) {
            match instance {
                Some(k) => self.store.message_subscriptions_of_instance(k),
                None => self.store.message_subscriptions(),
            }
        } else {
            Vec::new()
        };
        for sub in message_subscriptions {
            let (element_type, tenant_id, element_id) =
                resolve(sub.element_instance_key, &sub.element_id);
            let correlation_key = if sub.correlation_key.is_empty() {
                types::Nullable::Null
            } else {
                types::Nullable::Present(sub.correlation_key.clone())
            };
            states.push(WaitState {
                element_instance_key: sub.element_instance_key,
                source_key: sub.subscription_key,
                process_instance_key: sub.instance_key,
                element_id,
                element_type,
                tenant_id,
                details: models::MessageWaitStateDetails::new(
                    sub.message_name.clone(),
                    correlation_key,
                )
                .into(),
            });
        }

        // USER_TASK wait states: an element instance parked on an open (native)
        // user task. Two distinct things share the word "task" here, so keep them
        // separate: the underlying `user_tasks` read-model *row* and the derived
        // wait-state *view* projected from it. Canonical Camunda lifecycle — the
        // row is inserted on `UserTaskCreated` and transitions to a terminal state
        // (`COMPLETED`/`CANCELED`) on completion/cancellation; the row is retained
        // with that terminal state, it is not deleted. The derived wait-state view
        // exists only while the row is still `Created`, so an *open* park is
        // exactly a row in `Created` and terminal rows contribute nothing. The
        // park carries the user-task element instance's own
        // `elementId`/`elementType: USER_TASK`, plus `taskKey` (and `dueDate` when
        // the task declared one).
        let user_tasks = if wants(models::WaitStateTypeEnum::UserTask) {
            self.store.open_user_tasks(instance)
        } else {
            Vec::new()
        };
        for task in user_tasks {
            use nanobpmn_engine_core::UserTaskState;
            if task.state != UserTaskState::Created {
                continue;
            }
            let (element_type, tenant_id, element_id) =
                resolve(task.element_instance_key, &task.element_id);
            let due_date = task
                .due_date
                .as_deref()
                .and_then(|s| s.parse::<chrono::DateTime<chrono::Utc>>().ok())
                .map(types::Nullable::Present)
                .unwrap_or(types::Nullable::Null);
            let details = models::UserTaskWaitStateDetails::new(
                models::UserTaskKey(task.key.to_string()),
                due_date,
            );
            states.push(WaitState {
                element_instance_key: task.element_instance_key,
                source_key: task.key,
                process_instance_key: task.instance_key,
                element_id,
                element_type,
                tenant_id,
                details: details.into(),
            });
        }

        // TIMER / SIGNAL / CONDITION wait states: an element instance parked on
        // (or guarded by a boundary for) an armed timer or an open signal /
        // conditional subscription. Engine timers are one-shot (no cycles), so
        // `repetitions` is always null; a conditional fires on any change to a
        // variable it references, so `events` is empty (= all events).
        let event_waits = if wants(models::WaitStateTypeEnum::Timer)
            || wants(models::WaitStateTypeEnum::Signal)
            || wants(models::WaitStateTypeEnum::Condition)
        {
            match instance {
                Some(k) => self.store.event_waits_of_instance(k),
                None => self.store.event_waits(),
            }
        } else {
            Vec::new()
        };
        for wait in event_waits {
            let details: models::WaitStateDetails = match wait.wait_type {
                readstore::EventWaitType::Timer => models::TimerWaitStateDetails::new(
                    wait.due_at_ms
                        .map(|d| types::Nullable::Present(d as i64))
                        .unwrap_or(types::Nullable::Null),
                    types::Nullable::Null,
                )
                .into(),
                readstore::EventWaitType::Signal => {
                    models::SignalWaitStateDetails::new(wait.detail.clone()).into()
                }
                readstore::EventWaitType::Condition => {
                    models::ConditionWaitStateDetails::new(wait.detail.clone(), Vec::new()).into()
                }
            };
            let (element_type, tenant_id, element_id) =
                resolve(wait.element_instance_key, &wait.element_id);
            states.push(WaitState {
                element_instance_key: wait.element_instance_key,
                source_key: wait.wait_key,
                process_instance_key: wait.instance_key,
                element_id,
                element_type,
                tenant_id,
                details,
            });
        }
        states
    }

    /// Searches element-instance wait states: element instances currently parked
    /// waiting on an external interaction. Three sources feed it — active jobs
    /// (`JOB`, waiting for a worker) from the jobs read model, open message
    /// subscriptions (`MESSAGE`, waiting for a correlated message) from the
    /// message-subscription read model, and open native user tasks (`USER_TASK`,
    /// waiting for a human) from the user-task read model. A concrete
    /// `waitStateType` filter skips the sources it excludes (see `wants` below).
    /// `rootProcessInstanceKey` resolves to the
    /// top-level ancestor by walking the `parentProcessInstanceKey` chain (issue
    /// #977) — a top-level instance roots to its own key, a call-activity child
    /// (issue #808) to the true top-level instance; see `element_instance_result`.
    /// Local read-model scan, matching the other
    /// `search*` endpoints.
    pub(crate) async fn search_element_instance_wait_states_impl(
        &self,
        body: &Option<models::ElementInstanceWaitStateQuery>,
    ) -> Result<apis::element_instance::SearchElementInstanceWaitStatesResponse, ()> {
        use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());

        // Whether a wait-state source can contribute any row under the current
        // `waitStateType` filter. This endpoint is polled, and each source below
        // performs a full cross-shard read-model scan, so a concrete
        // `waitStateType` (e.g. `MESSAGE`) would otherwise still scan the jobs and
        // user-task stores only to discard every row post-collection. The guard
        // reuses `match_wait_state_type` — the same predicate the post-collection
        // filter applies — so type matching stays a single source of truth (no
        // duplicated enum logic to drift), and it short-circuits every source
        // uniformly rather than special-casing one.
        let wants = |t: models::WaitStateTypeEnum| {
            filter.is_none_or(|f| query::match_wait_state_type(&f.wait_state_type, &t.to_string()))
        };

        // Push the key scope into the read (#3634, #3643): a
        // `processInstanceKey` / `elementInstanceKey` / `rootProcessInstanceKey`
        // equality (or `$in`) filter reads only the named instances' (or root
        // trees') rows through the `instance_key` indexes instead of every
        // open wait state. The post-collection filter below still applies the
        // full predicate, so this only narrows what is read, never the result.
        let states = match wait_state_scope(
            filter,
            |eik| self.store.element_instance(eik).map(|ei| ei.instance_key),
            |pik| self.store.process_instance(pik).is_some(),
            |pik| self.store.child_process_instance_keys(pik),
        ) {
            Some(instances) => instances
                .into_iter()
                .flat_map(|k| self.collect_wait_states(&wants, Some(k)))
                .collect(),
            None => self.collect_wait_states(&wants, None),
        };

        // One memoised root resolver for both the filter and projection passes,
        // so a wait state's root chain is walked once even though the two passes
        // each ask for it.
        let roots = readstore::RootResolver::new(|k| self.store.process_instance(k));
        let mut matched: Vec<WaitState> = states
            .into_iter()
            .filter(|ws| match filter {
                None => true,
                Some(f) => {
                    query::match_element_instance_key(
                        &f.element_instance_key,
                        &ws.element_instance_key.to_string(),
                    ) && query::match_process_instance_key(
                        &f.process_instance_key,
                        &ws.process_instance_key.to_string(),
                    ) && (
                        // Only resolve the (potentially multi-hop, per-row) root
                        // chain when a `rootProcessInstanceKey` filter is actually
                        // present — a `None` filter matches every row regardless,
                        // so resolving here would force a parent-chain lookup for
                        // every wait state before pagination for nothing (#977
                        // review). The paged projection below still resolves roots
                        // for the rows it returns.
                        f.root_process_instance_key.is_none()
                            || query::match_process_instance_key(
                                &f.root_process_instance_key,
                                &roots
                                    .root_process_instance_key(ws.process_instance_key)
                                    .to_string(),
                            )
                    ) && query::match_element_id(&f.element_id, &ws.element_id)
                        && query::match_wait_state_element_type(&f.element_type, &ws.element_type)
                        && query::match_wait_state_type(
                            &f.wait_state_type,
                            wait_state_type_of(&ws.details),
                        )
                }
            })
            .collect();

        // Sort by the requested fields (the shared search sort); the element
        // instance key tiebreaks, so the default (no sort) order is unchanged
        // and cursor pagination stays stable.
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::ElementInstanceWaitStateQuerySortRequest| (r.field.clone(), r.order),
        );
        query::sort_items(
            &mut matched,
            &sort,
            |ws, field| match field {
                "processInstanceKey" => query::SortVal::Num(ws.process_instance_key as i128),
                "rootProcessInstanceKey" => query::SortVal::Num(
                    roots.root_process_instance_key(ws.process_instance_key) as i128,
                ),
                "elementId" => query::SortVal::Str(ws.element_id.clone()),
                "elementInstanceKey" => query::SortVal::Num(ws.element_instance_key as i128),
                _ => query::SortVal::Num(ws.element_instance_key as i128),
            },
            |ws| (ws.element_instance_key, ws.source_key),
        );
        let sorted: Vec<((u64, u64), WaitState)> = matched
            .into_iter()
            .map(|ws| ((ws.element_instance_key, ws.source_key), ws))
            .collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );
        let items: Vec<models::ElementInstanceWaitStateResult> = page
            .items
            .into_iter()
            .map(|ws| {
                // `bpmnProcessId` is the owning instance's process id; resolved
                // only for the returned page, like the root key above.
                let bpmn_process_id = self
                    .store
                    .process_instance(ws.process_instance_key)
                    .map(|pi| pi.process_id)
                    .unwrap_or_default();
                models::ElementInstanceWaitStateResult::new(
                    types::Nullable::Present(models::ProcessInstanceKey(
                        roots
                            .root_process_instance_key(ws.process_instance_key)
                            .to_string(),
                    )),
                    models::ProcessInstanceKey(ws.process_instance_key.to_string()),
                    models::ElementInstanceKey(ws.element_instance_key.to_string()),
                    ws.element_id,
                    wait_state_element_type(&ws.element_type),
                    ws.tenant_id,
                    bpmn_process_id,
                    ws.details,
                )
            })
            .collect();

        Ok(Resp::Status200_TheElementInstanceWaitStateSearchResult(
            models::ElementInstanceWaitStateQueryResult::new(page.response, items),
        ))
    }

    /// `POST /v2/agent-instances/search` — filter, sort and paginate agent
    /// instances from the S4 read model (mirrors `search_element_instances_impl`).
    pub(crate) async fn search_agent_instances_impl(
        &self,
        body: &Option<models::AgentInstanceSearchQuery>,
    ) -> Result<apis::agent_instance::SearchAgentInstancesResponse, ()> {
        use apis::agent_instance::SearchAgentInstancesResponse as Resp;

        // The search reads SQLite synchronously and waits on each shard's
        // search-connection mutex, so it runs on a blocking worker, never on a
        // Tokio worker (#3398): a burst of searches cannot starve unrelated
        // routes. The semaphore bounds how many blocking workers it occupies,
        // and a search whose client disconnects while queued never runs.
        static AGENT_SEARCH_PERMITS: tokio::sync::Semaphore =
            tokio::sync::Semaphore::const_new(AGENT_SEARCH_CONCURRENCY);
        let body = body.clone();
        let result = Arc::clone(&self.store)
            .agent_search_cancellable(
                &AGENT_SEARCH_PERMITS,
                move |snapshot| {
                    // Only the SQL-bound page runs inside the shard snapshots.
                    Ok(nanobpmn_search::agent::search_agent_instance_page(
                        body.as_ref(),
                        |pushdown| snapshot.summaries(pushdown),
                        |keys| snapshot.by_keys(keys),
                    ))
                },
                // The REST projection runs after they are released (#3657),
                // still on the blocking worker.
                |page| {
                    page.and_then(|page| {
                        page.into_result()
                            .map_err(nanobpmn_search::SearchError::Projection)
                    })
                },
            )
            .await
            .map_err(|_| ())?
            .ok_or(())?;
        let result = match result {
            Ok(result) => result,
            Err(nanobpmn_search::SearchError::InvalidCursor(e)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    crate::invalid_cursor_problem(&e),
                ));
            }
            Err(_) => return Err(()),
        };
        Ok(Resp::Status200_TheAgentInstanceSearchResult(result))
    }
}
