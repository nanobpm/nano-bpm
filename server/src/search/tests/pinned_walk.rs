//! Page walks over a mutable sort field (#4718): when the boundary row's
//! sort value changes between two pages, the next page must still resume
//! from the value the previous page read. Every search is walked through its
//! handler, so the walks cover whichever path serves the sort (the query
//! layer or the in-memory reference).

use nanobpmn_read_model::query::rusqlite;
use serde_json::{Value as Json, json};

use crate::*;

/// Rows every case seeds.
const ROWS: usize = 8;
/// Page size: the boundary falls between ranks 3 and 4.
const PAGE: usize = 4;
/// The row number (its key order) of each rank, interleaved so a moved
/// boundary row never lands next to its old position among tied values.
const ROW_OF_RANK: [u64; ROWS] = [0, 2, 4, 6, 1, 3, 5, 7];
/// The instance every projected row belongs to.
const INSTANCE: u64 = 100;
const FIRST_KEY: u64 = 1000;

/// One search and how to change one row's sort value.
struct Walk {
    name: &'static str,
    /// The response fields that identify a row.
    id: &'static [&'static str],
    /// A field on which all seeded rows tie, for the multi-key sorts.
    tied: &'static str,
    fields: Vec<Field>,
}

/// Sets a row's stored value: `(server, row number, value)`.
type SetValue = Box<dyn Fn(&ServerImpl, u64, &Json)>;

/// A mutable sort field: `values[rank]` are the stored values in ascending
/// sort order.
struct Field {
    name: &'static str,
    values: [Json; ROWS],
    set: SetValue,
}

fn sql(server: &ServerImpl, statement: &str, params: impl rusqlite::Params) {
    let shards = server.store.shards();
    let (_, shard) = shards.first().expect("a shard");
    shard
        .with_read_conn(|c| Ok(c.execute(statement, params).map(|_| ())?))
        .unwrap_or_else(|e| panic!("{statement}: {e:?}"));
}

/// A field stored in `table.column`, keyed by `key_column`.
fn column(
    name: &'static str,
    table: &'static str,
    key_column: &'static str,
    column: &'static str,
    values: [Json; ROWS],
) -> Field {
    Field {
        name,
        values,
        set: Box::new(move |server, row, value| {
            let value: rusqlite::types::Value = match value {
                Json::Null => rusqlite::types::Value::Null,
                Json::String(s) => s.clone().into(),
                n => n.as_i64().expect("an integer").into(),
            };
            sql(
                server,
                &format!("UPDATE {table} SET {column} = ?1 WHERE {key_column} = ?2"),
                rusqlite::params![value, (FIRST_KEY + row) as i64],
            );
        }),
    }
}

/// Eight distinct integers.
fn numbers(start: i64) -> [Json; ROWS] {
    std::array::from_fn(|i| json!(start + i as i64))
}

/// `None` for the first two ranks, then distinct integers.
fn optional_numbers(start: i64) -> [Json; ROWS] {
    std::array::from_fn(|i| {
        if i < 2 {
            Json::Null
        } else {
            json!(start + i as i64)
        }
    })
}

fn texts(prefix: &str) -> [Json; ROWS] {
    std::array::from_fn(|i| json!(format!("{prefix}{i}")))
}

/// Three groups of ties, with the boundary inside the middle one.
fn three(low: Json, mid: Json, high: Json) -> [Json; ROWS] {
    std::array::from_fn(|i| match i {
        0..=2 => low.clone(),
        3 | 4 => mid.clone(),
        _ => high.clone(),
    })
}

/// Two groups of ties, with the boundary between them.
fn two(low: Json, high: Json) -> [Json; ROWS] {
    std::array::from_fn(|i| if i < PAGE { low.clone() } else { high.clone() })
}

fn seed_instance(server: &ServerImpl) {
    sql(
        server,
        "INSERT INTO process_instances (key, process_id, process_definition_id, \
         process_definition_key, version, state, start_date_ms, has_incident, tags) \
         VALUES (?1, 'p', 'p', '9', 1, 0, 0, 0, '[]')",
        [INSTANCE as i64],
    );
}

/// Inserts `ROWS` rows with keys `FIRST_KEY..`: `values` may use `?1`.
fn seed_rows(server: &ServerImpl, table: &str, columns: &str, values: &str) {
    seed_instance(server);
    for row in 0..ROWS as u64 {
        sql(
            server,
            &format!("INSERT INTO {table} ({columns}) VALUES ({values})"),
            [(FIRST_KEY + row) as i64],
        );
    }
}

/// The page's row identities and its start and end cursors.
#[derive(Debug, PartialEq)]
struct Got {
    ids: Vec<Vec<Json>>,
    start: String,
    end: String,
}

fn got(response: &Json, id: &[&str]) -> Got {
    let cursor = |name: &str| {
        response["page"][name]
            .as_str()
            .map(str::to_string)
            .unwrap_or_default()
    };
    Got {
        ids: response["items"]
            .as_array()
            .expect("items")
            .iter()
            .map(|item| {
                id.iter()
                    .map(|f| {
                        item.get(f)
                            .unwrap_or_else(|| panic!("no {f}: {item}"))
                            .clone()
                    })
                    .collect()
            })
            .collect(),
        start: cursor("startCursor"),
        end: cursor("endCursor"),
    }
}

/// Walks `walk` over every field, alone and in multi-key sorts, forward and
/// backward, ascending and descending, moving the boundary row between the
/// two pages.
async fn check<S, Q, F>(walk: Walk, seed: S, search: Q)
where
    S: AsyncFn(&ServerImpl),
    Q: Fn(ServerImpl, Json) -> F,
    F: Future<Output = Json>,
{
    let server = ServerImpl::default();
    seed(&server).await;
    for field in &walk.fields {
        for descending in [false, true] {
            let order = if descending { "DESC" } else { "ASC" };
            let key = |f: &str| json!({"field": f, "order": order});
            for sort in [
                json!([key(field.name)]),
                json!([key(field.name), key(walk.tied)]),
                json!([key(walk.tied), key(field.name)]),
            ] {
                for forward in [true, false] {
                    let context = format!("{} sort {sort} forward {forward}", walk.name);
                    for (rank, row) in ROW_OF_RANK.iter().enumerate() {
                        (field.set)(&server, *row, &field.values[rank]);
                    }
                    let page = async |page: Json| {
                        let body = json!({"sort": sort, "page": page});
                        got(&search(server.clone(), body).await, walk.id)
                    };
                    let first = page(json!({"limit": PAGE})).await;
                    let second = page(json!({"limit": PAGE, "after": first.end})).await;
                    assert_eq!(first.ids.len(), PAGE, "{context}");
                    assert_eq!(second.ids.len(), PAGE, "{context}");
                    assert!(
                        first.ids.iter().all(|id| !second.ids.contains(id)),
                        "{context}"
                    );

                    // The boundary row is the one at sorted position 3
                    // (forward) or 4 (backward). Rows tie in ascending key
                    // order whatever the sort direction, so find it by id.
                    let boundary = if forward {
                        &first.ids[PAGE - 1]
                    } else {
                        &second.ids[0]
                    };
                    let mut by_key: Vec<&Vec<Json>> = first.ids.iter().chain(&second.ids).collect();
                    by_key.sort_by_key(|id| {
                        id.iter()
                            .map(|v| v.as_str().unwrap_or_default().to_string())
                            .collect::<Vec<_>>()
                    });
                    let row = by_key
                        .iter()
                        .position(|id| *id == boundary)
                        .expect("the boundary row");
                    // Move it past the page about to be read.
                    let to_high = forward != descending;
                    let value = &field.values[if to_high { ROWS - 1 } else { 0 }];
                    (field.set)(&server, row as u64, value);

                    let (request, want) = if forward {
                        (json!({"limit": ROWS, "after": first.end}), &second.ids)
                    } else {
                        (json!({"limit": ROWS, "before": second.start}), &first.ids)
                    };
                    // The moved row itself now sorts inside the page read,
                    // so it may show again; every other row must appear
                    // exactly once, in the order the walk began with.
                    let mut rest = page(request).await.ids;
                    rest.retain(|id| id != boundary);
                    assert_eq!(&rest, want, "{context}");
                    // The change really moved the row: read from the start,
                    // the pages are no longer the ones walked.
                    let moved = page(json!({"limit": PAGE})).await;
                    assert_ne!(moved.ids, first.ids, "{context}: the row did not move");
                }
            }
        }
    }
}

/// A search closure: runs `$handler` on the body and returns its 200 as JSON.
macro_rules! search {
    ($handler:ident, $ok:path $(, $params:expr)?) => {
        |server: ServerImpl, body: Json| async move {
            let body = serde_json::from_value(body.clone())
                .unwrap_or_else(|e| panic!("bad request {body}: {e}"));
            match server.$handler($(&$params,)? &body).await {
                Ok($ok(r)) => serde_json::to_value(r).expect("serializes"),
                other => panic!("expected a page, got {other:?}"),
            }
        }
    };
}

#[tokio::test]
async fn user_tasks() {
    const T: &str = "user_tasks";
    let dates = || std::array::from_fn(|i| json!(format!("2030-01-0{}T00:00:00Z", i + 1)));
    check(
        Walk {
            name: "searchUserTasks",
            id: &["userTaskKey"],
            tied: "processInstanceKey",
            fields: vec![
                // CANCELED < COMPLETED < CREATED.
                column(
                    "state",
                    T,
                    "key",
                    "state",
                    three(json!(2), json!(1), json!(0)),
                ),
                column("priority", T, "key", "priority", numbers(10)),
                column("dueDate", T, "key", "due_date", dates()),
                column("followUpDate", T, "key", "follow_up_date", dates()),
                // Projected for terminal tasks only.
                column(
                    "completionDate",
                    T,
                    "key",
                    "state = 1, completion_date_ms",
                    optional_numbers(5),
                ),
            ],
        },
        async |s| {
            seed_rows(
                s,
                T,
                "key, instance_key, element_instance_key, element_id, state, created_at_ms, \
                 process_definition_id, process_definition_key, process_definition_version",
                "?1, 100, 1, 't', 0, 1, 'p', '9', 1",
            );
        },
        search!(
            search_user_tasks_impl,
            apis::user_task::SearchUserTasksResponse::Status200_TheUserTaskSearchResult
        ),
    )
    .await;
}

fn incident_walk(name: &'static str) -> Walk {
    const T: &str = "incidents";
    Walk {
        name,
        id: &["incidentKey"],
        tied: "processInstanceKey",
        fields: vec![
            column("state", T, "key", "state", two(json!(0), json!(1))),
            column("jobKey", T, "key", "job_key", optional_numbers(5)),
        ],
    }
}

async fn seed_incidents(s: &ServerImpl) {
    seed_rows(
        s,
        "incidents",
        "key, instance_key, element_instance_key, element_id, kind, state, reason, \
         created_at_ms, process_definition_id, process_definition_key",
        "?1, 100, 1, 't', 0, 0, 'r', 1, 'p', '9'",
    );
}

#[tokio::test]
async fn incidents() {
    check(
        incident_walk("searchIncidents"),
        seed_incidents,
        search!(
            search_incidents_impl,
            apis::incident::SearchIncidentsResponse::Status200_TheIncidentSearchResult
        ),
    )
    .await;
}

#[tokio::test]
async fn element_instance_incidents() {
    use apis::element_instance::SearchElementInstanceIncidentsResponse as Resp;
    check(
        incident_walk("searchElementInstanceIncidents"),
        async |s| {
            seed_incidents(s).await;
            seed_element_instance(s, 1);
        },
        search!(
            search_element_instance_incidents_impl,
            Resp::Status200_TheElementInstanceIncidentSearchResult,
            models::SearchElementInstanceIncidentsPathParams {
                element_instance_key: "1".into(),
            }
        ),
    )
    .await;
}

#[tokio::test]
async fn variables() {
    check(
        Walk {
            name: "searchVariables",
            id: &["variableKey"],
            tied: "processInstanceKey",
            fields: vec![column("value", "variables", "key", "value", texts("1"))],
        },
        async |s| {
            seed_rows(
                s,
                "variables",
                "key, instance_key, scope_key, name, value, process_definition_id, \
                 process_definition_key",
                "?1, 100, 100, 'v' || ?1, '0', 'p', '9'",
            );
        },
        search!(
            search_variables_impl,
            apis::variable::SearchVariablesResponse::Status200_TheVariableSearchResult,
            models::SearchVariablesQueryParams {
                truncate_values: None,
            }
        ),
    )
    .await;
}

#[tokio::test]
async fn agent_instances() {
    const T: &str = "agent_instances";
    const K: &str = "agent_instance_key";
    check(
        Walk {
            name: "searchAgentInstances",
            id: &["agentInstanceKey"],
            tied: "processInstanceKey",
            fields: vec![
                column(
                    "status",
                    T,
                    K,
                    "status",
                    three(json!("COMPLETED"), json!("IDLE"), json!("THINKING")),
                ),
                column("lastUpdatedDate", T, K, "last_updated_date_ms", numbers(5)),
                column("completionDate", T, K, "completion_date_ms", optional_numbers(5)),
            ],
        },
        async |s| {
            seed_rows(
                s,
                T,
                "agent_instance_key, element_instance_key, element_id, process_instance_key, \
                 root_process_instance_key, process_definition_key, process_definition_id, \
                 tenant_id, status, agent_type, creation_date_ms, last_updated_date_ms",
                "?1, 1, 'a', 100, 100, 9, 'p', '<default>', 'IDLE', 'x', 1, 1",
            );
        },
        search!(
            search_agent_instances_impl,
            apis::agent_instance::SearchAgentInstancesResponse::Status200_TheAgentInstanceSearchResult
        ),
    )
    .await;
}

#[tokio::test]
async fn jobs() {
    const T: &str = "jobs";
    check(
        Walk {
            name: "searchJobs",
            id: &["jobKey"],
            tied: "processInstanceKey",
            fields: vec![
                // COMPLETED < CREATED < FAILED.
                column(
                    "state",
                    T,
                    "key",
                    "state",
                    three(json!(4), json!(0), json!(2)),
                ),
                column("retries", T, "key", "retries", numbers(1)),
                column("worker", T, "key", "worker", texts("w")),
                column("deadline", T, "key", "deadline_ms", optional_numbers(5)),
                column(
                    "lastUpdateTime",
                    T,
                    "key",
                    "last_update_ms",
                    optional_numbers(5),
                ),
                // Served by an index, not the fallback.
                column("endTime", T, "key", "end_ms", optional_numbers(5)),
            ],
        },
        async |s| {
            seed_rows(
                s,
                T,
                "key, instance_key, element_instance_key, element_id, job_type, state, retries, \
                 process_definition_id, process_definition_key",
                "?1, 100, 1, 't', 'j', 0, 3, 'p', '9'",
            );
        },
        search!(
            search_jobs_impl,
            apis::job::SearchJobsResponse::Status200_TheJobSearchResult
        ),
    )
    .await;
}

fn seed_element_instance(s: &ServerImpl, key: u64) {
    sql(
        s,
        "INSERT INTO element_instances (element_instance_key, instance_key, \
         process_definition_id, process_definition_key, element_id, element_type, state, \
         start_date_ms) VALUES (?1, 100, 'p', '9', 't', 'SERVICE_TASK', 0, 1)",
        [key as i64],
    );
}

#[tokio::test]
async fn element_instances() {
    const T: &str = "element_instances";
    const K: &str = "element_instance_key";
    check(
        Walk {
            name: "searchElementInstances",
            id: &["elementInstanceKey"],
            tied: "processInstanceKey",
            fields: vec![
                // ACTIVE < COMPLETED < TERMINATED.
                column("state", T, K, "state", three(json!(0), json!(1), json!(2))),
                column("endDate", T, K, "end_date_ms", optional_numbers(5)),
                column("incidentKey", T, K, "incident_key", optional_numbers(5)),
            ],
        },
        async |s| {
            seed_instance(s);
            for row in 0..ROWS as u64 {
                seed_element_instance(s, FIRST_KEY + row);
            }
        },
        search!(
            search_element_instances_impl,
            apis::element_instance::SearchElementInstancesResponse::Status200_TheElementInstanceSearchResult
        ),
    )
    .await;
}

#[tokio::test]
async fn process_instances() {
    const T: &str = "process_instances";
    check(
        Walk {
            name: "searchProcessInstances",
            id: &["processInstanceKey"],
            tied: "processDefinitionId",
            fields: vec![
                // ACTIVE < COMPLETED < TERMINATED.
                column("state", T, "key", "state", three(json!(0), json!(1), json!(2))),
                column("endDate", T, "key", "end_date_ms", optional_numbers(5)),
                // Served by the query layer.
                column("hasIncident", T, "key", "has_incident", two(json!(0), json!(1))),
            ],
        },
        async |s| {
            for row in 0..ROWS as u64 {
                sql(
                    s,
                    "INSERT INTO process_instances (key, process_id, process_definition_id, \
                     process_definition_key, version, state, start_date_ms, has_incident, tags) \
                     VALUES (?1, 'p', 'p', '9', 1, 0, 0, 0, '[]')",
                    [(FIRST_KEY + row) as i64],
                );
            }
        },
        search!(
            search_process_instances_impl,
            apis::process_instance::SearchProcessInstancesResponse::Status200_TheProcessInstanceSearchResult
        ),
    )
    .await;
}

#[tokio::test]
async fn message_subscriptions() {
    const T: &str = "message_subscriptions";
    const K: &str = "subscription_key";
    check(
        Walk {
            name: "searchMessageSubscriptions",
            id: &["messageSubscriptionKey"],
            tied: "messageName",
            fields: vec![
                // A migration re-points the element, an ack the timestamp.
                column("elementId", T, K, "element_id", texts("e")),
                column("lastUpdatedDate", T, K, "created_at_ms", numbers(5)),
            ],
        },
        async |s| {
            seed_rows(
                s,
                T,
                "subscription_key, instance_key, element_instance_key, element_id, \
                 message_name, correlation_key",
                "?1, 100, 1, 'e', 'm', 'c'",
            );
        },
        search!(
            search_message_subscriptions_impl,
            apis::message_subscription::SearchMessageSubscriptionsResponse::Status200_TheMessageSubscriptionSearchResult
        ),
    )
    .await;
}

/// The composite `(messageKey, subscriptionKey)` cursor: all rows share the
/// message key, so only the second word tells them apart.
#[tokio::test]
async fn correlated_message_subscriptions() {
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Resp;
    const T: &str = "correlated_message_subscriptions";
    const K: &str = "subscription_key";
    check(
        Walk {
            name: "searchCorrelatedMessageSubscriptions",
            id: &["messageKey", "subscriptionKey"],
            tied: "messageName",
            fields: vec![column("elementId", T, K, "element_id", texts("e"))],
        },
        async |s| {
            seed_rows(
                s,
                T,
                "message_key, subscription_key, instance_key, element_instance_key, element_id, \
                 message_name, correlation_key, correlation_time_ms, partition_id",
                "7, ?1, 100, 1, 'e', 'm', 'c', 1, 1",
            );
        },
        search!(
            search_correlated_message_subscriptions_impl,
            Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult
        ),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cluster_variables() {
    check(
        Walk {
            name: "searchClusterVariables",
            id: &["name"],
            tied: "scope",
            fields: vec![Field {
                name: "value",
                values: texts("v"),
                set: Box::new(|s, row, value| {
                    let value = nanobpmn_engine_core::Value::Str(
                        value.as_str().expect("a string").to_string(),
                    );
                    let name = format!("n{row}");
                    let update = s.cluster_variable_update(
                        None,
                        &name,
                        value,
                        ClusterVariableMetadata::new(),
                    );
                    tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current().block_on(update)
                    })
                    .expect("updates");
                }),
            }],
        },
        async |s| {
            for row in 0..ROWS {
                s.cluster_variable_create(
                    None,
                    &format!("n{row}"),
                    nanobpmn_engine_core::Value::Str("v".into()),
                    None,
                    ClusterVariableMetadata::new(),
                )
                .await
                .expect("creates");
            }
        },
        search!(
            search_cluster_variables_impl,
            apis::cluster_variable::SearchClusterVariablesResponse::Status200_TheClusterVariableSearchResult,
            models::SearchClusterVariablesQueryParams {
                truncate_values: None,
            }
        ),
    )
    .await;
}

/// A field of the `row`th batch operation (by key).
fn batch_field(
    name: &'static str,
    values: [Json; ROWS],
    set: impl Fn(&mut BatchOperationRecord, &Json) + 'static,
) -> Field {
    Field {
        name,
        values,
        set: Box::new(move |s, row, value| {
            let mut inner = s.batch_operations.inner.lock().expect("lock");
            let mut keys: Vec<u64> = inner.ops.keys().copied().collect();
            keys.sort_unstable();
            let rec = inner.ops.get_mut(&keys[row as usize]).expect("the batch");
            set(rec, value);
        }),
    }
}

#[tokio::test]
async fn batch_operations() {
    check(
        Walk {
            name: "searchBatchOperations",
            id: &["batchOperationKey"],
            tied: "operationType",
            fields: vec![
                batch_field(
                    "state",
                    three(json!("ACTIVE"), json!("COMPLETED"), json!("SUSPENDED")),
                    |rec, v| rec.state = serde_json::from_value(v.clone()).expect("a state"),
                ),
                batch_field("endDate", optional_numbers(5), |rec, v| {
                    rec.end_date_ms = v.as_u64();
                }),
            ],
        },
        async |s| {
            for _ in 0..ROWS {
                s.batch_operations.create(
                    models::BatchOperationTypeEnum::CancelProcessInstance,
                    vec![],
                );
            }
        },
        search!(
            search_batch_operations_impl,
            apis::batch_operation::SearchBatchOperationsResponse::Status200_TheBatchOperationSearchResult
        ),
    )
    .await;
}

/// The composite `(batchKey, itemKey)` cursor: two batches over the same
/// four items, so neither word alone identifies a row.
#[tokio::test]
async fn batch_operation_items() {
    use apis::batch_operation::SearchBatchOperationItemsResponse as Resp;
    const ITEMS: usize = ROWS / 2;
    fn item(
        name: &'static str,
        values: [Json; ROWS],
        set: impl Fn(&mut BatchOperationItemRecord, &Json) + 'static,
    ) -> Field {
        Field {
            name,
            values,
            set: Box::new(move |s, row, value| {
                let mut inner = s.batch_operations.inner.lock().expect("lock");
                let mut keys: Vec<u64> = inner.ops.keys().copied().collect();
                keys.sort_unstable();
                let batch = keys[row as usize / ITEMS];
                let rec = inner.ops.get_mut(&batch).expect("the batch");
                set(&mut rec.items[row as usize % ITEMS], value);
            }),
        }
    }
    check(
        Walk {
            name: "searchBatchOperationItems",
            id: &["batchOperationKey", "itemKey"],
            tied: "operationType",
            fields: vec![
                item(
                    "state",
                    three(json!("ACTIVE"), json!("COMPLETED"), json!("FAILED")),
                    |i, v| i.state = serde_json::from_value(v.clone()).expect("a state"),
                ),
                item("processedDate", optional_numbers(5), |i, v| {
                    i.processed_date_ms = v.as_u64();
                }),
            ],
        },
        async |s| {
            for _ in 0..2 {
                s.batch_operations.create(
                    models::BatchOperationTypeEnum::CancelProcessInstance,
                    (0..ITEMS as u64)
                        .map(|i| BatchItem::process_instance(FIRST_KEY + i))
                        .collect(),
                );
            }
        },
        search!(
            search_batch_operation_items_impl,
            Resp::Status200_TheBatchOperationSearchResult
        ),
    )
    .await;
}

/// A cursor for `key` whose value for `field` is text, whatever the field
/// holds.
fn mistyped<K: nanobpmn_search::query::CursorKey>(key: K, field: &str) -> String {
    nanobpmn_search::query::PinnedCursor {
        key,
        pins: vec![(
            field.to_string(),
            nanobpmn_search::query::SortVal::Str("x".into()),
        )],
    }
    .encode()
}

/// The two pages around the middle of rows `FIRST_KEY..=FIRST_KEY + 2`,
/// resumed from `cursor`, hold the other two rows.
async fn check_resumes_at_the_middle_row<F: Future<Output = Json>>(
    server: &ServerImpl,
    search: impl Fn(ServerImpl, Json) -> F,
    fields: &[&str],
    id: &str,
    cursor: String,
) {
    for (order, side, want) in [
        ("ASC", "after", FIRST_KEY + 2),
        ("ASC", "before", FIRST_KEY),
        ("DESC", "after", FIRST_KEY + 2),
        ("DESC", "before", FIRST_KEY),
    ] {
        let sort: Vec<Json> = fields
            .iter()
            .map(|field| json!({"field": field, "order": order}))
            .collect();
        let body = json!({"sort": sort, "page": {"limit": 5, side: cursor}});
        let page = got(&search(server.clone(), body).await, &[id]);
        assert_eq!(
            page.ids,
            [[json!(want.to_string())]],
            "{fields:?} {order} {side}"
        );
    }
}

/// Pinned values are client input: a cursor whose value has the wrong type
/// for its sort still pages from its row, never fails or skips, whichever
/// path (query layer, history walk or in-memory reference) serves the sort.
#[tokio::test]
async fn a_mistyped_pin_falls_back_to_the_key() {
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Resp;
    let server = ServerImpl::default();
    for row in 0..3 {
        sql(
            &server,
            "INSERT INTO process_instances (key, process_id, process_definition_id, \
             process_definition_key, version, state, start_date_ms, has_incident, tags, \
             end_date_ms) VALUES (?1, 'p', 'p', '9', 1, 0, 0, 0, '[]', 5)",
            [(FIRST_KEY + row) as i64],
        );
        sql(
            &server,
            "INSERT INTO element_instances (element_instance_key, instance_key, \
             process_definition_id, process_definition_key, element_id, element_type, state, \
             start_date_ms, end_date_ms) \
             VALUES (?1, 1000, 'p', '9', 't', 'SERVICE_TASK', 0, 1, 5)",
            [(FIRST_KEY + row) as i64],
        );
        sql(
            &server,
            "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
             instance_key, element_instance_key, element_id, message_name, correlation_key, \
             correlation_time_ms, partition_id) VALUES (7, ?1, 1000, 1, 'e', 'm', 'c', 1, 1)",
            [(FIRST_KEY + row) as i64],
        );
    }
    for field in ["startDate", "endDate"] {
        check_resumes_at_the_middle_row(
            &server,
            search!(
                search_process_instances_impl,
                apis::process_instance::SearchProcessInstancesResponse::Status200_TheProcessInstanceSearchResult
            ),
            &[field],
            "processInstanceKey",
            mistyped(FIRST_KEY + 1, field),
        )
        .await;
        check_resumes_at_the_middle_row(
            &server,
            search!(
                search_element_instances_impl,
                apis::element_instance::SearchElementInstancesResponse::Status200_TheElementInstanceSearchResult
            ),
            &[field],
            "elementInstanceKey",
            mistyped(FIRST_KEY + 1, field),
        )
        .await;
    }
    for field in ["processInstanceKey", "correlationTime"] {
        check_resumes_at_the_middle_row(
            &server,
            search!(
                search_correlated_message_subscriptions_impl,
                Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult
            ),
            &[field],
            "subscriptionKey",
            mistyped((7, FIRST_KEY + 1), field),
        )
        .await;
    }

    // A column no row has a value for still has its declared type.
    for table in ["process_instances", "element_instances"] {
        sql(
            &server,
            &format!("UPDATE {table} SET end_date_ms = NULL"),
            [],
        );
    }
    check_resumes_at_the_middle_row(
        &server,
        search!(
            search_process_instances_impl,
            apis::process_instance::SearchProcessInstancesResponse::Status200_TheProcessInstanceSearchResult
        ),
        &["endDate"],
        "processInstanceKey",
        mistyped(FIRST_KEY + 1, "endDate"),
    )
    .await;
    check_resumes_at_the_middle_row(
        &server,
        search!(
            search_element_instances_impl,
            apis::element_instance::SearchElementInstancesResponse::Status200_TheElementInstanceSearchResult
        ),
        &["endDate"],
        "elementInstanceKey",
        mistyped(FIRST_KEY + 1, "endDate"),
    )
    .await;
}

/// Every pin of the request is checked, also one of a criterion the query
/// layer drops from its sort (`tenantId` is the same for every variable): the
/// other pins of such a cursor are not used either.
#[tokio::test]
async fn a_mistyped_pin_of_a_dropped_criterion_falls_back_to_the_key() {
    use nanobpmn_search::query::{PinnedCursor, SortVal};
    let server = ServerImpl::default();
    for row in 0..3 {
        sql(
            &server,
            "INSERT INTO variables (key, instance_key, scope_key, name, value, \
             process_definition_id, process_definition_key) \
             VALUES (?1, 100, 100, 'v' || ?1, '1', 'p', '9')",
            [(FIRST_KEY + row) as i64],
        );
    }
    // The pinned `value` is not the row's: resuming from it moves the page.
    let cursor = PinnedCursor {
        key: FIRST_KEY + 1,
        pins: vec![
            ("tenantId".to_string(), SortVal::Num(5)),
            ("value".to_string(), SortVal::Str("9".into())),
        ],
    }
    .encode();
    check_resumes_at_the_middle_row(
        &server,
        search!(
            search_variables_impl,
            apis::variable::SearchVariablesResponse::Status200_TheVariableSearchResult,
            models::SearchVariablesQueryParams {
                truncate_values: None
            }
        ),
        &["tenantId", "value"],
        "variableKey",
        cursor,
    )
    .await;
}

/// A walked correlated search (#4126) resumes from its pinned position too:
/// losing the boundary row's history between the pages neither fails nor
/// moves the walk. Message keys are above `i64::MAX`, which the history
/// stores as negative numbers.
#[tokio::test]
async fn a_correlated_walk_survives_losing_its_boundary_row() {
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Resp;
    const HIGH: u64 = (1 << 63) + 7;
    let search = search!(
        search_correlated_message_subscriptions_impl,
        Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult
    );
    // `messageName` walks only under a keyed filter.
    let one = json!({"processInstanceKey": INSTANCE.to_string()});
    for (field, filter) in [
        ("processInstanceKey", json!({})),
        ("messageKey", json!({})),
        ("messageName", one.clone()),
        ("subscriptionKey", one),
    ] {
        for order in ["ASC", "DESC"] {
            for forward in [true, false] {
                let context = format!("{field} {order} forward {forward}");
                let server = ServerImpl::default();
                for instance in INSTANCE..INSTANCE + 3 {
                    sql(
                        &server,
                        "INSERT INTO process_instances (key, process_id, \
                         process_definition_id, process_definition_key, version, state, \
                         start_date_ms, has_incident, tags) \
                         VALUES (?1, 'p', 'p', '9', 1, 0, 0, 0, '[]')",
                        [instance as i64],
                    );
                }
                for row in 0..ROWS as u64 {
                    let instance = if filter == json!({}) {
                        INSTANCE + row / 3
                    } else {
                        INSTANCE
                    };
                    sql(
                        &server,
                        "INSERT INTO correlated_message_subscriptions (message_key, \
                         subscription_key, instance_key, element_instance_key, element_id, \
                         message_name, correlation_key, correlation_time_ms, partition_id) \
                         VALUES (?1, ?2, ?3, 1, 'e', 'm' || (?2 % 3), 'c', 1, 1)",
                        [
                            (HIGH - row % 2) as i64,
                            (FIRST_KEY + row) as i64,
                            instance as i64,
                        ],
                    );
                }
                let page = async |page: Json| {
                    let body = json!({
                        "filter": filter,
                        "sort": [{"field": field, "order": order}],
                        "page": page
                    });
                    got(
                        &search(server.clone(), body).await,
                        &["messageKey", "subscriptionKey"],
                    )
                };
                let all = page(json!({"limit": ROWS})).await.ids;
                assert_eq!(all.len(), ROWS, "{context}");
                for at in 1..ROWS - 1 {
                    let boundary = page(json!({"from": at, "limit": 1})).await;
                    assert_eq!(boundary.ids, [all[at].clone()], "{context} {at}");
                    let key = |i: usize| {
                        let key = all[at][i].as_str().expect("a key");
                        key.parse::<u64>().expect("a number") as i64
                    };
                    let gone = |offset: i64| {
                        sql(
                            &server,
                            "UPDATE correlated_message_subscriptions \
                             SET subscription_key = subscription_key + ?3 \
                             WHERE message_key = ?1 AND subscription_key + ?3 = ?2 + MAX(?3, 0)",
                            [key(0), key(1), offset],
                        );
                    };
                    // Away, then back: past every seeded key.
                    gone(1_000_000);
                    let (request, want) = if forward {
                        (
                            json!({"limit": ROWS, "after": boundary.end}),
                            &all[at + 1..],
                        )
                    } else {
                        (json!({"limit": ROWS, "before": boundary.start}), &all[..at])
                    };
                    let moved = (key(1) + 1_000_000).to_string();
                    let mut rest = page(request).await.ids;
                    rest.retain(|id| id[1] != json!(moved));
                    assert_eq!(rest, want, "{context} {at}");
                    gone(-1_000_000);
                }
            }
        }
    }
}

/// Keys above `i64::MAX` are stored as negative numbers: a cursor pinning
/// one still resumes from its pinned position, in every query layer.
#[tokio::test]
async fn unsigned_key_pins_keep_the_position() {
    const HIGH: u64 = (1 << 63) + 7;
    let server = ServerImpl::default();
    seed_instance(&server);
    for (row, value) in ["a", "b", "c", "d"].into_iter().enumerate() {
        sql(
            &server,
            "INSERT INTO variables (key, instance_key, scope_key, name, value, \
             process_definition_id, process_definition_key) \
             VALUES (?1, 100, ?2, 'v' || ?1, ?3, 'p', '9')",
            rusqlite::params![(HIGH + row as u64) as i64, HIGH as i64, value],
        );
    }
    let search = search!(
        search_variables_impl,
        apis::variable::SearchVariablesResponse::Status200_TheVariableSearchResult,
        models::SearchVariablesQueryParams {
            truncate_values: None,
        }
    );
    let id = |row: u64| vec![json!((HIGH + row).to_string())];
    for sort in [
        json!([{"field": "scopeKey"}, {"field": "value"}]),
        json!([{"field": "value"}, {"field": "variableKey"}]),
        json!([{"field": "value"}, {"field": "scopeKey"}]),
    ] {
        let set = |value: &str| {
            sql(
                &server,
                "UPDATE variables SET value = ?1 WHERE key = ?2",
                rusqlite::params![value, (HIGH + 1) as i64],
            );
        };
        let page = async |page: Json| {
            let body = json!({"sort": sort, "page": page});
            got(&search(server.clone(), body).await, &["variableKey"])
        };
        let first = page(json!({"limit": 2})).await;
        assert_eq!(first.ids, [id(0), id(1)], "{sort}");
        set("z");
        // The moved row may show again; every other one must, in order.
        let mut rest = page(json!({"limit": 5, "after": first.end})).await.ids;
        rest.retain(|row| *row != id(1));
        assert_eq!(rest, [id(2), id(3)], "{sort}");
        set("b");
    }
}
