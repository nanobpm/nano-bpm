//! `message_subscriptions` search family handlers (ADR 0073, epic #3641).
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
    /// The retained message subscriptions (instance-scoped `PROCESS_EVENT` and
    /// definition-scoped `START_EVENT` rows) matching a Zeebe
    /// `MessageSubscriptionFilter`. The single source for
    /// `searchMessageSubscriptions` and
    /// `getProcessDefinitionMessageSubscriptionStatistics`, so both always see
    /// the same rows for the same filter.
    pub(crate) fn matched_message_subscriptions(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        history: SubscriptionHistory,
    ) -> Vec<MsgSubEntry> {
        let subs = self.store.message_subscriptions();
        let start_subs = self.store.message_start_subscriptions();

        // Resolve process-definition attributes by joining to the owning instance
        // (PROCESS_EVENT rows) or directly to the deployed definition
        // (START_EVENT rows).
        let instances = self.store.process_instances();
        let by_instance: std::collections::HashMap<u64, &readstore::ProcessInstanceRow> =
            instances.iter().map(|inst| (inst.key, inst)).collect();
        let definitions = self.store.process_definitions();
        let by_definition_key: std::collections::HashMap<u64, &readstore::ProcessDefinitionRow> =
            definitions.iter().map(|d| (d.key, d)).collect();

        let type_str = msg_sub_type_str;

        let mut entries: Vec<MsgSubEntry> = subs
            .into_iter()
            .filter_map(|sub| {
                // Skip subscriptions whose owning instance is not yet projected
                // (eventual consistency / shard ordering). Emitting a row with an
                // empty `processDefinitionId` and null definition metadata would be
                // malformed Zeebe-parity output; surfacing the subscription only
                // once its instance join resolves keeps definition attributes and
                // the subscription atomic, so a partially-populated row can never
                // escape.
                let inst = by_instance.get(&sub.instance_key)?;
                Some(MsgSubEntry {
                    subscription_key: sub.subscription_key,
                    process_definition_id: inst.process_definition_id.clone(),
                    process_definition_key: Some(inst.process_definition_key.clone()),
                    process_instance_key: Some(sub.instance_key),
                    element_id: sub.element_id,
                    element_instance_key: Some(sub.element_instance_key),
                    last_updated_ms: sub.created_at_ms,
                    message_name: sub.message_name,
                    correlation_key: Some(sub.correlation_key),
                    process_definition_version: Some(inst.version),
                    business_id: sub.business_id,
                    tool_name: None,
                    tool_properties: std::collections::HashMap::new(),
                    is_start_event: false,
                    state: models::MessageSubscriptionStateEnum::Created,
                })
            })
            .collect();
        // Derive the settled history only when it can reach the result: the
        // caller wants it and the state filter admits `CORRELATED` (the same
        // predicate the row filter below applies, so skipping is exact). The
        // history scan reads every correlation and definition snapshot.
        let wants_history = history == SubscriptionHistory::Include
            && filter.is_none_or(|f| {
                query::match_message_subscription_state(
                    &f.message_subscription_state,
                    &models::MessageSubscriptionStateEnum::Correlated.to_string(),
                )
            });
        if wants_history {
            entries.extend(self.correlated_message_subscription_entries(
                &entries,
                &by_instance,
                &definitions,
            ));
        }

        // Definition-scoped message start event subscriptions (#1499). The
        // subscription key is the read model's canonical derived key
        // (`message_start_subscription_key`), unique per start event even when
        // one definition declares several message starts.
        entries.extend(start_subs.into_iter().filter_map(|sub| {
            let def = by_definition_key.get(&sub.process_definition_key)?;
            Some(MsgSubEntry {
                subscription_key: sub.subscription_key,
                process_definition_id: def.process_id.clone(),
                process_definition_key: Some(sub.process_definition_key.to_string()),
                process_instance_key: None,
                element_id: sub.start_element_id,
                element_instance_key: None,
                last_updated_ms: sub.created_at_ms,
                message_name: sub.message_name,
                correlation_key: None,
                process_definition_version: Some(def.version),
                business_id: None,
                tool_name: sub.tool_name,
                tool_properties: serde_json::from_str(&sub.tool_properties).unwrap_or_default(),
                is_start_event: true,
                state: models::MessageSubscriptionStateEnum::Created,
            })
        }));

        // All Zeebe `MessageSubscriptionFilter` fields are honoured. `toolName`
        // is projected for START_EVENT rows (the start event's
        // `io.camunda.tool:name` zeebe:property, #1499) and absent elsewhere, so
        // an equality/`$like` filter matches only tool-marked start
        // subscriptions while `$exists: false` matches every row without a tool
        // name. Fields Nano does not yet project (`processDefinitionName`,
        // `inboundConnectorType`) are matched against an absent value, so an
        // equality/`$like` filter on them correctly yields no rows (rather than
        // being silently ignored) while `$exists: false` still matches.
        entries
            .into_iter()
            .filter(|e| match filter {
                None => true,
                Some(f) => {
                    let type_str = type_str(e);
                    query::match_message_subscription_key(
                        &f.message_subscription_key,
                        &e.subscription_key.to_string(),
                    ) && query::match_process_definition_key(
                        &f.process_definition_key,
                        e.process_definition_key.as_deref().unwrap_or(""),
                    ) && query::match_string(&f.process_definition_id, &e.process_definition_id)
                        && query::match_process_instance_key_opt(
                            &f.process_instance_key,
                            e.process_instance_key.map(|k| k.to_string()).as_deref(),
                        )
                        && query::match_string(&f.element_id, &e.element_id)
                        && query::match_element_instance_key_opt(
                            &f.element_instance_key,
                            e.element_instance_key.map(|k| k.to_string()).as_deref(),
                        )
                        && query::match_string(&f.message_name, &e.message_name)
                        && query::match_string_opt(&f.correlation_key, e.correlation_key.as_deref())
                        && query::match_message_subscription_state(
                            &f.message_subscription_state,
                            &e.state.to_string(),
                        )
                        && query::match_message_subscription_type(
                            &f.message_subscription_type,
                            &type_str,
                        )
                        && query::match_string(&f.tenant_id, "<default>")
                        && query::match_integer(
                            &f.process_definition_version,
                            e.process_definition_version.map(i64::from),
                        )
                        && query::match_date_time_ms(
                            &f.last_updated_date,
                            Some(e.last_updated_ms as i64),
                        )
                        && query::match_string_opt(&f.process_definition_name, None)
                        && query::match_string_opt(&f.tool_name, e.tool_name.as_deref())
                        && query::match_string_opt(&f.inbound_connector_type, None)
                        && query::match_string_opt(&f.business_id, e.business_id.as_deref())
                }
            })
            .collect()
    }

    /// Searches open message subscriptions (Zeebe `searchMessageSubscriptions`).
    ///
    /// Backed by two read-model tables:
    /// * `message_subscriptions` retains only *open*, instance-scoped
    ///   subscriptions (a running element instance parked on a message catch),
    ///   dropped on correlate/cancel/terminate. Every retained row surfaces with
    ///   `state = CREATED` and `type = PROCESS_EVENT`. A correlated subscription
    ///   is derived from `correlated_message_subscriptions` and surfaces as
    ///   `CORRELATED` (#3211); one deleted without correlating is not
    ///   materialised. Process-definition attributes
    ///   are resolved by joining each subscription's instance to
    ///   `process_instances`.
    /// * `message_start_subscriptions` (#1499) retains the definition-scoped
    ///   message *start event* subscriptions, one per deployed start message.
    ///   These surface with `type = START_EVENT`, a null `processInstanceKey` /
    ///   `elementInstanceKey` / `correlationKey` (they are not bound to an
    ///   instance), and the MCP tool metadata (`toolName` / `toolProperties`)
    ///   the start event declared via `zeebe:properties` (`io.camunda.tool:*`).
    pub(crate) async fn search_message_subscriptions_impl(
        &self,
        body: &Option<models::MessageSubscriptionSearchQuery>,
    ) -> Result<apis::message_subscription::SearchMessageSubscriptionsResponse, ()> {
        use apis::message_subscription::SearchMessageSubscriptionsResponse as Resp;

        let type_str = msg_sub_type_str;
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let mut matched = self.matched_message_subscriptions(filter, SubscriptionHistory::Include);

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::MessageSubscriptionSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        query::sort_items(
            &mut matched,
            &sort,
            |e, field| match field {
                "processDefinitionId" => query::SortVal::Str(e.process_definition_id.clone()),
                "processDefinitionKey" => {
                    query::key_sort_val(e.process_definition_key.as_deref().unwrap_or(""))
                }
                "processDefinitionVersion" => {
                    query::opt_num_sort_val(e.process_definition_version.map(|v| v as i128))
                }
                "processInstanceKey" => {
                    query::opt_num_sort_val(e.process_instance_key.map(|v| v as i128))
                }
                "elementId" => query::SortVal::Str(e.element_id.clone()),
                "elementInstanceKey" => {
                    query::opt_num_sort_val(e.element_instance_key.map(|v| v as i128))
                }
                "messageName" => query::SortVal::Str(e.message_name.clone()),
                "correlationKey" => query::opt_str_sort_val(e.correlation_key.as_deref()),
                "lastUpdatedDate" => query::SortVal::Num(e.last_updated_ms as i128),
                "businessId" => query::opt_str_sort_val(e.business_id.as_deref()),
                "toolName" => query::opt_str_sort_val(e.tool_name.as_deref()),
                "messageSubscriptionType" => query::SortVal::Str(type_str(e)),
                "messageSubscriptionState" => query::SortVal::Str(e.state.to_string()),
                // `processDefinitionName` / `inboundConnectorType` are never
                // projected (null), so all rows tie and the subscription-key
                // tiebreak orders them.
                "processDefinitionName" | "inboundConnectorType" => query::SortVal::Num(0),
                "messageSubscriptionKey" => query::SortVal::Num(e.subscription_key as i128),
                "tenantId" => query::SortVal::Str("<default>".to_string()),
                _ => query::SortVal::Num(e.subscription_key as i128),
            },
            |e| e.subscription_key,
        );

        let sorted: Vec<(u64, MsgSubEntry)> = matched
            .into_iter()
            .map(|e| (e.subscription_key, e))
            .collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );
        let items: Vec<models::MessageSubscriptionResult> = page
            .items
            .into_iter()
            .map(|e| {
                let last_updated = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(
                    e.last_updated_ms as i64,
                )
                .unwrap_or_else(epoch);
                let business_id = nullable_business_id(e.business_id);
                // Named fields, not the positional `::new`: an upstream field
                // insertion must fail to compile, not silently shift arguments.
                models::MessageSubscriptionResult {
                    business_id,
                    message_subscription_key: models::MessageSubscriptionKey(
                        e.subscription_key.to_string(),
                    ),
                    process_definition_id: e.process_definition_id,
                    process_definition_key: match e.process_definition_key {
                        Some(k) => types::Nullable::Present(models::ProcessDefinitionKey(k)),
                        None => types::Nullable::Null,
                    },
                    process_instance_key: match e.process_instance_key {
                        Some(k) => {
                            types::Nullable::Present(models::ProcessInstanceKey(k.to_string()))
                        }
                        None => types::Nullable::Null,
                    },
                    root_process_instance_key: types::Nullable::Null,
                    element_id: e.element_id,
                    element_instance_key: match e.element_instance_key {
                        Some(k) => {
                            types::Nullable::Present(models::ElementInstanceKey(k.to_string()))
                        }
                        None => types::Nullable::Null,
                    },
                    message_subscription_state: e.state,
                    last_updated_date: last_updated,
                    message_name: e.message_name,
                    correlation_key: match e.correlation_key {
                        Some(k) => types::Nullable::Present(k),
                        None => types::Nullable::Null,
                    },
                    message_subscription_type: if e.is_start_event {
                        models::MessageSubscriptionTypeEnum::StartEvent
                    } else {
                        models::MessageSubscriptionTypeEnum::ProcessEvent
                    },
                    tool_properties: e.tool_properties,
                    process_definition_name: types::Nullable::Null,
                    process_definition_version: match e.process_definition_version {
                        Some(v) => types::Nullable::Present(v),
                        None => types::Nullable::Null,
                    },
                    tool_name: match e.tool_name {
                        Some(name) => types::Nullable::Present(name),
                        None => types::Nullable::Null,
                    },
                    inbound_connector_type: types::Nullable::Null,
                    tenant_id: "<default>".to_string(),
                }
            })
            .collect();

        Ok(Resp::Status200_TheMessageSubscriptionSearchResult(
            models::MessageSubscriptionSearchQueryResult::new(page.response, items),
        ))
    }

    /// Searches correlated message subscriptions (Zeebe
    /// `searchCorrelatedMessageSubscriptions`).
    ///
    /// Backed by the `correlated_message_subscriptions` read-model history table,
    /// materialised from `MessageCorrelated`/`RemoteMessageCorrelation` events
    /// (and `MessageStartEventCorrelated` for message start events, #1300) for
    /// instance-scoped subscriptions. Process-definition attributes come from the
    /// consumption-time snapshot (`message_correlation_definitions`, #2045), falling
    /// back to the instance's current definition for legacy rows. Honours the Zeebe
    /// filter, sort and cursor-pagination contract.
    ///
    /// Limitation: only instance-scoped correlations are recorded (message-*start*
    /// correlations, which spawn a new instance, are not).
    pub(crate) async fn search_correlated_message_subscriptions_impl(
        &self,
        body: &Option<models::CorrelatedMessageSubscriptionSearchQuery>,
    ) -> Result<apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse, ()> {
        use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let rows = self.store.correlated_message_subscriptions();

        let instances = self.store.process_instances();
        let by_instance: std::collections::HashMap<u64, &readstore::ProcessInstanceRow> =
            instances.iter().map(|inst| (inst.key, inst)).collect();
        // The definition each instance ran when it CONSUMED the message
        // (#2045), snapshotted on the instance's shard. A later migration
        // never re-attributes a past correlation; the current-instance join
        // is only the fallback for rows projected before the snapshot existed.
        let snapshots: std::collections::HashMap<(u64, u64), String> = self
            .store
            .message_correlation_definitions()
            .into_iter()
            .map(|(m, s, d)| ((m, s), d))
            .collect();
        let definitions = self.store.process_definitions();
        let definition_ids: std::collections::HashMap<String, &str> = definitions
            .iter()
            .map(|d| (d.key.to_string(), d.process_id.as_str()))
            .collect();

        struct CorrEntry {
            message_key: u64,
            subscription_key: u64,
            process_definition_id: String,
            process_definition_key: Option<String>,
            process_instance_key: u64,
            element_id: String,
            element_instance_key: u64,
            message_name: String,
            correlation_key: String,
            correlation_time_ms: u64,
            partition_id: i32,
            /// The owning instance's business id (joined): filter + result source.
            business_id: Option<String>,
        }

        let entries: Vec<CorrEntry> = rows
            .into_iter()
            .filter_map(|row| {
                // Skip correlations whose owning instance is not yet projected
                // (eventual consistency / shard ordering). `processDefinitionId`
                // and `processDefinitionKey` are required, non-nullable fields in
                // the correlated-subscription result schema, so emitting a row with
                // an empty definition id / key would be malformed Zeebe-parity
                // output. Surfacing the correlation only once its instance join
                // resolves keeps the row atomic.
                // The instance join gates visibility on its own (retention
                // eviction hides the row) independent of definition attribution.
                let inst = by_instance.get(&row.instance_key)?;
                let (process_definition_id, process_definition_key) =
                    correlation_definition_attribution(
                        snapshots.get(&(row.message_key, row.subscription_key)),
                        &definition_ids,
                        &inst.process_definition_id,
                        &inst.process_definition_key,
                    );
                Some(CorrEntry {
                    message_key: row.message_key,
                    subscription_key: row.subscription_key,
                    process_definition_id,
                    process_definition_key: Some(process_definition_key),
                    process_instance_key: row.instance_key,
                    element_id: row.element_id,
                    element_instance_key: row.element_instance_key,
                    message_name: row.message_name,
                    correlation_key: row.correlation_key,
                    correlation_time_ms: row.correlation_time_ms,
                    partition_id: row.partition_id,
                    business_id: row.business_id,
                })
            })
            .collect();

        // Every Zeebe `CorrelatedMessageSubscriptionFilter` field is honoured,
        // including `partitionId` (Integer) and `correlationTime` (DateTime).
        let mut matched: Vec<CorrEntry> = entries
            .into_iter()
            .filter(|e| match filter {
                None => true,
                Some(f) => {
                    query::match_string(&f.correlation_key, &e.correlation_key)
                        && query::match_integer(&f.partition_id, Some(i64::from(e.partition_id)))
                        && query::match_string_opt(&f.business_id, e.business_id.as_deref())
                        && query::match_date_time_ms(
                            &f.correlation_time,
                            Some(e.correlation_time_ms as i64),
                        )
                        && query::match_string(&f.element_id, &e.element_id)
                        // A message-start row (#1300) has no element
                        // instance (0 sentinel): absent to `$exists`.
                        && query::match_element_instance_key_opt(
                            &f.element_instance_key,
                            (e.element_instance_key != 0)
                                .then(|| e.element_instance_key.to_string())
                                .as_deref(),
                        )
                        && query::match_basic_string(&f.message_key, &e.message_key.to_string())
                        && query::match_string(&f.message_name, &e.message_name)
                        && query::match_string(&f.process_definition_id, &e.process_definition_id)
                        && query::match_process_definition_key(
                            &f.process_definition_key,
                            e.process_definition_key.as_deref().unwrap_or(""),
                        )
                        && query::match_process_instance_key(
                            &f.process_instance_key,
                            &e.process_instance_key.to_string(),
                        )
                        && query::match_message_subscription_key(
                            &f.subscription_key,
                            &e.subscription_key.to_string(),
                        )
                        && query::match_string(&f.tenant_id, "<default>")
                }
            })
            .collect();

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::CorrelatedMessageSubscriptionSearchQuerySortRequest| {
                (r.field.clone(), r.order)
            },
        );
        query::sort_items(
            &mut matched,
            &sort,
            |e, field| match field {
                "correlationKey" => query::SortVal::Str(e.correlation_key.clone()),
                "correlationTime" => query::SortVal::Num(e.correlation_time_ms as i128),
                "elementId" => query::SortVal::Str(e.element_id.clone()),
                "elementInstanceKey" => query::SortVal::Num(e.element_instance_key as i128),
                "messageName" => query::SortVal::Str(e.message_name.clone()),
                "partitionId" => query::SortVal::Num(e.partition_id as i128),
                "processDefinitionId" => query::SortVal::Str(e.process_definition_id.clone()),
                "processDefinitionKey" => {
                    query::key_sort_val(e.process_definition_key.as_deref().unwrap_or(""))
                }
                "processInstanceKey" => query::SortVal::Num(e.process_instance_key as i128),
                "subscriptionKey" => query::SortVal::Num(e.subscription_key as i128),
                "tenantId" => query::SortVal::Str("<default>".to_string()),
                "businessId" => query::opt_str_sort_val(e.business_id.as_deref()),
                "messageKey" => query::SortVal::Num(e.message_key as i128),
                _ => query::SortVal::Num(e.message_key as i128),
            },
            // A single published message can fan out to multiple subscriptions,
            // and a non-interrupting boundary subscription correlates repeatedly,
            // so neither key is unique on its own. The composite PK
            // (message_key, subscription_key) is, so tiebreak and page on the pair
            // to keep cursor paging unambiguous and the order stable.
            |e| (e.message_key, e.subscription_key),
        );

        let sorted: Vec<((u64, u64), CorrEntry)> = matched
            .into_iter()
            .map(|e| ((e.message_key, e.subscription_key), e))
            .collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );
        let items: Vec<models::CorrelatedMessageSubscriptionResult> = page
            .items
            .into_iter()
            .map(|e| {
                let correlation_time = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(
                    e.correlation_time_ms as i64,
                )
                .unwrap_or_else(epoch);
                models::CorrelatedMessageSubscriptionResult {
                    business_id: nullable_business_id(e.business_id.clone()),
                    correlation_key: types::Nullable::Present(e.correlation_key),
                    correlation_time,
                    element_id: e.element_id,
                    // A message-start correlation (#1300) is recorded before its
                    // start event activates, so it has no element instance (0).
                    element_instance_key: if e.element_instance_key == 0 {
                        types::Nullable::Null
                    } else {
                        types::Nullable::Present(models::ElementInstanceKey(
                            e.element_instance_key.to_string(),
                        ))
                    },
                    message_key: models::MessageKey(e.message_key.to_string()),
                    message_name: e.message_name,
                    partition_id: e.partition_id,
                    process_definition_id: e.process_definition_id,
                    process_definition_key: e
                        .process_definition_key
                        .map(models::ProcessDefinitionKey)
                        .map_or(types::Nullable::Null, types::Nullable::Present),
                    process_instance_key: models::ProcessInstanceKey(
                        e.process_instance_key.to_string(),
                    ),
                    root_process_instance_key: types::Nullable::Null,
                    subscription_key: models::MessageSubscriptionKey(
                        e.subscription_key.to_string(),
                    ),
                    tenant_id: "<default>".to_string(),
                }
            })
            .collect();

        Ok(
            Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(
                models::CorrelatedMessageSubscriptionSearchQueryResult::new(page.response, items),
            ),
        )
    }
}
