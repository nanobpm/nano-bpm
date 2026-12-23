//! `message_subscriptions` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

use nanobpmn_read_model::query::resources::message_subscriptions as layer;
use nanobpmn_read_model::query::{Op, Predicate, ReadModelError, Value};

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

/// The response a [`NarrowFilter`] answers on a route whose response enum
/// is `$resp`: the 400 asking to narrow the filter, or a generic 500.
macro_rules! narrow_response {
    ($n:expr, $resp:ident) => {
        match $n.into_problem() {
            Ok(p) => $resp::Status400_TheProvidedDataIsNotValid(p),
            Err(p) => $resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p),
        }
    };
}
pub(crate) use narrow_response;

/// The most candidate rows one shard may return for a message-subscription
/// search (ADR 0073). The equality filters are pushed into SQL; a search
/// whose pushed filter still admits more rows fails closed with a 400 asking
/// the caller to narrow it, never a silent full-table load.
const CANDIDATE_BUDGET: usize = 100_000;

/// The equality-pushable part of a message-subscription filter: the
/// candidate value set each indexed column is pinned to (`None` = unpinned).
/// The in-memory matcher still runs over the narrowed rows, so this only
/// has to admit a superset of the true result.
#[derive(Default)]
struct Pushed {
    message_key: Option<Vec<String>>,
    subscription_key: Option<Vec<String>>,
    process_instance_key: Option<Vec<String>>,
    element_instance_key: Option<Vec<String>>,
    element_id: Option<Vec<String>>,
    message_name: Option<Vec<String>>,
    correlation_key: Option<Vec<String>>,
}

/// Equality candidates of a `MessageSubscriptionKeyFilterProperty`
/// (`$eq` / `$in`; any other operator leaves the field unpinned).
fn subscription_key_candidates(
    filter: &Option<models::MessageSubscriptionKeyFilterProperty>,
) -> Option<Vec<String>> {
    use models::MessageSubscriptionKeyFilterProperty as F;
    match filter.as_ref()? {
        F::MessageSubscriptionKey(k) => Some(vec![k.0.clone()]),
        F::AdvancedMessageSubscriptionKeyFilter(a) => match (&a.dollar_eq, &a.dollar_in) {
            (Some(eq), _) => Some(vec![eq.0.clone()]),
            (None, Some(in_)) => Some(in_.iter().map(|k| k.0.clone()).collect()),
            (None, None) => None,
        },
    }
}

impl Pushed {
    fn open(f: Option<&models::MessageSubscriptionFilter>) -> Self {
        let Some(f) = f else {
            return Self::default();
        };
        Self {
            message_key: None,
            subscription_key: subscription_key_candidates(&f.message_subscription_key),
            process_instance_key: query::process_instance_key_candidates(&f.process_instance_key),
            element_instance_key: query::element_instance_key_candidates(&f.element_instance_key),
            // Never pushed: a migration can re-point a subscription's
            // `elementId` without changing its key, so pinning it would hide
            // a still-open subscription from the open-membership check (and
            // pick a stale correlation) in [`ServerImpl::settled_history`].
            // The in-memory matcher applies it after both decisions.
            element_id: None,
            message_name: query::string_candidates(&f.message_name),
            correlation_key: query::string_candidates(&f.correlation_key),
        }
    }

    fn correlated(f: Option<&models::CorrelatedMessageSubscriptionFilter>) -> Self {
        let Some(f) = f else {
            return Self::default();
        };
        Self {
            message_key: query::basic_string_candidates(&f.message_key),
            subscription_key: subscription_key_candidates(&f.subscription_key),
            process_instance_key: query::process_instance_key_candidates(&f.process_instance_key),
            element_instance_key: query::element_instance_key_candidates(&f.element_instance_key),
            element_id: query::string_candidates(&f.element_id),
            message_name: query::string_candidates(&f.message_name),
            correlation_key: query::string_candidates(&f.correlation_key),
        }
    }

    /// Whether an indexed key pins the correlation candidates (#4126): the
    /// primary key's leading `messageKey` or the indexed
    /// `processInstanceKey`, so any order sorts only those keyed rows.
    fn keyed_bound(&self) -> bool {
        self.message_key.is_some() || self.process_instance_key.is_some()
    }

    /// Total candidate values pinned across every field (an upper bound on
    /// the `?` parameters the predicates bind, before the `LIMIT`).
    fn value_count(&self) -> usize {
        [
            &self.message_key,
            &self.subscription_key,
            &self.process_instance_key,
            &self.element_instance_key,
            &self.element_id,
            &self.message_name,
            &self.correlation_key,
        ]
        .iter()
        .map(|c| c.as_ref().map_or(0, Vec::len))
        .fold(0, usize::saturating_add)
    }

    /// The SQL predicates for `subscription_field` naming the
    /// subscription-key field of the target resource. `None` when a key
    /// filter admits no canonical key, so nothing can match.
    fn predicates(
        &self,
        subscription_field: &str,
        with_message_key: bool,
    ) -> Option<Vec<Predicate>> {
        let mut out = Vec::new();
        let keys = |field: &str, c: &Option<Vec<String>>, out: &mut Vec<Predicate>| {
            if let Some(keys) = query::key_candidates(c.clone()) {
                // Engine keys are `u64` stored as their `i64` bits (the
                // store's `key as i64`): a high-partition key is a negative
                // column value and must be pushed with the same cast.
                let vals: Vec<Value> = keys.into_iter().map(stored_key).collect();
                if vals.is_empty() {
                    return false;
                }
                out.push(Predicate::new(field, Op::In, vals));
            }
            true
        };
        let text = |field: &str, c: &Option<Vec<String>>, out: &mut Vec<Predicate>| {
            if let Some(c) = c {
                if c.is_empty() {
                    return false;
                }
                out.push(Predicate::new(
                    field,
                    Op::In,
                    c.iter().cloned().map(Value::Text).collect(),
                ));
            }
            true
        };
        let ok = (!with_message_key || keys("messageKey", &self.message_key, &mut out))
            && keys(subscription_field, &self.subscription_key, &mut out)
            && keys("processInstanceKey", &self.process_instance_key, &mut out)
            && keys("elementInstanceKey", &self.element_instance_key, &mut out)
            && text("elementId", &self.element_id, &mut out)
            && text("messageName", &self.message_name, &mut out)
            && text("correlationKey", &self.correlation_key, &mut out);
        ok.then_some(out)
    }
}

/// The `i64` column value an engine key is stored as (its bits).
fn stored_key(k: u64) -> Value {
    Value::Int(k as i64)
}

/// A shard read that exceeded its row budget, or failed.
#[derive(Debug)]
pub(crate) enum NarrowFilter {
    /// The pushed filter admits more than `budget` rows on one shard: the
    /// caller must narrow it (HTTP 400).
    Budget(usize),
    /// The filter's value lists together exceed the per-statement bound
    /// (`MAX_CANDIDATE_PARAMS`): rejected before any read (HTTP 400).
    TooManyValues(String),
    /// The read model could not be read (HTTP 500, detail logged only).
    Read(ReadModelError),
}

fn narrow(e: ReadModelError) -> NarrowFilter {
    match e {
        ReadModelError::RowBudgetExceeded { budget } => NarrowFilter::Budget(budget),
        ReadModelError::InvalidValue { field, reason } if reason == layer::TOO_MANY_VALUES => {
            NarrowFilter::TooManyValues(field)
        }
        other => NarrowFilter::Read(other),
    }
}

impl NarrowFilter {
    /// The response problem: `Ok` = the 400 asking to narrow the filter,
    /// `Err` = a generic 500 (the underlying failure is logged here, never
    /// echoed to the caller).
    pub(crate) fn into_problem(self) -> Result<models::ProblemDetail, models::ProblemDetail> {
        match self {
            Self::Budget(budget) => Ok(rejection(
                ProblemKind::InvalidArgument,
                format!(
                    "The message subscription filter matches more than {budget} rows; \
                     narrow it with an equality filter (e.g. processInstanceKey or messageName)"
                ),
            )),
            Self::TooManyValues(field) => Ok(rejection(
                ProblemKind::InvalidArgument,
                format!(
                    "The message subscription filter lists too many values in total \
                     (largest list: {field}); split the search into smaller requests"
                ),
            )),
            Self::Read(e) => {
                tracing::error!(error = %e, "message subscription read failed");
                Err(problem(
                    "Message subscription read failed",
                    500,
                    "The message subscription read model could not be read.".to_string(),
                ))
            }
        }
    }
}

/// Groups `items` by the read-model shard owning `key_of(item)`; items whose
/// key no local shard owns are dropped (the per-key lookups they replace
/// answered `None` for them too).
fn by_owning_shard<T>(
    store: &readstore::ReadModel,
    items: impl IntoIterator<Item = T>,
    key_of: impl Fn(&T) -> u64,
) -> Vec<(&ReadStore, Vec<T>)> {
    let mut groups: Vec<(&ReadStore, Vec<T>)> = Vec::new();
    for item in items {
        let Some(shard) = store.shard_for(key_of(&item)) else {
            continue;
        };
        match groups.iter_mut().find(|(s, _)| std::ptr::eq(*s, shard)) {
            Some((_, v)) => v.push(item),
            None => groups.push((shard, vec![item])),
        }
    }
    groups
}

/// The live owning-instance rows of `keys`, read in bounded keyed batches
/// on each owning shard's read connection (no writer lock, no per-key
/// statement). A key whose instance is not projected is absent.
fn instances_by_key(
    store: &readstore::ReadModel,
    keys: impl IntoIterator<Item = u64>,
) -> Result<std::collections::HashMap<u64, readstore::ProcessInstanceRow>, NarrowFilter> {
    let unique: std::collections::BTreeSet<u64> = keys.into_iter().collect();
    let mut out = std::collections::HashMap::with_capacity(unique.len());
    for (shard, keys) in by_owning_shard(store, unique, |k| *k) {
        let rows = shard
            .with_read_conn(|c| layer::process_instances_by_keys(c, &keys))
            .map_err(narrow)?;
        out.extend(rows.into_iter().map(|r| (r.key, r)));
    }
    Ok(out)
}

/// The consumption-time definition snapshots (#2045) of `correlations`
/// (`(instance_key, message_key, subscription_key)`), read in bounded
/// batches on the shard owning each instance, where the snapshot is written
/// (`snapshot_correlation_definition`). A legacy correlation without one is
/// absent and falls back to the instance's current definition.
fn correlation_snapshots(
    store: &readstore::ReadModel,
    correlations: impl IntoIterator<Item = (u64, u64, u64)>,
) -> Result<std::collections::HashMap<(u64, u64), String>, NarrowFilter> {
    let mut out = std::collections::HashMap::new();
    for (shard, group) in by_owning_shard(store, correlations, |c| c.0) {
        let pairs: Vec<(u64, u64)> = group.iter().map(|&(_, m, s)| (m, s)).collect();
        out.extend(
            shard
                .with_read_conn(|c| layer::correlation_definitions(c, &pairs))
                .map_err(narrow)?,
        );
    }
    Ok(out)
}

/// The deployed definitions among `keys`, batched on the definition shards'
/// read connections (#3883: never a full definition load under the writer
/// lock). A key with no deployed definition is absent, so callers keep
/// their missing-definition fallback.
fn definitions_by_key(
    store: &readstore::ReadModel,
    keys: impl IntoIterator<Item = u64>,
) -> Result<std::collections::HashMap<u64, readstore::ProcessDefinitionRow>, NarrowFilter> {
    let unique: Vec<u64> = keys
        .into_iter()
        .collect::<std::collections::BTreeSet<u64>>()
        .into_iter()
        .collect();
    if unique.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    Ok(store
        .process_definitions_by_keys(&unique)
        .map_err(narrow)?
        .into_iter()
        .map(|d| (d.key, d))
        .collect())
}

/// The definitions referenced by correlations: each consumption-time
/// snapshot key (#2045) and each owning instance's current definition key.
/// Unparseable keys reference nothing (they fall back like a missing one).
fn correlation_definitions<'a>(
    store: &readstore::ReadModel,
    snapshots: impl IntoIterator<Item = &'a String>,
    instances: impl IntoIterator<Item = &'a readstore::ProcessInstanceRow>,
) -> Result<std::collections::HashMap<u64, readstore::ProcessDefinitionRow>, NarrowFilter> {
    definitions_by_key(
        store,
        snapshots
            .into_iter()
            .filter_map(|k| k.parse::<u64>().ok())
            .chain(
                instances
                    .into_iter()
                    .filter_map(|i| i.process_definition_key.parse::<u64>().ok()),
            ),
    )
}

/// The subset of `keys` that are open subscriptions on any shard, by keyed
/// lookup on the read connections (#3883: a `CORRELATED`-only search checks
/// open membership instead of spending its budget on open rows).
fn open_subscription_keys(
    store: &readstore::ReadModel,
    keys: &[u64],
) -> Result<std::collections::HashSet<u64>, NarrowFilter> {
    let mut out = std::collections::HashSet::new();
    if keys.is_empty() {
        return Ok(out);
    }
    for (_, shard) in store.shards() {
        out.extend(
            shard
                .with_read_conn(|c| layer::open_subscription_keys(c, keys))
                .map_err(narrow)?,
        );
    }
    Ok(out)
}

/// How [`ServerImpl::settled_history`] decides that a subscription is still
/// open (and so not `CORRELATED`).
enum OpenMembership<'a> {
    /// The open rows were read under the same pins: this is their key set.
    Read(&'a std::collections::HashSet<u64>),
    /// The open rows were not read (the state filter excludes `CREATED`):
    /// look each history candidate up by key.
    Lookup,
}

impl ServerImpl {
    /// The retained message subscriptions (instance-scoped `PROCESS_EVENT` and
    /// definition-scoped `START_EVENT` rows) matching a Zeebe
    /// `MessageSubscriptionFilter`. The single source for
    /// `searchMessageSubscriptions` and
    /// `getProcessDefinitionMessageSubscriptionStatistics`, so both always see
    /// the same rows for the same filter.
    ///
    /// The statistics route is not a family search route (ADR 0073 seam (c));
    /// it keeps its pre-migration unbounded reach until remove-loaders-guard
    /// bounds it, so it reads through the same pushed-down path with an
    /// effectively unlimited budget.
    pub(crate) fn matched_message_subscriptions(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        history: SubscriptionHistory,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        let mut pushed = Pushed::open(filter);
        // No search budget applies here, so a filter whose lists cannot be
        // bound in one statement (with the `LIMIT` slot) is not an error:
        // read unpinned and let the in-memory matcher (which always runs)
        // apply the whole filter. Only the search routes reject it (400).
        if pushed.value_count().saturating_add(1) > layer::MAX_CANDIDATE_PARAMS {
            pushed = Pushed::default();
        }
        self.matched_with(filter, pushed, history, usize::MAX)
    }

    /// [`Self::matched_message_subscriptions`] under an explicit per-shard
    /// row `budget` (ADR 0073): the equality filters are pushed into SQL on
    /// every shard, only the matching rows are read, and their owning
    /// instances are looked up by key (no full instance load).
    pub(crate) fn matched_message_subscriptions_within(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        history: SubscriptionHistory,
        budget: usize,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        self.matched_with(filter, Pushed::open(filter), history, budget)
    }

    fn matched_with(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        pushed: Pushed,
        history: SubscriptionHistory,
        budget: usize,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        // A type filter that excludes a source skips its reads entirely, so
        // an over-budget source the filter can never return cannot fail the
        // search (the same matcher the row filter below applies).
        let wants_type = |t: models::MessageSubscriptionTypeEnum| {
            filter.is_none_or(|f| {
                query::match_message_subscription_type(&f.message_subscription_type, &t.to_string())
            })
        };
        let wants_state = |s: models::MessageSubscriptionStateEnum| {
            filter.is_none_or(|f| {
                query::match_message_subscription_state(
                    &f.message_subscription_state,
                    &s.to_string(),
                )
            })
        };
        // Open and start rows are all `CREATED`: a state filter excluding it
        // skips both reads (the same matcher the row filter below applies,
        // so skipping is exact), and the settled history checks open
        // membership by key instead (#3883).
        let wants_created = wants_state(models::MessageSubscriptionStateEnum::Created);
        let wants_process_events = wants_type(models::MessageSubscriptionTypeEnum::ProcessEvent);
        let wants_start_events =
            wants_created && wants_type(models::MessageSubscriptionTypeEnum::StartEvent);
        let pinned = if wants_process_events && wants_created {
            pushed.predicates("messageSubscriptionKey", false)
        } else {
            None
        };
        let subs = match pinned {
            None => Vec::new(),
            Some(preds) => {
                let mut subs = Vec::new();
                for (_, shard) in self.store.shards() {
                    subs.extend(
                        shard
                            .with_read_conn(|c| layer::open_subscriptions(c, preds.clone(), budget))
                            .map_err(narrow)?,
                    );
                }
                subs
            }
        };
        // START_EVENT rows (#1499): a budgeted read-connection read per
        // shard with the `messageName` filter pushed into SQL (#3883).
        let start_subs = if wants_start_events {
            let mut start = Vec::new();
            for (_, shard) in self.store.shards() {
                start.extend(
                    shard
                        .with_read_conn(|c| {
                            layer::message_start_subscriptions(
                                c,
                                pushed.message_name.as_deref(),
                                budget,
                            )
                        })
                        .map_err(narrow)?,
                );
            }
            start
        } else {
            Vec::new()
        };

        // Resolve process-definition attributes by joining to the owning instance
        // (PROCESS_EVENT rows, looked up by key) or directly to the deployed
        // definition (START_EVENT rows, only the referenced keys).
        let instances = instances_by_key(&self.store, subs.iter().map(|s| s.instance_key))?;
        let by_definition_key = definitions_by_key(
            &self.store,
            start_subs.iter().map(|s| s.process_definition_key),
        )?;

        let type_str = msg_sub_type_str;
        // Every open subscription key, collected BEFORE the instance join drops
        // rows whose instance is not yet visible: the settled-history exclusion
        // must cover all open subscriptions, or an instance that becomes
        // visible mid-read would surface a still-open one as `CORRELATED`.
        let open_keys: std::collections::HashSet<u64> =
            subs.iter().map(|s| s.subscription_key).collect();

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
                let inst = instances.get(&sub.instance_key)?;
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
            && wants_process_events
            && wants_state(models::MessageSubscriptionStateEnum::Correlated);
        if wants_history {
            let membership = if wants_created {
                OpenMembership::Read(&open_keys)
            } else {
                OpenMembership::Lookup
            };
            let history = self.settled_history(&pushed, membership, budget)?;
            entries.extend(history);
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
        Ok(entries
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
            .collect())
    }

    /// The correlation rows matching `pushed` on every shard, in shard then
    /// projection (`rowid`) order, under `budget` per shard.
    fn correlation_rows(
        &self,
        pushed: &Pushed,
        with_message_key: bool,
        budget: usize,
        instance_scoped_only: bool,
    ) -> Result<Vec<readstore::CorrelatedMessageSubscriptionRow>, NarrowFilter> {
        let Some(preds) = pushed.predicates("subscriptionKey", with_message_key) else {
            return Ok(Vec::new());
        };
        let mut rows = Vec::new();
        for (_, shard) in self.store.shards() {
            rows.extend(
                shard
                    .with_read_conn(|c| {
                        layer::correlations(c, preds.clone(), budget, instance_scoped_only)
                    })
                    .map_err(narrow)?,
            );
        }
        Ok(rows)
    }

    /// The settled (`CORRELATED`) instance-scoped subscriptions (#3211),
    /// derived from the correlation history: Camunda keeps a correlated
    /// subscription searchable, while Nano's `message_subscriptions` table
    /// holds only open ones. One row per subscription key that is no longer
    /// open (a still-open one, such as a non-interrupting boundary that
    /// correlated, stays `CREATED`), carrying its latest correlation.
    /// Message-start correlations (no element instance) are skipped: their
    /// subscription is the definition-scoped `START_EVENT` row, which stays
    /// open. The definition is the one the instance ran when it consumed the
    /// message (#2045). A subscription deleted without correlating is not
    /// materialised.
    ///
    /// `pushed` pins only attributes that are constant per subscription
    /// (subscription, instance, element instance, message name, correlation
    /// key; never `elementId`, which a migration can re-point), and the same
    /// pins narrowed `open`, so narrowing the history before checking open
    /// membership and picking each subscription's latest row is exact.
    fn settled_history(
        &self,
        pushed: &Pushed,
        membership: OpenMembership<'_>,
        budget: usize,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        let rows = self.correlation_rows(pushed, false, budget, true)?;
        let looked_up;
        let open_keys = match membership {
            OpenMembership::Read(keys) => keys,
            OpenMembership::Lookup => {
                let candidates: Vec<u64> = rows
                    .iter()
                    .map(|r| r.subscription_key)
                    .collect::<std::collections::BTreeSet<u64>>()
                    .into_iter()
                    .collect();
                looked_up = open_subscription_keys(&self.store, &candidates)?;
                &looked_up
            }
        };
        let mut latest: std::collections::BTreeMap<
            u64,
            readstore::CorrelatedMessageSubscriptionRow,
        > = std::collections::BTreeMap::new();
        for row in rows {
            if row.element_instance_key == 0 || open_keys.contains(&row.subscription_key) {
                continue;
            }
            // Rows arrive in durable journal (projection) order: every
            // correlation of one subscription is projected on that
            // subscription's shard, and each shard returns its rows in insert
            // (`rowid`) order. So the last row seen is the latest correlation.
            // Timestamps cannot order them (a projected batch shares one), nor
            // can message keys (they encode the minting partition).
            latest.insert(row.subscription_key, row);
        }
        let instances = instances_by_key(&self.store, latest.values().map(|r| r.instance_key))?;
        let snapshots = correlation_snapshots(
            &self.store,
            latest
                .values()
                .map(|r| (r.instance_key, r.message_key, r.subscription_key)),
        )?;
        let definitions =
            correlation_definitions(&self.store, snapshots.values(), instances.values())?;
        let definition_ids: std::collections::HashMap<String, &str> = definitions
            .values()
            .map(|d| (d.key.to_string(), d.process_id.as_str()))
            .collect();
        let versions: std::collections::HashMap<String, i32> = definitions
            .values()
            .map(|d| (d.key.to_string(), d.version))
            .collect();
        let mut out = Vec::with_capacity(latest.len());
        for row in latest.into_values() {
            let Some(inst) = instances.get(&row.instance_key) else {
                continue;
            };
            let snapshot = snapshots.get(&(row.message_key, row.subscription_key));
            let (process_definition_id, process_definition_key) =
                correlation_definition_attribution(
                    snapshot,
                    &definition_ids,
                    &inst.process_definition_id,
                    &inst.process_definition_key,
                );
            let process_definition_version = versions
                .get(&process_definition_key)
                .copied()
                .unwrap_or(inst.version);
            out.push(MsgSubEntry {
                subscription_key: row.subscription_key,
                process_definition_id,
                process_definition_key: Some(process_definition_key),
                process_instance_key: Some(row.instance_key),
                element_id: row.element_id,
                element_instance_key: Some(row.element_instance_key),
                last_updated_ms: row.correlation_time_ms,
                message_name: row.message_name,
                correlation_key: Some(row.correlation_key),
                process_definition_version: Some(process_definition_version),
                // The subscription's opening-time business ID (the
                // subscription contract), not the instance's value when the
                // message correlated; a pre-upgrade row that never captured
                // it falls back to the correlation-time value.
                business_id: row.subscription_business_id.unwrap_or(row.business_id),
                tool_name: None,
                tool_properties: std::collections::HashMap::new(),
                is_start_event: false,
                state: models::MessageSubscriptionStateEnum::Correlated,
            });
        }
        Ok(out)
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
        let mut matched = match self.matched_message_subscriptions_within(
            filter,
            SubscriptionHistory::Include,
            CANDIDATE_BUDGET,
        ) {
            Ok(m) => m,
            Err(n) => return Ok(narrow_response!(n, Resp)),
        };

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
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::CorrelatedMessageSubscriptionSearchQuerySortRequest| {
                (r.field.clone(), r.order)
            },
        );
        let page_request = body.as_ref().and_then(|q| q.page.as_ref());
        let pushed = Pushed::correlated(filter);
        // A sort the history can be walked in (#4126) reads only the page's
        // candidates; any other sort (a joined attribute, several keys) keeps
        // the bounded in-memory reference path. The walk is taken only where
        // it never sorts the whole history: an order an existing index
        // serves, or any native order under a keyed filter that bounds the
        // candidates. Every other unfiltered order keeps the bounded path
        // (and its 400 above the candidate budget).
        // The walk's cursor seek binds extra parameters: a filter list that
        // leaves no room for them keeps the reference path, which accepts it.
        let read = match correlated_walk_order(&sort)
            .filter(|(order, _)| walk_admitted(*order, &pushed))
        {
            Some(walk_order) => self.correlated_page_walked(
                filter,
                &pushed,
                &sort,
                walk_order,
                page_request,
                CANDIDATE_BUDGET,
            ),
            None => self.correlated_page_in_memory(filter, &pushed, &sort, page_request),
        };
        let page = match read {
            Ok(page) => page,
            Err(CorrPageError::Narrow(n)) => return Ok(narrow_response!(n, Resp)),
            Err(CorrPageError::Cursor(e)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    crate::invalid_cursor_problem(&e),
                ));
            }
        };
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

/// One correlation as `searchCorrelatedMessageSubscriptions` reports it:
/// the history row joined to its owning instance and consumption-time
/// definition (#2045).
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

/// The unique page key of a correlation. A single published message can fan
/// out to multiple subscriptions, and a non-interrupting boundary
/// subscription correlates repeatedly, so neither key is unique on its own.
/// The composite PK `(message_key, subscription_key)` is, so ties break and
/// cursors page on the pair.
fn corr_key(e: &CorrEntry) -> (u64, u64) {
    (e.message_key, e.subscription_key)
}

/// Every Zeebe `CorrelatedMessageSubscriptionFilter` field, including
/// `partitionId` (Integer) and `correlationTime` (DateTime): the reference
/// matcher both read paths apply.
fn corr_matches(
    filter: Option<&models::CorrelatedMessageSubscriptionFilter>,
    e: &CorrEntry,
) -> bool {
    let Some(f) = filter else {
        return true;
    };
    query::match_string(&f.correlation_key, &e.correlation_key)
        && query::match_integer(&f.partition_id, Some(i64::from(e.partition_id)))
        && query::match_string_opt(&f.business_id, e.business_id.as_deref())
        && query::match_date_time_ms(&f.correlation_time, Some(e.correlation_time_ms as i64))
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

/// Whether `filter` names a field joined from the correlation's definition
/// (`processDefinitionId` / `processDefinitionKey`), so matching needs the
/// hydrated entry rather than [`ServerImpl::correlated_entries_unhydrated`].
fn filter_needs_definition(filter: Option<&models::CorrelatedMessageSubscriptionFilter>) -> bool {
    filter.is_some_and(|f| f.process_definition_id.is_some() || f.process_definition_key.is_some())
}

/// The reference sort value of `field` for `e`.
fn corr_sort_val(e: &CorrEntry, field: &str) -> query::SortVal {
    match field {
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
    }
}

/// Sorts `entries` in the reference order (the single order both read paths
/// page in).
fn sort_corr_entries(entries: &mut [CorrEntry], sort: &[query::SortKey]) {
    query::sort_items(entries, sort, corr_sort_val, corr_key);
}

/// The history order a correlated search sorted by `sort` can be walked in
/// (#4126): unsorted (the reference order is then `(messageKey,
/// subscriptionKey)`, exactly a `messageKey` walk) or one native column.
/// `None` for a joined attribute (`processDefinitionId` / `Key`, from the
/// consumption-time snapshot), a computed or constant one, or several keys:
/// those keep the bounded in-memory path.
fn correlated_walk_order(sort: &[query::SortKey]) -> Option<(layer::CorrelationOrder, bool)> {
    match sort {
        [] => Some((layer::CorrelationOrder::MessageKey, false)),
        [k] => layer::CorrelationOrder::from_field(&k.field).map(|o| (o, k.descending)),
        _ => None,
    }
}

/// Whether a correlated search filtered by `pushed` walks the history in
/// `order` (#4126) rather than taking the bounded reference path: only when
/// the walk never sorts the whole history (an index-served order, or a
/// keyed filter bounding the candidates) and its cursor seek still fits the
/// parameter bound.
fn walk_admitted(order: layer::CorrelationOrder, pushed: &Pushed) -> bool {
    (order.index_served() || pushed.keyed_bound())
        && pushed
            .value_count()
            .saturating_add(order.seek_params())
            .saturating_add(1)
            <= layer::MAX_CANDIDATE_PARAMS
}

/// Rows read by the first ordered chunk of a walked correlated search; each
/// later chunk doubles, so an order no index serves re-sorts its candidates
/// a logarithmic number of times, never once per page row.
const WALK_CHUNK: usize = 256;

/// A correlated search page and its response envelope.
struct CorrPage {
    items: Vec<CorrEntry>,
    response: models::SearchQueryPageResponse,
}

/// Why a correlated search page could not be read.
enum CorrPageError {
    Narrow(NarrowFilter),
    Cursor(query::InvalidCursor),
}

impl From<NarrowFilter> for CorrPageError {
    fn from(n: NarrowFilter) -> Self {
        Self::Narrow(n)
    }
}

/// One ordered walk over the correlation history of one shard.
struct CorrWalk<'a> {
    filter: Option<&'a models::CorrelatedMessageSubscriptionFilter>,
    predicates: &'a [Predicate],
    order: layer::CorrelationOrder,
    descending: bool,
    backwards: bool,
    /// Rows read per shard at most (plus one probe row).
    budget: usize,
}

/// What a walk found on one shard.
struct WalkOut {
    /// The first matches, in walk order.
    kept: Vec<CorrEntry>,
    /// Matches counted (at least `kept.len()`).
    counted: usize,
    /// The walk stopped at the row budget after keeping what it needed: more
    /// matches may exist beyond `counted`.
    budget_stopped: bool,
}

/// The page window a correlated search request asks for.
enum CorrWindow {
    /// `limit` rows after skipping `start` matches, from the first row or
    /// strictly after the `after` cursor row.
    Forward {
        after: Option<(u64, u64)>,
        start: usize,
        limit: usize,
    },
    /// The `limit` matches immediately before the `before` cursor row.
    Backward { before: (u64, u64), limit: usize },
}

fn corr_window(
    page: Option<&models::SearchQueryPageRequest>,
) -> Result<CorrWindow, query::InvalidCursor> {
    use models::SearchQueryPageRequest as P;
    if let Some(P::CursorBackwardPagination(p)) = page {
        let before = query::decode_page_cursor("before", p.before.as_deref(), |c| {
            <(u64, u64) as query::CursorKey>::decode(c)
        })?;
        // The same clamp as every page request; without a cursor a backward
        // page is the first `limit` rows, as `query::paginate` serves it.
        let mut limit_page = models::LimitPagination::new();
        limit_page.limit = p.limit;
        let (_, limit) =
            query::positional_window(Some(&P::LimitPagination(limit_page))).unwrap_or((0, 0));
        return Ok(match before {
            Some(before) => CorrWindow::Backward { before, limit },
            None => CorrWindow::Forward {
                after: None,
                start: 0,
                limit,
            },
        });
    }
    if let Some((after, limit)) = query::keyset_window::<(u64, u64)>(page)? {
        return Ok(CorrWindow::Forward {
            after,
            start: 0,
            limit,
        });
    }
    let (start, limit) = query::positional_window(page).unwrap_or((0, 0));
    Ok(CorrWindow::Forward {
        after: None,
        start,
        limit,
    })
}

impl ServerImpl {
    /// The correlation `rows` joined to their owning instances and
    /// consumption-time definitions (#2045), in `rows` order. A correlation
    /// whose owning instance is not projected is skipped (eventual
    /// consistency / shard ordering, or retention eviction):
    /// `processDefinitionId` and `processDefinitionKey` are required result
    /// fields, so the row surfaces only once its instance join resolves.
    fn correlated_entries(
        &self,
        rows: Vec<readstore::CorrelatedMessageSubscriptionRow>,
    ) -> Result<Vec<CorrEntry>, NarrowFilter> {
        let instances = instances_by_key(&self.store, rows.iter().map(|r| r.instance_key))?;
        let snapshots = correlation_snapshots(
            &self.store,
            rows.iter()
                .map(|r| (r.instance_key, r.message_key, r.subscription_key)),
        )?;
        let definitions =
            correlation_definitions(&self.store, snapshots.values(), instances.values())?;
        let definition_ids: std::collections::HashMap<String, &str> = definitions
            .values()
            .map(|d| (d.key.to_string(), d.process_id.as_str()))
            .collect();
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let Some(inst) = instances.get(&row.instance_key) else {
                continue;
            };
            // The definition the instance ran when it CONSUMED the message
            // (#2045); the current-instance join is only the fallback for
            // rows projected before the snapshot existed.
            let snapshot = snapshots.get(&(row.message_key, row.subscription_key));
            let (process_definition_id, process_definition_key) =
                correlation_definition_attribution(
                    snapshot,
                    &definition_ids,
                    &inst.process_definition_id,
                    &inst.process_definition_key,
                );
            entries.push(CorrEntry {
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
            });
        }
        Ok(entries)
    }

    /// The correlation `rows` whose owning instance is projected, joined
    /// only to that instance's presence (#4151): the count-only rows of a
    /// walk whose filter names no joined definition field. The definition
    /// fields are left empty, so the result must only be matched by a
    /// filter for which [`filter_needs_definition`] is false, and never
    /// returned. Keeps exactly the rows [`Self::correlated_entries`] keeps.
    fn correlated_entries_unhydrated(
        &self,
        rows: Vec<readstore::CorrelatedMessageSubscriptionRow>,
    ) -> Result<Vec<CorrEntry>, NarrowFilter> {
        let instances = instances_by_key(&self.store, rows.iter().map(|r| r.instance_key))?;
        Ok(rows
            .into_iter()
            .filter(|row| instances.contains_key(&row.instance_key))
            .map(|row| CorrEntry {
                message_key: row.message_key,
                subscription_key: row.subscription_key,
                process_definition_id: String::new(),
                process_definition_key: None,
                process_instance_key: row.instance_key,
                element_id: row.element_id,
                element_instance_key: row.element_instance_key,
                message_name: row.message_name,
                correlation_key: row.correlation_key,
                correlation_time_ms: row.correlation_time_ms,
                partition_id: row.partition_id,
                business_id: row.business_id,
            })
            .collect())
    }

    /// The reference path: every candidate under the per-shard budget,
    /// joined, matched, sorted and paged in memory. Serves the sorts no
    /// history walk orders ([`correlated_walk_order`]).
    fn correlated_page_in_memory(
        &self,
        filter: Option<&models::CorrelatedMessageSubscriptionFilter>,
        pushed: &Pushed,
        sort: &[query::SortKey],
        page: Option<&models::SearchQueryPageRequest>,
    ) -> Result<CorrPage, CorrPageError> {
        let rows = self.correlation_rows(pushed, true, CANDIDATE_BUDGET, false)?;
        let mut matched: Vec<CorrEntry> = self
            .correlated_entries(rows)?
            .into_iter()
            .filter(|e| corr_matches(filter, e))
            .collect();
        sort_corr_entries(&mut matched, sort);
        let sorted: Vec<((u64, u64), CorrEntry)> =
            matched.into_iter().map(|e| (corr_key(&e), e)).collect();
        let page = query::paginate(sorted, page).map_err(CorrPageError::Cursor)?;
        Ok(CorrPage {
            items: page.items,
            response: page.response,
        })
    }

    /// Walks `shard`'s history in `walk` order strictly after `from`, in
    /// bounded chunks, checking the residual filter over each chunk: keeps
    /// the first `keep` matches and counts matches up to `count_upto` (at
    /// least `keep`). Reads at most [`CANDIDATE_BUDGET`] rows; running out
    /// before `keep` matches is the caller's 400 (narrow the filter), after
    /// it only bounds the count.
    fn walk_correlations(
        &self,
        shard: &ReadStore,
        walk: &CorrWalk<'_>,
        from: Option<readstore::CorrelatedMessageSubscriptionRow>,
        keep: usize,
        count_upto: usize,
    ) -> Result<WalkOut, NarrowFilter> {
        let mut pos = from;
        let mut out = WalkOut {
            kept: Vec::new(),
            counted: 0,
            budget_stopped: false,
        };
        let mut scanned = 0usize;
        let mut chunk = WALK_CHUNK;
        // Up to `budget + 1` rows are read: the extra row is only a probe
        // that another candidate exists, so a shard holding exactly
        // `budget` candidates is served (and counted) exactly, as the
        // reference path serves it.
        let reach = walk.budget.saturating_add(1);
        while out.counted < count_upto.max(keep) {
            let n = chunk.min(reach.saturating_sub(scanned));
            let mut rows = shard
                .with_read_conn(|c| {
                    layer::correlations_in_order(
                        c,
                        walk.predicates,
                        walk.order,
                        walk.descending,
                        walk.backwards,
                        pos.as_ref(),
                        (n, walk.budget),
                    )
                })
                .map_err(narrow)?;
            let exhausted = rows.len() < n;
            let in_budget = walk.budget.saturating_sub(scanned);
            let over = rows.len() > in_budget;
            rows.truncate(in_budget);
            scanned = scanned.saturating_add(rows.len());
            pos = rows.last().cloned();
            // Count-only chunks skip the definition hydration when the
            // filter cannot observe it (#4151).
            let entries = if out.kept.len() >= keep && !filter_needs_definition(walk.filter) {
                self.correlated_entries_unhydrated(rows)?
            } else {
                self.correlated_entries(rows)?
            };
            for e in entries {
                if !corr_matches(walk.filter, &e) {
                    continue;
                }
                out.counted += 1;
                if out.kept.len() < keep {
                    out.kept.push(e);
                }
            }
            if over {
                // A candidate beyond the budget exists.
                if out.kept.len() < keep {
                    return Err(NarrowFilter::Budget(walk.budget));
                }
                out.budget_stopped = true;
                break;
            }
            if exhausted {
                break;
            }
            chunk = chunk.saturating_mul(2);
        }
        Ok(out)
    }

    /// The history row a correlated-search cursor names, if it still exists
    /// and still matches the filter. Like the in-memory path (which looks the
    /// cursor up among the matches), a cursor whose row is gone or no longer
    /// matches is rejected, never restarted at the first page.
    fn correlated_cursor_row(
        &self,
        filter: Option<&models::CorrelatedMessageSubscriptionFilter>,
        (message_key, subscription_key): (u64, u64),
        field: &'static str,
    ) -> Result<readstore::CorrelatedMessageSubscriptionRow, CorrPageError> {
        for (_, shard) in self.store.shards() {
            let row = shard
                .with_read_conn(|c| layer::correlation_by_key(c, message_key, subscription_key))
                .map_err(narrow)?;
            let Some(row) = row else {
                continue;
            };
            let matches = self
                .correlated_entries(vec![row.clone()])?
                .first()
                .is_some_and(|e| corr_matches(filter, e));
            if matches {
                return Ok(row);
            }
        }
        Err(CorrPageError::Cursor(query::InvalidCursor { field }))
    }

    /// The paged keyed read (#4126): each shard walks its history in the
    /// requested order from the cursor position, checks the residual filter
    /// in bounded chunks and stops once it holds the page; the per-shard
    /// pages merge in the reference order. The candidate budget therefore
    /// applies after the cursor, not to the whole filter. The total is
    /// counted by the same walk from the first row, up to `budget` per shard
    /// (beyond it, a lower bound with `hasMoreTotalItems`). Page-for-page identical to
    /// [`Self::correlated_page_in_memory`] wherever that one answers.
    fn correlated_page_walked(
        &self,
        filter: Option<&models::CorrelatedMessageSubscriptionFilter>,
        pushed: &Pushed,
        sort: &[query::SortKey],
        (order, descending): (layer::CorrelationOrder, bool),
        page: Option<&models::SearchQueryPageRequest>,
        budget: usize,
    ) -> Result<CorrPage, CorrPageError> {
        let window = corr_window(page).map_err(CorrPageError::Cursor)?;
        let Some(predicates) = pushed.predicates("subscriptionKey", true) else {
            // No row can match, so no cursor row can either.
            return match window {
                CorrWindow::Forward { after: Some(_), .. } => {
                    Err(CorrPageError::Cursor(query::InvalidCursor {
                        field: "after",
                    }))
                }
                CorrWindow::Backward { .. } => Err(CorrPageError::Cursor(query::InvalidCursor {
                    field: "before",
                })),
                CorrWindow::Forward { .. } => Ok(CorrPage {
                    items: Vec::new(),
                    response: query::page_response::<(u64, u64)>(0, None, None),
                }),
            };
        };
        if predicates
            .iter()
            .map(|p| p.values.len())
            .fold(0, usize::saturating_add)
            .saturating_add(order.seek_params())
            .saturating_add(1)
            > layer::MAX_CANDIDATE_PARAMS
        {
            let field = predicates
                .iter()
                .max_by_key(|p| p.values.len())
                .map(|p| p.field.clone())
                .unwrap_or_default();
            return Err(NarrowFilter::TooManyValues(field).into());
        }
        let shards: Vec<std::sync::Arc<ReadStore>> =
            self.store.shards().into_iter().map(|(_, s)| s).collect();
        let walk = |backwards: bool| CorrWalk {
            filter,
            predicates: &predicates,
            order,
            descending,
            backwards,
            budget,
        };
        // (from, backwards, keep, whether this walk also counts the total)
        let (from, backwards, keep, counts) = match window {
            CorrWindow::Forward {
                after: None,
                start,
                limit,
            } => (None, false, start.saturating_add(limit), true),
            CorrWindow::Forward {
                after: Some(k),
                limit,
                ..
            } => (
                Some(self.correlated_cursor_row(filter, k, "after")?),
                false,
                limit,
                false,
            ),
            CorrWindow::Backward { before, limit } => (
                Some(self.correlated_cursor_row(filter, before, "before")?),
                true,
                limit,
                false,
            ),
        };
        // Every shard counts under its own budget, exactly as the reference
        // path reads each shard under its own budget, and the counts sum
        // unclipped: a shard that stopped at its budget makes the total a
        // lower bound (`hasMoreTotalItems`) instead of failing the page.
        let mut found = Vec::new();
        let mut total = 0usize;
        let mut capped = false;
        for shard in &shards {
            let count_upto = if counts {
                budget.saturating_add(1)
            } else {
                keep
            };
            let out =
                self.walk_correlations(shard, &walk(backwards), from.clone(), keep, count_upto)?;
            if counts {
                total = total.saturating_add(out.counted);
                capped |= out.budget_stopped;
            }
            found.extend(out.kept);
        }
        if !counts {
            for shard in &shards {
                let out =
                    self.walk_correlations(shard, &walk(false), None, 0, budget.saturating_add(1))?;
                total = total.saturating_add(out.counted);
                capped |= out.budget_stopped;
            }
        }
        sort_corr_entries(&mut found, sort);
        let items: Vec<CorrEntry> = match window {
            CorrWindow::Forward { start, limit, .. } => {
                found.into_iter().skip(start).take(limit).collect()
            }
            CorrWindow::Backward { limit, .. } => {
                let skip = found.len().saturating_sub(limit);
                found.into_iter().skip(skip).collect()
            }
        };
        let mut response = query::page_response(
            i64::try_from(total).unwrap_or(i64::MAX),
            items.first().map(corr_key),
            items.last().map(corr_key),
        );
        response.has_more_total_items = capped;
        Ok(CorrPage { items, response })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_filter(json: serde_json::Value) -> models::MessageSubscriptionFilter {
        serde_json::from_value(json).unwrap()
    }

    fn pushed_values(preds: &[Predicate], field: &str) -> Option<Vec<Value>> {
        preds
            .iter()
            .find(|p| p.field == field)
            .map(|p| p.values.clone())
    }

    /// Seeds correlation history (and owning instances, one deliberately
    /// missing) on the server's first read-model shard.
    fn seed_correlations(server: &ServerImpl) {
        let shards = server.store.shards();
        let (_, shard) = shards.first().expect("a shard");
        shard
            .with_read_conn(|c| {
                for i in 0..6i64 {
                    c.execute(
                        "INSERT INTO process_instances (key, process_id, \
                         process_definition_id, process_definition_key, version, state, \
                         start_date_ms, has_incident, tags) \
                         VALUES (?1, ?2, ?2, ?3, 1, 0, 0, 0, '[]')",
                        nanobpmn_read_model::query::rusqlite::params![
                            100 + i,
                            format!("proc{}", i % 3),
                            (900 + i).to_string()
                        ],
                    )?;
                }
                let high = ((5000u64 << 51) | 3) as i64;
                for i in 0..90i64 {
                    // Instance 106 is never projected: its rows are hidden.
                    let message_key = if i % 17 == 0 { high + i } else { 2000 + i % 23 };
                    c.execute(
                        "INSERT INTO correlated_message_subscriptions (message_key, \
                         subscription_key, instance_key, element_instance_key, element_id, \
                         message_name, correlation_key, correlation_time_ms, partition_id, \
                         business_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                        nanobpmn_read_model::query::rusqlite::params![
                            message_key,
                            if i % 13 == 0 {
                                high - i
                            } else {
                                1000 + (i * 7) % 90
                            },
                            100 + i % 7,
                            if i % 11 == 0 { 0 } else { 500 + i % 9 },
                            format!("el{}", i % 4),
                            format!("msg{}", i % 3),
                            format!("ck{}", i % 5),
                            i % 10,
                            1 + i % 3,
                            (i % 2 == 0).then(|| format!("b{}", i % 4)),
                        ],
                    )?;
                }
                Ok(())
            })
            .expect("seed");
    }

    fn page_keys(p: &CorrPage) -> Vec<(u64, u64)> {
        p.items.iter().map(corr_key).collect()
    }

    fn cursor(c: &types::Nullable<String>) -> Option<String> {
        match c {
            types::Nullable::Present(s) => Some(s.clone()),
            types::Nullable::Null => None,
        }
    }

    /// #4126: the paged keyed read (history walked in order from the cursor,
    /// residual filter checked per chunk) returns exactly the reference
    /// in-memory page, cursors and total for every walkable sort, filters
    /// with and without residual parts, forward / offset / backward pages,
    /// high-partition keys and rows whose instance is not projected.
    /// #4126 review: an unfiltered search walks only the orders an index
    /// serves (the default `messageKey` and `processInstanceKey`); every
    /// other order keeps the bounded reference path unless a keyed filter
    /// (`messageKey` / `processInstanceKey`) bounds the candidates.
    #[test]
    fn only_index_served_or_keyed_walks_are_admitted() {
        let unfiltered = Pushed::default();
        let keyed = |json: serde_json::Value| {
            Pushed::correlated(Some(&serde_json::from_value(json).unwrap()))
        };
        let by_instance = keyed(serde_json::json!({"processInstanceKey": "7"}));
        let by_message = keyed(serde_json::json!({"messageKey": "7"}));
        let by_name = keyed(serde_json::json!({"messageName": "m"}));
        for field in [
            "messageKey",
            "subscriptionKey",
            "processInstanceKey",
            "elementInstanceKey",
            "elementId",
            "messageName",
            "correlationKey",
            "correlationTime",
            "partitionId",
        ] {
            let order = layer::CorrelationOrder::from_field(field).unwrap();
            let served = matches!(field, "messageKey" | "processInstanceKey");
            assert_eq!(walk_admitted(order, &unfiltered), served, "{field}");
            assert_eq!(walk_admitted(order, &by_name), served, "{field}");
            assert!(walk_admitted(order, &by_instance), "{field}");
            assert!(walk_admitted(order, &by_message), "{field}");
        }
        assert_eq!(
            correlated_walk_order(&[]),
            Some((layer::CorrelationOrder::MessageKey, false))
        );
    }

    /// #4151: the count walk's unhydrated join keeps exactly the rows the
    /// hydrated join keeps and matches them identically under every filter
    /// that names no joined definition field; a filter naming one is
    /// routed to the hydrated join.
    #[test]
    fn unhydrated_count_join_matches_the_hydrated_join() {
        let server = ServerImpl::default();
        seed_correlations(&server);
        let Ok(rows) =
            server.correlation_rows(&Pushed::correlated(None), true, CANDIDATE_BUDGET, false)
        else {
            panic!("rows");
        };
        let Ok(full) = server.correlated_entries(rows.clone()) else {
            panic!("hydrated");
        };
        let Ok(bare) = server.correlated_entries_unhydrated(rows) else {
            panic!("unhydrated");
        };
        assert_eq!(full.len(), 78);
        let keys = |v: &[CorrEntry]| v.iter().map(corr_key).collect::<Vec<_>>();
        assert_eq!(keys(&full), keys(&bare));
        let parse = |j: serde_json::Value| {
            serde_json::from_value::<models::CorrelatedMessageSubscriptionFilter>(j).unwrap()
        };
        for j in [
            serde_json::json!({}),
            serde_json::json!({ "messageName": "msg1" }),
            serde_json::json!({ "partitionId": 2, "elementId": { "$like": "el*" } }),
            serde_json::json!({ "businessId": { "$exists": true }, "tenantId": "<default>" }),
            serde_json::json!({ "elementInstanceKey": { "$exists": false } }),
        ] {
            let f = parse(j.clone());
            assert!(!filter_needs_definition(Some(&f)), "{j}");
            let m = |v: &[CorrEntry]| {
                v.iter()
                    .filter(|e| corr_matches(Some(&f), e))
                    .map(corr_key)
                    .collect::<Vec<_>>()
            };
            assert_eq!(m(&full), m(&bare), "{j}");
        }
        assert!(!filter_needs_definition(None));
        for j in [
            serde_json::json!({ "processDefinitionId": "proc1" }),
            serde_json::json!({ "processDefinitionKey": "900" }),
        ] {
            assert!(filter_needs_definition(Some(&parse(j.clone()))), "{j}");
        }
    }

    #[tokio::test]
    async fn walked_correlated_pages_equal_the_in_memory_reference() {
        let server = ServerImpl::default();
        seed_correlations(&server);
        // 90 rows, 12 of them owned by the unprojected instance 106.
        let all = server
            .correlated_page_in_memory(None, &Pushed::correlated(None), &[], None)
            .ok()
            .expect("reference page");
        assert_eq!(all.response.total_items, 78);
        let filters = [
            None,
            Some(serde_json::json!({ "messageName": "msg1" })),
            Some(serde_json::json!({ "partitionId": 2 })),
            Some(
                serde_json::json!({ "processDefinitionId": "proc1", "elementId": { "$like": "el*" } }),
            ),
            Some(
                serde_json::json!({ "businessId": { "$exists": true }, "messageName": { "$in": ["msg0", "msg2"] } }),
            ),
        ];
        let fields = [
            None,
            Some("messageKey"),
            Some("subscriptionKey"),
            Some("processInstanceKey"),
            Some("elementInstanceKey"),
            Some("elementId"),
            Some("messageName"),
            Some("correlationKey"),
            Some("correlationTime"),
            Some("partitionId"),
        ];
        let mut compared = 0;
        for filter in &filters {
            let filter: Option<models::CorrelatedMessageSubscriptionFilter> =
                filter.clone().map(|f| serde_json::from_value(f).unwrap());
            let pushed = Pushed::correlated(filter.as_ref());
            for field in fields {
                for descending in [false, true] {
                    if field.is_none() && descending {
                        continue;
                    }
                    let sort: Vec<query::SortKey> = field
                        .map(|f| query::SortKey {
                            field: f.to_string(),
                            descending,
                        })
                        .into_iter()
                        .collect();
                    let (order, desc) = correlated_walk_order(&sort).expect("walkable");
                    let both = |page: Option<models::SearchQueryPageRequest>| {
                        let walked = server
                            .correlated_page_walked(
                                filter.as_ref(),
                                &pushed,
                                &sort,
                                (order, desc),
                                page.as_ref(),
                                CANDIDATE_BUDGET,
                            )
                            .ok()
                            .expect("walked page");
                        let reference = server
                            .correlated_page_in_memory(
                                filter.as_ref(),
                                &pushed,
                                &sort,
                                page.as_ref(),
                            )
                            .ok()
                            .expect("reference page");
                        assert_eq!(
                            page_keys(&walked),
                            page_keys(&reference),
                            "{field:?} desc={descending} {page:?}"
                        );
                        assert_eq!(
                            walked.response, reference.response,
                            "{field:?} desc={descending} {page:?}"
                        );
                        walked
                    };
                    // Forward through every page by endCursor, and back by
                    // each page's startCursor.
                    let mut after: Option<String> = None;
                    let mut pages = 0;
                    loop {
                        let p: models::SearchQueryPageRequest = serde_json::from_value(
                            serde_json::json!({ "limit": 7, "after": after }),
                        )
                        .unwrap();
                        let page = both(Some(p));
                        compared += 1;
                        if let Some(start) = cursor(&page.response.start_cursor) {
                            let b: models::SearchQueryPageRequest = serde_json::from_value(
                                serde_json::json!({ "limit": 4, "before": start }),
                            )
                            .unwrap();
                            both(Some(b));
                        }
                        pages += 1;
                        assert!(pages < 100, "paging terminates");
                        match cursor(&page.response.end_cursor) {
                            Some(end) if page.items.len() == 7 => after = Some(end),
                            _ => break,
                        }
                    }
                    let offset: models::SearchQueryPageRequest =
                        serde_json::from_value(serde_json::json!({ "from": 5, "limit": 6 }))
                            .unwrap();
                    both(Some(offset));
                    both(None);
                }
            }
        }
        assert!(compared > 100, "the comparison is not vacuous: {compared}");
    }

    /// #4126: the walked read rejects a cursor whose row is gone, exactly as
    /// the reference does, and pages past a history the in-memory path
    /// could not read: the budget applies after the cursor, not to the
    /// whole filter.
    #[tokio::test]
    async fn walked_correlated_pages_reject_unknown_cursors() {
        let server = ServerImpl::default();
        seed_correlations(&server);
        let pushed = Pushed::correlated(None);
        let gone = <(u64, u64) as query::CursorKey>::encode((1, 1));
        for json in [
            serde_json::json!({ "limit": 3, "after": gone }),
            serde_json::json!({ "limit": 3, "before": gone }),
        ] {
            let p: models::SearchQueryPageRequest = serde_json::from_value(json).unwrap();
            let walked = server.correlated_page_walked(
                None,
                &pushed,
                &[],
                (layer::CorrelationOrder::MessageKey, false),
                Some(&p),
                CANDIDATE_BUDGET,
            );
            let reference = server.correlated_page_in_memory(None, &pushed, &[], Some(&p));
            assert!(matches!(walked, Err(CorrPageError::Cursor(_))));
            assert!(matches!(reference, Err(CorrPageError::Cursor(_))));
        }
    }

    /// #4126: the walked read's per-shard budget is the reference path's: a
    /// shard holding exactly `budget` candidates is served and counted
    /// exactly (one probe row decides whether more exist), even when the
    /// residual filter keeps fewer rows than the page asks for; one candidate
    /// more makes the total a lower bound, or a 400 if the page is short.
    #[tokio::test]
    async fn walked_correlated_budget_boundary_probes_for_another_candidate() {
        let server = ServerImpl::default();
        seed_correlations(&server);
        let pushed = Pushed::correlated(None);
        // 90 history rows, 78 with a projected instance.
        let page = |filter: Option<&models::CorrelatedMessageSubscriptionFilter>,
                    pushed: &Pushed,
                    budget: usize| {
            let p: models::SearchQueryPageRequest =
                serde_json::from_value(serde_json::json!({ "limit": 100 })).unwrap();
            server.correlated_page_walked(
                filter,
                pushed,
                &[],
                (layer::CorrelationOrder::MessageKey, false),
                Some(&p),
                budget,
            )
        };
        let exact = page(None, &pushed, 90).ok().expect("exact budget");
        assert_eq!(exact.items.len(), 78);
        assert_eq!(exact.response.total_items, 78);
        assert!(!exact.response.has_more_total_items);
        // A residual filter keeping one row under an exactly-met budget.
        let one: models::CorrelatedMessageSubscriptionFilter =
            serde_json::from_value(serde_json::json!({ "processDefinitionId": "proc1" })).unwrap();
        let narrowed = Pushed::correlated(Some(&one));
        let reference = server
            .correlated_page_in_memory(Some(&one), &narrowed, &[], None)
            .ok()
            .expect("reference");
        let walked = page(Some(&one), &narrowed, 90).ok().expect("exact budget");
        assert_eq!(page_keys(&walked), page_keys(&reference));
        assert!(!walked.response.has_more_total_items);
        // One row over the budget, page short of its limit: narrow the filter.
        assert!(matches!(
            page(None, &pushed, 89),
            Err(CorrPageError::Narrow(NarrowFilter::Budget(89)))
        ));
        // One row over, page satisfied: a lower-bound total, not clipped
        // below what was counted.
        let p: models::SearchQueryPageRequest =
            serde_json::from_value(serde_json::json!({ "limit": 5 })).unwrap();
        let bounded = server
            .correlated_page_walked(
                None,
                &pushed,
                &[],
                (layer::CorrelationOrder::MessageKey, false),
                Some(&p),
                89,
            )
            .ok()
            .expect("bounded");
        assert!(bounded.response.has_more_total_items);
        assert!(bounded.response.total_items >= 5);
    }

    /// Seeds `n` correlation rows whose walk orders cross several
    /// [`WALK_CHUNK`] boundaries: message keys repeat in groups of 10 and
    /// instance keys in groups of 50, so sort ties straddle the chunk edge at
    /// row 256. Every 37th row carries a `businessId` (a sparse match of a
    /// residual filter, one no SQL predicate pushes).
    fn seed_many_correlations(server: &ServerImpl, n: i64) {
        let shards = server.store.shards();
        let (_, shard) = shards.first().expect("a shard");
        shard
            .with_read_conn(|c| {
                for inst in 0..=(n / 50) {
                    c.execute(
                        "INSERT INTO process_instances (key, process_id, \
                         process_definition_id, process_definition_key, version, state, \
                         start_date_ms, has_incident, tags) \
                         VALUES (?1, 'p', 'p', '900', 1, 0, 0, 0, '[]')",
                        nanobpmn_read_model::query::rusqlite::params![100 + inst],
                    )?;
                }
                for i in 0..n {
                    c.execute(
                        "INSERT INTO correlated_message_subscriptions (message_key, \
                         subscription_key, instance_key, element_instance_key, element_id, \
                         message_name, correlation_key, correlation_time_ms, partition_id, \
                         business_id) VALUES (?1, ?2, ?3, 500, 'el', 'msg', 'ck', 0, 1, ?4)",
                        nanobpmn_read_model::query::rusqlite::params![
                            5000 + i / 10,
                            // Within a tie group, subscription keys run
                            // against insertion order.
                            100_000 - i,
                            100 + i / 50,
                            (i % 37 == 0).then_some("hit"),
                        ],
                    )?;
                }
                Ok(())
            })
            .expect("seed");
    }

    /// #4126 review (R9025): ~700 history rows cross the first chunk (256)
    /// and the doubled one (512), with ties straddling the boundary and a
    /// residual filter matching a sparse subset; every forward and backward
    /// page, cursor and total equals the in-memory reference, and a budget
    /// running out mid-chunk yields the 400 or `hasMoreTotalItems`.
    #[tokio::test]
    async fn walked_correlated_pages_cross_chunk_boundaries() {
        const ROWS: i64 = 700;
        let server = ServerImpl::default();
        seed_many_correlations(&server, ROWS);
        let hits = (0..ROWS).filter(|i| i % 37 == 0).count();
        for filter in [None, Some(serde_json::json!({ "businessId": "hit" }))] {
            let filter: Option<models::CorrelatedMessageSubscriptionFilter> =
                filter.map(|f| serde_json::from_value(f).unwrap());
            let pushed = Pushed::correlated(filter.as_ref());
            let limit = if filter.is_some() { 3 } else { 40 };
            for (field, descending) in [
                (None, false),
                (Some("processInstanceKey"), false),
                (Some("processInstanceKey"), true),
            ] {
                let sort: Vec<query::SortKey> = field
                    .map(|f| query::SortKey {
                        field: f.to_string(),
                        descending,
                    })
                    .into_iter()
                    .collect();
                let (order, desc) = correlated_walk_order(&sort).expect("walkable");
                let both = |page: models::SearchQueryPageRequest| {
                    let walked = server
                        .correlated_page_walked(
                            filter.as_ref(),
                            &pushed,
                            &sort,
                            (order, desc),
                            Some(&page),
                            CANDIDATE_BUDGET,
                        )
                        .ok()
                        .expect("walked page");
                    let reference = server
                        .correlated_page_in_memory(filter.as_ref(), &pushed, &sort, Some(&page))
                        .ok()
                        .expect("reference page");
                    assert_eq!(
                        page_keys(&walked),
                        page_keys(&reference),
                        "{field:?} {desc}"
                    );
                    assert_eq!(walked.response, reference.response, "{field:?} {desc}");
                    walked
                };
                let mut after: Option<String> = None;
                let mut seen = 0usize;
                loop {
                    let page = both(
                        serde_json::from_value(
                            serde_json::json!({ "limit": limit, "after": after }),
                        )
                        .unwrap(),
                    );
                    let expected = if filter.is_some() {
                        hits
                    } else {
                        ROWS as usize
                    };
                    assert_eq!(page.response.total_items, expected as i64);
                    seen += page.items.len();
                    if let Some(start) = cursor(&page.response.start_cursor) {
                        both(
                            serde_json::from_value(
                                serde_json::json!({ "limit": 2, "before": start }),
                            )
                            .unwrap(),
                        );
                    }
                    match cursor(&page.response.end_cursor) {
                        Some(end) if page.items.len() == limit => after = Some(end),
                        _ => break,
                    }
                }
                let expected = if filter.is_some() {
                    hits
                } else {
                    ROWS as usize
                };
                assert_eq!(seen, expected, "{field:?} {desc}: every row paged once");
            }
        }
        // A budget of 400 runs out inside the doubled chunk (rows 256..768).
        let hit: models::CorrelatedMessageSubscriptionFilter =
            serde_json::from_value(serde_json::json!({ "businessId": "hit" })).unwrap();
        let pushed = Pushed::correlated(Some(&hit));
        assert_eq!(pushed.value_count(), 0, "the filter stays residual");
        let page = |limit: usize| {
            let p: models::SearchQueryPageRequest =
                serde_json::from_value(serde_json::json!({ "limit": limit })).unwrap();
            server.correlated_page_walked(
                Some(&hit),
                &pushed,
                &[],
                (layer::CorrelationOrder::MessageKey, false),
                Some(&p),
                400,
            )
        };
        let in_budget = (0..400).filter(|i| i % 37 == 0).count();
        let bounded = page(3).ok().expect("page satisfied within the budget");
        assert_eq!(bounded.items.len(), 3);
        assert!(bounded.response.has_more_total_items);
        assert_eq!(bounded.response.total_items, in_budget as i64);
        assert!(matches!(
            page(hits),
            Err(CorrPageError::Narrow(NarrowFilter::Budget(400)))
        ));
    }

    /// Partition 4096+ keys are stored as negative `i64`s; `$eq` and `$in`
    /// must push their stored bits, never drop them (a dropped key would
    /// either match nothing or, with one key, push no predicate at all).
    #[test]
    fn high_partition_keys_are_pushed_with_their_stored_bits() {
        let high: u64 = (5000u64 << 51) | 7;
        for json in [
            serde_json::json!({ "messageSubscriptionKey": high.to_string() }),
            serde_json::json!({ "messageSubscriptionKey": { "$in": [high.to_string(), "5"] } }),
            serde_json::json!({ "processInstanceKey": high.to_string() }),
            serde_json::json!({ "elementInstanceKey": { "$in": [high.to_string()] } }),
        ] {
            let f = open_filter(json.clone());
            let preds = Pushed::open(Some(&f))
                .predicates("messageSubscriptionKey", false)
                .unwrap_or_else(|| panic!("{json}: nothing can match"));
            let pushed: Vec<Value> = preds.iter().flat_map(|p| p.values.clone()).collect();
            assert!(
                pushed.contains(&Value::Int(high as i64)),
                "{json}: {preds:?}"
            );
        }
    }

    /// `elementId` is never pushed into the open / settled reads: a
    /// migration can re-point it without changing the subscription key, so
    /// it is applied only after open membership and the latest correlation
    /// are decided.
    #[test]
    fn element_id_is_not_pushed_into_the_open_and_settled_reads() {
        let f = open_filter(serde_json::json!({ "elementId": "catch", "messageName": "m" }));
        let preds = Pushed::open(Some(&f))
            .predicates("messageSubscriptionKey", false)
            .unwrap();
        assert_eq!(pushed_values(&preds, "elementId"), None);
        assert_eq!(
            pushed_values(&preds, "messageName"),
            Some(vec![Value::Text("m".into())])
        );
    }

    /// A budget overrun is the caller's 400; any other read failure is a
    /// generic 500 that does not echo the database diagnostic.
    #[test]
    fn read_failures_are_500s_and_budget_overruns_400s() {
        assert!(
            narrow(ReadModelError::RowBudgetExceeded { budget: 3 })
                .into_problem()
                .is_ok()
        );
        let secret = "no such table: secret_diagnostic";
        let p = narrow(ReadModelError::Sqlite(rusqlite::Error::InvalidQuery))
            .into_problem()
            .unwrap_err();
        assert!(!format!("{p:?}").contains(secret));
        assert!(!format!("{p:?}").contains("InvalidQuery"));
    }
}
