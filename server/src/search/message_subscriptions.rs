//! `message_subscriptions` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

use nanobpmn_engine_core::identity::read_scope::ReadScope;
use nanobpmn_read_model::query::resources::message_subscriptions as layer;
use nanobpmn_read_model::query::{Allowance, Op, Predicate, ReadModelError, Value};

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

/// The rows a restricted correlated search may read in its second attempt
/// (#4692), over every shard and both of its plans, and the SQLite work for as
/// many. It has room for the rows of removed instances, which are not charged
/// against [`CANDIDATE_BUDGET`], and still ends: the attempt holds a scan permit
/// even after its request is cancelled.
const SCAN_WORK: usize = 10 * CANDIDATE_BUDGET;

/// Definition a correlated subscription is reported against (#2045): the one
/// `recorded` on the row (#4692), else the consumption-time snapshot when its
/// definition still resolves, else the owning instance's `current` one. An
/// unresolvable snapshot (deleted source definition, lagging definition
/// projection) must never hide the row from a caller who may read every
/// process. For a `restricted` one the `current` definition counts only if the
/// snapshot names it, as in [`layer::CORRELATION_VISIBLE_SQL`]; `None` is a row
/// it must not see (#4692 review). The process id, key and version always come
/// from one of them together. Without a `current` instance only the others count
/// ([`instance_is_gone`]).
pub(crate) fn correlation_definition_attribution(
    recorded: Option<readstore::CorrelationDefinition>,
    snapshot: Option<&String>,
    definitions: &std::collections::HashMap<u64, readstore::ProcessDefinitionRow>,
    current: Option<&readstore::ProcessInstanceRow>,
    restricted: bool,
) -> Option<(String, String, i32)> {
    if let Some(d) = recorded {
        return Some((d.process_id, d.key.to_string(), d.version));
    }
    if let Some(d) = snapshot.and_then(|key| definitions.get(&key.parse().ok()?)) {
        return Some((d.process_id.clone(), d.key.to_string(), d.version));
    }
    let current = current?;
    if restricted && snapshot != Some(&current.process_definition_key) {
        return None;
    }
    Some((
        current.process_definition_id.clone(),
        current.process_definition_key.clone(),
        current.version,
    ))
}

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
) -> Vec<(Arc<ReadStore>, Vec<T>)> {
    let mut groups: Vec<(Arc<ReadStore>, Vec<T>)> = Vec::new();
    for item in items {
        let Some(shard) = store.shard_for(key_of(&item)) else {
            continue;
        };
        match groups.iter_mut().find(|(s, _)| Arc::ptr_eq(s, &shard)) {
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

/// Whether no search answers the correlation `row`, because its instance is not
/// among the projected `instances` read for it. If another node owns the
/// instance's partition, this one cannot tell, and a row that records its
/// definition needs nothing else from the instance (#5302).
fn instance_is_gone(
    store: &readstore::ReadModel,
    instances: &std::collections::HashMap<u64, readstore::ProcessInstanceRow>,
    row: &readstore::CorrelatedMessageSubscriptionRow,
) -> bool {
    !instances.contains_key(&row.instance_key)
        && (row.definition.is_none() || store.shard_for(row.instance_key).is_some())
}

/// The consumption-time definition snapshots (#2045) of `correlations`
/// (`(instance_key, message_key, subscription_key)`), read in bounded
/// batches on the shard owning each instance, where the snapshot is written
/// (`snapshot_correlation_definition`). A legacy correlation without one is
/// absent ([`correlation_definition_attribution`]).
fn correlation_snapshots(
    store: &readstore::ReadModel,
    correlations: impl IntoIterator<Item = (u64, u64, u64)>,
) -> Result<std::collections::HashMap<(u64, u64), String>, NarrowFilter> {
    let mut out = std::collections::HashMap::new();
    for (shard, group) in by_owning_shard(store, correlations, |c| c.0) {
        out.extend(
            shard
                .with_read_conn(|c| layer::correlation_definitions(c, &group))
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

/// Every Zeebe `MessageSubscriptionFilter` field: the reference matcher both
/// `searchMessageSubscriptions` read paths (and the statistics route) apply.
///
/// `toolName` is projected for START_EVENT rows (the start event's
/// `io.camunda.tool:name` zeebe:property, #1499) and absent elsewhere, so an
/// equality/`$like` filter matches only tool-marked start subscriptions while
/// `$exists: false` matches every row without a tool name. Fields Nano does
/// not yet project (`processDefinitionName`, `inboundConnectorType`) are
/// matched against an absent value, so an equality/`$like` filter on them
/// correctly yields no rows (rather than being silently ignored) while
/// `$exists: false` still matches.
fn msg_sub_matches(filter: Option<&models::MessageSubscriptionFilter>, e: &MsgSubEntry) -> bool {
    let Some(f) = filter else {
        return true;
    };
    let type_str = msg_sub_type_str(e);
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
        && query::match_message_subscription_type(&f.message_subscription_type, &type_str)
        && query::match_string(&f.tenant_id, "<default>")
        && query::match_integer(
            &f.process_definition_version,
            e.process_definition_version.map(i64::from),
        )
        && query::match_date_time_ms(&f.last_updated_date, Some(e.last_updated_ms as i64))
        && query::match_string_opt(&f.process_definition_name, None)
        && query::match_string_opt(&f.tool_name, e.tool_name.as_deref())
        && query::match_string_opt(&f.inbound_connector_type, None)
        && query::match_string_opt(&f.business_id, e.business_id.as_deref())
}

/// Which sources a `MessageSubscriptionFilter` can draw rows from. A type or
/// state filter that excludes a source skips its reads entirely, so an
/// over-budget source the filter can never return cannot fail the search
/// (the same matchers [`msg_sub_matches`] applies, so skipping is exact).
struct SourceWants {
    /// The state filter admits `CREATED` (open and start rows are all
    /// `CREATED`; when it does not, the settled history checks open
    /// membership by key instead, #3883).
    created: bool,
    /// Open instance-scoped (`PROCESS_EVENT`, `CREATED`) rows.
    open: bool,
    /// The settled history (`PROCESS_EVENT`, `CORRELATED`), only when the
    /// caller includes it.
    settled: bool,
    /// Definition-scoped `START_EVENT` rows.
    start: bool,
}

impl SourceWants {
    fn of(
        filter: Option<&models::MessageSubscriptionFilter>,
        history: SubscriptionHistory,
    ) -> Self {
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
        let created = wants_state(models::MessageSubscriptionStateEnum::Created);
        let process_events = wants_type(models::MessageSubscriptionTypeEnum::ProcessEvent);
        Self {
            created,
            open: process_events && created,
            settled: history == SubscriptionHistory::Include
                && process_events
                && wants_state(models::MessageSubscriptionStateEnum::Correlated),
            start: created && wants_type(models::MessageSubscriptionTypeEnum::StartEvent),
        }
    }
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

/// A shard and the correlation rows read from it.
type ShardCorrelations = (
    Arc<ReadStore>,
    Vec<readstore::CorrelatedMessageSubscriptionRow>,
);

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
    ///
    /// `restricted`: the caller may not read every process (#4136), see
    /// [`Self::open_entries`].
    pub(crate) fn matched_message_subscriptions(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        history: SubscriptionHistory,
        restricted: bool,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        let mut pushed = Pushed::open(filter);
        // No search budget applies here, so a filter whose lists cannot be
        // bound in one statement (with the `LIMIT` slot) is not an error:
        // read unpinned and let the in-memory matcher (which always runs)
        // apply the whole filter. Only the search routes reject it (400).
        if pushed.value_count().saturating_add(1) > layer::MAX_CANDIDATE_PARAMS {
            pushed = Pushed::default();
        }
        self.matched_with(filter, pushed, history, usize::MAX, restricted)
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
        restricted: bool,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        self.matched_with(filter, Pushed::open(filter), history, budget, restricted)
    }

    fn matched_with(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        pushed: Pushed,
        history: SubscriptionHistory,
        budget: usize,
        restricted: bool,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        let _snapshot = self.store.pin();
        let wants = SourceWants::of(filter, history);
        let pinned = if wants.open {
            pushed.predicates("messageSubscriptionKey", false)
        } else {
            None
        };
        // Every open subscription key, including rows the instance join drops
        // because their instance is not yet visible: the settled-history
        // exclusion must cover all open subscriptions, or an instance that
        // becomes visible mid-read would surface a still-open one as
        // `CORRELATED`.
        let mut open_keys = std::collections::HashSet::new();
        let mut entries = Vec::new();
        if let Some(preds) = pinned {
            for (_, shard) in self.store.shards() {
                let open = shard
                    .with_read_conn(|c| layer::open_subscriptions(c, preds.clone(), budget))
                    .map_err(narrow)?;
                open_keys.extend(open.rows.iter().map(|s| s.subscription_key));
                entries.extend(self.open_entries(&shard, open, restricted)?);
            }
        }
        let start_subs = if wants.start {
            self.start_subscription_rows(&pushed, budget, None)?
        } else {
            Vec::new()
        };

        if wants.settled {
            let membership = if wants.created {
                OpenMembership::Read(&open_keys)
            } else {
                OpenMembership::Lookup
            };
            let history = self.settled_history(&pushed, membership, budget, restricted)?;
            entries.extend(history);
        }
        entries.extend(self.start_entries(start_subs)?);

        Ok(entries
            .into_iter()
            .filter(|e| msg_sub_matches(filter, e))
            .collect())
    }

    /// The START_EVENT rows (#1499): a budgeted read-connection read per
    /// shard with the `messageName` filter pushed into SQL (#3883).
    fn start_subscription_rows(
        &self,
        pushed: &Pushed,
        budget: usize,
        visible: Option<&[String]>,
    ) -> Result<Vec<readstore::MessageStartSubscriptionRow>, NarrowFilter> {
        let mut start = Vec::new();
        for (_, shard) in self.store.shards() {
            start.extend(
                shard
                    .with_read_conn(|c| {
                        layer::message_start_subscriptions_visible(
                            c,
                            pushed.message_name.as_deref(),
                            budget,
                            visible,
                        )
                    })
                    .map_err(narrow)?,
            );
        }
        Ok(start)
    }

    /// The `rows` read on `shard` whose process a `restricted` caller (one
    /// who may not read every process, #4136) can be judged by: those whose
    /// instance `shard` itself holds. Any other instance is on a shard that
    /// commits independently, so its process may be the one it ran before a
    /// migration the row already reflects: such a row is hidden (rulings R9316
    /// and R9358) unless it is `recorded`, i.e. it carries the process it is
    /// judged by, as a correlation does once attributed (#4692). An
    /// unrestricted caller sees all.
    fn attributable<T>(
        &self,
        shard: &ReadStore,
        mut rows: Vec<T>,
        instance: impl Fn(&T) -> u64,
        recorded: impl Fn(&T) -> bool,
        restricted: bool,
    ) -> Vec<T> {
        if restricted {
            rows.retain(|r| {
                recorded(r)
                    || self
                        .store
                        .shard_for(instance(r))
                        .is_some_and(|owner| std::ptr::eq(Arc::as_ptr(&owner), shard))
            });
        }
        rows
    }

    /// [`Self::attributable`] for correlation `rows`.
    fn attributable_correlations(
        &self,
        shard: &ReadStore,
        rows: Vec<readstore::CorrelatedMessageSubscriptionRow>,
        restricted: bool,
    ) -> Vec<readstore::CorrelatedMessageSubscriptionRow> {
        self.attributable(
            shard,
            rows,
            |r| r.instance_key,
            |r| r.definition.is_some(),
            restricted,
        )
    }

    /// The open (`CREATED`, `PROCESS_EVENT`) entries of `open`, read on
    /// `shard`, in row order, each labelled with the process its instance ran
    /// in the snapshot its row was read in (#4136 review).
    ///
    /// A subscription whose owning instance is not yet projected (eventual
    /// consistency / shard ordering) is skipped. Emitting a row with an empty
    /// `processDefinitionId` and null definition metadata would be malformed
    /// Zeebe-parity output; surfacing the subscription only once its instance
    /// join resolves keeps definition attributes and the subscription atomic,
    /// so a partially-populated row can never escape.
    ///
    /// A `restricted` caller sees no row whose instance is on another shard
    /// ([`Self::attributable`]).
    fn open_entries(
        &self,
        shard: &ReadStore,
        open: layer::OpenSubscriptions,
        restricted: bool,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        #[cfg(test)]
        super::agent_wait::interleave::reach(
            super::agent_wait::interleave::Point::OpenSubscriptionsRead,
        );
        let layer::OpenSubscriptions {
            rows,
            mut instances,
        } = open;
        let rows = self.attributable(shard, rows, |r| r.instance_key, |_| false, restricted);
        // Rows whose instance this shard does not hold. An instance this shard
        // owns but did not yet project stays absent: re-reading it would pair
        // the row with a later snapshot.
        let mut foreign = std::collections::HashSet::new();
        for (owner, keys) in by_owning_shard(
            &self.store,
            rows.iter()
                .map(|r| r.instance_key)
                .filter(|k| !instances.contains_key(k))
                .collect::<std::collections::BTreeSet<u64>>(),
            |k| *k,
        ) {
            if std::ptr::eq(Arc::as_ptr(&owner), shard) {
                continue;
            }
            foreign.extend(keys);
        }
        instances.extend(instances_by_key(&self.store, foreign.iter().copied())?);
        Ok(rows
            .into_iter()
            .filter_map(|sub| {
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
            .collect())
    }

    /// The definition-scoped message start event entries (#1499) of
    /// `start_subs`, joined directly to the deployed definition (only the
    /// referenced keys). The subscription key is the read model's canonical
    /// derived key (`message_start_subscription_key`), unique per start event
    /// even when one definition declares several message starts.
    fn start_entries(
        &self,
        start_subs: Vec<readstore::MessageStartSubscriptionRow>,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        let by_definition_key = definitions_by_key(
            &self.store,
            start_subs.iter().map(|s| s.process_definition_key),
        )?;
        Ok(start_subs
            .into_iter()
            .filter_map(|sub| {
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
            })
            .collect())
    }

    /// The correlation rows matching `pushed` on every shard, in shard then
    /// projection (`rowid`) order, under `budget` per shard. `visible` hides
    /// the rows of other processes, and those of an unknown process, in SQL.
    fn correlation_rows(
        &self,
        pushed: &Pushed,
        with_message_key: bool,
        budget: usize,
        instance_scoped_only: bool,
        visible: Option<&[String]>,
    ) -> Result<Vec<ShardCorrelations>, NarrowFilter> {
        let Some(preds) = pushed.predicates("subscriptionKey", with_message_key) else {
            return Ok(Vec::new());
        };
        let mut rows = Vec::new();
        for (_, shard) in self.store.shards() {
            let read = shard
                .with_read_conn(|c| {
                    layer::correlations_visible(
                        c,
                        preds.clone(),
                        budget,
                        instance_scoped_only,
                        visible,
                    )
                })
                .map_err(narrow)?;
            rows.push((shard, read));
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
    ///
    /// A `restricted` caller sees no subscription whose latest correlation
    /// [`Self::attributable`] hides. It is hidden only after it was picked, so
    /// an earlier, already attributed correlation never poses as the latest.
    fn settled_history(
        &self,
        pushed: &Pushed,
        membership: OpenMembership<'_>,
        budget: usize,
        restricted: bool,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        let read = self.correlation_rows(pushed, false, budget, true, None)?;
        let looked_up;
        let open_keys = match membership {
            OpenMembership::Read(keys) => keys,
            OpenMembership::Lookup => {
                let candidates: Vec<u64> = read
                    .iter()
                    .flat_map(|(_, rows)| rows)
                    .map(|r| r.subscription_key)
                    .collect::<std::collections::BTreeSet<u64>>()
                    .into_iter()
                    .collect();
                looked_up = open_subscription_keys(&self.store, &candidates)?;
                &looked_up
            }
        };
        let mut settled = std::collections::BTreeMap::new();
        for (shard, rows) in read {
            let mut latest = std::collections::BTreeMap::new();
            // Rows arrive in durable journal (projection) order: every
            // correlation of one subscription is projected on that
            // subscription's shard, and each shard returns its rows in insert
            // (`rowid`) order. So the last row seen is the latest correlation.
            // Timestamps cannot order them (a projected batch shares one), nor
            // can message keys (they encode the minting partition).
            for row in rows {
                if row.element_instance_key != 0 && !open_keys.contains(&row.subscription_key) {
                    latest.insert(row.subscription_key, row);
                }
            }
            let latest = latest.into_values().collect();
            settled.extend(
                self.attributable_correlations(&shard, latest, restricted)
                    .into_iter()
                    .map(|r| (r.subscription_key, r)),
            );
        }
        self.settled_entries(settled.into_values().collect(), restricted)
    }

    /// The settled entries of `rows`, each the latest correlation of a
    /// subscription that is no longer open, in `rows` order: joined to the
    /// owning instance (a row whose [`instance_is_gone`] is skipped) and
    /// to the definition it ran when it consumed the message (#2045). A
    /// `restricted` caller sees none whose definition then is not known.
    fn settled_entries(
        &self,
        rows: Vec<readstore::CorrelatedMessageSubscriptionRow>,
        restricted: bool,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        let instances = instances_by_key(&self.store, rows.iter().map(|r| r.instance_key))?;
        let snapshots = correlation_snapshots(
            &self.store,
            rows.iter()
                .map(|r| (r.instance_key, r.message_key, r.subscription_key)),
        )?;
        let definitions =
            correlation_definitions(&self.store, snapshots.values(), instances.values())?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            if instance_is_gone(&self.store, &instances, &row) {
                continue;
            }
            let inst = instances.get(&row.instance_key);
            let snapshot = snapshots.get(&(row.message_key, row.subscription_key));
            let Some((process_definition_id, process_definition_key, process_definition_version)) =
                correlation_definition_attribution(
                    row.definition,
                    snapshot,
                    &definitions,
                    inst,
                    restricted,
                )
            else {
                continue;
            };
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

        // #4136: the scope is part of the filter, so every read path below
        // counts and pages only visible rows.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        let mut scoped = body.clone();
        if !visible.is_all() {
            let f = scoped
                .get_or_insert_with(models::MessageSubscriptionSearchQuery::new)
                .filter
                .get_or_insert_with(models::MessageSubscriptionFilter::new);
            crate::read_authz::restrict_string_filter(&mut f.process_definition_id, &visible);
        }
        let body = &scoped;
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::MessageSubscriptionSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        let page_request = body.as_ref().and_then(|q| q.page.as_ref());
        // #4136: a scope admitting no process reads no row, so hidden rows
        // never exhaust the candidate budget.
        if filter.is_some_and(|f| {
            crate::read_authz::string_filter_admits_nothing(&f.process_definition_id)
        }) {
            let response = page_or_400!(
                empty_page::<u64, _>(
                    page_request,
                    &sort,
                    "messageSubscriptionKey",
                    msg_sub_sort_field
                ),
                Resp
            );
            return Ok(Resp::Status200_TheMessageSubscriptionSearchResult(
                models::MessageSubscriptionSearchQueryResult::new(response, Vec::new()),
            ));
        }
        let read =
            match self.subscription_page(filter, &sort, page_request, None, !visible.is_all()) {
                // Hidden rows may have spent the budget: read again under scan
                // admission, charging only the rows the caller may read (#4136).
                Err(CorrPageError::Narrow(NarrowFilter::Budget(_))) if !visible.is_all() => {
                    let server = self.clone();
                    let body = scoped.clone();
                    super::scan_blocking(move || {
                        server.subscription_page(
                            body.as_ref().and_then(|q| q.filter.as_ref()),
                            &sort,
                            body.as_ref().and_then(|q| q.page.as_ref()),
                            Some(&visible),
                            true,
                        )
                    })
                    .await?
                }
                read => read,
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

        // #4136: the scope is part of the filter, so every read path below
        // counts and pages only visible rows.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        let mut scoped = body.clone();
        if !visible.is_all() {
            let f = scoped
                .get_or_insert_with(models::CorrelatedMessageSubscriptionSearchQuery::new)
                .filter
                .get_or_insert_with(models::CorrelatedMessageSubscriptionFilter::new);
            crate::read_authz::restrict_string_filter(&mut f.process_definition_id, &visible);
        }
        let body = &scoped;
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::CorrelatedMessageSubscriptionSearchQuerySortRequest| {
                (r.field.clone(), r.order)
            },
        );
        let page_request = body.as_ref().and_then(|q| q.page.as_ref());
        // #4136: a scope admitting no process reads no row.
        if filter.is_some_and(|f| {
            crate::read_authz::string_filter_admits_nothing(&f.process_definition_id)
        }) {
            let response = page_or_400!(
                empty_page::<(u64, u64), _>(page_request, &sort, "", corr_sort_field),
                Resp
            );
            return Ok(
                Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult(
                    models::CorrelatedMessageSubscriptionSearchQueryResult::new(
                        response,
                        Vec::new(),
                    ),
                ),
            );
        }
        // #4136: the visible process ids are pushed into every SQL read.
        let visible_ids: Option<Vec<String>> = match &visible {
            ReadScope::All => None,
            ReadScope::Only(ids) => Some(ids.iter().cloned().collect()),
        };
        let mut read =
            self.correlated_page(filter, &sort, page_request, visible_ids.as_deref(), None);
        // Rows kept on another partition than their instance outlive it, and
        // may have spent the budget, before the page was full or while its
        // total was counted: read again under scan admission, charging only
        // the rows of a readable instance.
        let spent_on_gone = match &read {
            Ok(page) => page.capped_by_gone,
            Err(CorrPageError::Narrow(NarrowFilter::Budget(_))) => true,
            Err(_) => false,
        };
        if spent_on_gone && !visible.is_all() {
            let server = self.clone();
            let body = scoped.clone();
            let again = super::scan_blocking(move || {
                server.correlated_page(
                    body.as_ref().and_then(|q| q.filter.as_ref()),
                    &sort,
                    body.as_ref().and_then(|q| q.page.as_ref()),
                    visible_ids.as_deref(),
                    Some(&mut Allowance::for_rows(SCAN_WORK).over_every_store()),
                )
            })
            .await?;
            // A page with a lower bound is better than a refusal.
            if again.is_ok() || read.is_err() {
                read = again;
            }
        }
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

/// The reference sort value of `field` for a `searchMessageSubscriptions`
/// entry.
fn msg_sub_sort_field(field: &str) -> query::SortField<MsgSubEntry> {
    match field {
        "processDefinitionId" => query::SortField::Text(|e| e.process_definition_id.clone()),
        "processDefinitionKey" => {
            query::SortField::Key(|e| e.process_definition_key.as_deref().unwrap_or(""))
        }
        "processDefinitionVersion" => {
            query::SortField::OptNum(|e| e.process_definition_version.map(|v| v as i128))
        }
        "processInstanceKey" => {
            query::SortField::OptNum(|e| e.process_instance_key.map(|v| v as i128))
        }
        "elementId" => query::SortField::Text(|e| e.element_id.clone()),
        "elementInstanceKey" => {
            query::SortField::OptNum(|e| e.element_instance_key.map(|v| v as i128))
        }
        "messageName" => query::SortField::Text(|e| e.message_name.clone()),
        "correlationKey" => query::SortField::OptText(|e| e.correlation_key.as_deref()),
        "lastUpdatedDate" => query::SortField::Num(|e| e.last_updated_ms as i128),
        "businessId" => query::SortField::OptText(|e| e.business_id.as_deref()),
        "toolName" => query::SortField::OptText(|e| e.tool_name.as_deref()),
        "messageSubscriptionType" => query::SortField::Text(msg_sub_type_str),
        "messageSubscriptionState" => query::SortField::Text(|e| e.state.to_string()),
        // `processDefinitionName` / `inboundConnectorType` are never
        // projected (null), so all rows tie and the subscription-key
        // tiebreak orders them.
        "processDefinitionName" | "inboundConnectorType" => query::SortField::Num(|_| 0),
        "messageSubscriptionKey" => query::SortField::Num(|e| e.subscription_key as i128),
        "tenantId" => query::SortField::Text(|_| "<default>".to_string()),
        _ => query::SortField::Num(|e| e.subscription_key as i128),
    }
}

/// The value of `e` on `field` (see [`msg_sub_sort_field`]).
fn msg_sub_sort_val(e: &MsgSubEntry, field: &str) -> query::SortVal {
    msg_sub_sort_field(field).value(e)
}

/// Sorts `entries` in the reference order (the single order both
/// `searchMessageSubscriptions` read paths page in).
fn sort_msg_sub_entries(entries: &mut [MsgSubEntry], sort: &[query::SortKey]) {
    query::sort_items(entries, sort, msg_sub_sort_val, |e| e.subscription_key);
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
fn corr_sort_field(field: &str) -> query::SortField<CorrEntry> {
    match field {
        "correlationKey" => query::SortField::Text(|e| e.correlation_key.clone()),
        "correlationTime" => query::SortField::Num(|e| e.correlation_time_ms as i128),
        "elementId" => query::SortField::Text(|e| e.element_id.clone()),
        "elementInstanceKey" => query::SortField::Num(|e| e.element_instance_key as i128),
        "messageName" => query::SortField::Text(|e| e.message_name.clone()),
        "partitionId" => query::SortField::Num(|e| e.partition_id as i128),
        "processDefinitionId" => query::SortField::Text(|e| e.process_definition_id.clone()),
        "processDefinitionKey" => {
            query::SortField::Key(|e| e.process_definition_key.as_deref().unwrap_or(""))
        }
        "processInstanceKey" => query::SortField::Num(|e| e.process_instance_key as i128),
        "subscriptionKey" => query::SortField::Num(|e| e.subscription_key as i128),
        "tenantId" => query::SortField::Text(|_| "<default>".to_string()),
        "businessId" => query::SortField::OptText(|e| e.business_id.as_deref()),
        "messageKey" => query::SortField::Num(|e| e.message_key as i128),
        _ => query::SortField::Num(|e| e.message_key as i128),
    }
}

/// The value of `e` on `field` (see [`corr_sort_field`]).
fn corr_sort_val(e: &CorrEntry, field: &str) -> query::SortVal {
    corr_sort_field(field).value(e)
}

/// Sorts `entries` in the reference order (the single order both read paths
/// page in).
fn sort_corr_entries(entries: &mut [CorrEntry], sort: &[query::SortKey]) {
    query::sort_items(entries, sort, corr_sort_val, corr_key);
}

/// Sorts the `matched` correlations in the reference order and pages them.
fn page_correlations(
    mut matched: Vec<CorrEntry>,
    sort: &[query::SortKey],
    page: Option<&models::SearchQueryPageRequest>,
) -> Result<CorrPage, CorrPageError> {
    sort_corr_entries(&mut matched, sort);
    let sorted: Vec<((u64, u64), CorrEntry)> =
        matched.into_iter().map(|e| (corr_key(&e), e)).collect();
    let page = query::paginate_pinned(sorted, page, sort, "", corr_sort_field)
        .map_err(CorrPageError::Cursor)?;
    Ok(CorrPage {
        items: page.items,
        response: page.response,
        capped_by_gone: false,
    })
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
/// parameter bound. A restricted caller's visibility clause (#4136) binds
/// one more parameter (`restricted`), reserved here so a boundary filter
/// takes the reference path instead of failing the walk with a 400.
fn walk_admitted(order: layer::CorrelationOrder, pushed: &Pushed, restricted: bool) -> bool {
    (order.index_served() || pushed.keyed_bound())
        && pushed
            .value_count()
            .saturating_add(order.seek_params())
            .saturating_add(1)
            .saturating_add(usize::from(restricted))
            <= layer::MAX_CANDIDATE_PARAMS
}

/// Rows read by the first ordered chunk of a walked correlated search; each
/// later chunk doubles, so an order no index serves re-sorts its candidates
/// a logarithmic number of times, never once per page row.
const WALK_CHUNK: usize = 256;

/// The first chunk of a walk that keeps `keep` matches. Every store of a split
/// shard reads a whole chunk, so a small page starts with a small one.
fn first_chunk(shard: &ReadStore, keep: usize) -> usize {
    if shard.is_split() && keep > 0 {
        keep.min(WALK_CHUNK)
    } else {
        WALK_CHUNK
    }
}

/// A correlated search page and its response envelope.
struct CorrPage {
    items: Vec<CorrEntry>,
    response: models::SearchQueryPageResponse,
    /// The total is only a lower bound, and rows whose instance is gone spent
    /// part of the budget it was counted with: a scan ([`CorrWalk::scan`])
    /// may count further.
    capped_by_gone: bool,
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
    /// A restricted caller's visible process ids (#4136; `None`: every
    /// row). Applied in SQL, so hidden rows are never read or charged.
    visible: Option<&'a [String]>,
    /// Charge only the rows the search can answer with against `budget`, not
    /// those whose instance is gone (#4692). Every row read is then charged to
    /// the allowance of the walk: only under scan admission
    /// ([`super::scan_blocking`]).
    scan: bool,
    /// Read in the order of the stored rows instead of `order`, which then reads
    /// no group of equal keys whole ([`layer::correlations_by_row`]).
    by_row: bool,
}

/// What a walk found on one shard.
struct WalkOut<T> {
    /// The first matches, in walk order.
    kept: Vec<T>,
    /// Matches counted (at least `kept.len()`).
    counted: usize,
    /// The walk stopped at the row budget after keeping what it needed: more
    /// matches may exist beyond `counted`.
    budget_stopped: bool,
    /// Rows charged against the budget that no search answers, because their
    /// instance is gone.
    gone: bool,
}

/// The page window a walked search request asks for, over cursor keys `K`.
enum PageWindow<K> {
    /// `limit` rows after skipping `start` matches, from the first row or
    /// strictly after the `after` cursor row.
    Forward {
        after: Option<K>,
        start: usize,
        limit: usize,
    },
    /// The `limit` matches immediately before the `before` cursor row.
    Backward { before: K, limit: usize },
}

fn page_window<K: query::CursorKey>(
    page: Option<&models::SearchQueryPageRequest>,
) -> Result<PageWindow<K>, query::InvalidCursor> {
    use models::SearchQueryPageRequest as P;
    if let Some(P::CursorBackwardPagination(p)) = page {
        let before = query::decode_page_cursor("before", p.before.as_deref(), |c| K::decode(c))?;
        // The same clamp as every page request; without a cursor a backward
        // page is the first `limit` rows, as `query::paginate` serves it.
        let mut limit_page = models::LimitPagination::new();
        limit_page.limit = p.limit;
        let (_, limit) =
            query::positional_window(Some(&P::LimitPagination(limit_page))).unwrap_or((0, 0));
        return Ok(match before {
            Some(before) => PageWindow::Backward { before, limit },
            None => PageWindow::Forward {
                after: None,
                start: 0,
                limit,
            },
        });
    }
    if let Some((after, limit)) = query::keyset_window::<K>(page)? {
        return Ok(PageWindow::Forward {
            after,
            start: 0,
            limit,
        });
    }
    let (start, limit) = query::positional_window(page).unwrap_or((0, 0));
    Ok(PageWindow::Forward {
        after: None,
        start,
        limit,
    })
}

impl ServerImpl {
    /// The correlation `rows` joined to their owning instances and
    /// consumption-time definitions (#2045), in `rows` order. A correlation
    /// whose [`instance_is_gone`] is skipped (eventual consistency / shard
    /// ordering, or retention eviction):
    /// `processDefinitionId` and `processDefinitionKey` are required result
    /// fields, so the row surfaces only once its instance join resolves, or
    /// with the definition it records.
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
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            if instance_is_gone(&self.store, &instances, &row) {
                continue;
            }
            let inst = instances.get(&row.instance_key);
            // The definition the instance ran when it CONSUMED the message
            // (#2045); the current-instance join is only the fallback for
            // rows projected before the snapshot existed. A restricted
            // caller's rows were judged by SQL already, which takes no such
            // fallback.
            let snapshot = snapshots.get(&(row.message_key, row.subscription_key));
            let Some((process_definition_id, process_definition_key, _)) =
                correlation_definition_attribution(
                    row.definition,
                    snapshot,
                    &definitions,
                    inst,
                    false,
                )
            else {
                continue;
            };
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

    /// The correlation `rows` that [`Self::correlated_entries`] keeps, joined
    /// only to the presence of their instance (#4151): the count-only rows of a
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
            .filter(|row| !instance_is_gone(&self.store, &instances, row))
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

    /// One page of `searchCorrelatedMessageSubscriptions`.
    ///
    /// `visible` is a restricted caller's readable process ids (#4136;
    /// `None`: every process). The restriction is part of every SQL read, so
    /// hidden rows are never loaded and never count against the candidate or
    /// group budget. `scan` ([`CorrWalk::scan`]) is the restricted caller's
    /// second attempt and all it may read.
    fn correlated_page(
        &self,
        filter: Option<&models::CorrelatedMessageSubscriptionFilter>,
        sort: &[query::SortKey],
        page_request: Option<&models::SearchQueryPageRequest>,
        visible: Option<&[String]>,
        mut scan: Option<&mut Allowance>,
    ) -> Result<CorrPage, CorrPageError> {
        // One shard set for the whole page: a store replaced meanwhile would
        // answer the join of rows read from the one before it.
        let fixed = Self {
            store: std::sync::Arc::new(self.store.fixed()),
            ..self.clone()
        };
        // One snapshot for both plans, off the indexed readers. A restricted
        // caller's first attempt needs one too: an attribution between the page
        // and its total would count a row the page misses.
        let _snapshot = if scan.is_some() {
            fixed.store.pin_scan_snapshot()
        } else if visible.is_some() {
            fixed.store.pin_snapshot()
        } else {
            fixed.store.pin()
        };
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
        if let Some(walk_order) = correlated_walk_order(sort)
            .filter(|(order, _)| walk_admitted(*order, &pushed, visible.is_some()))
        {
            let limits = (CANDIDATE_BUDGET, visible, scan.as_deref_mut());
            match fixed.correlated_page_walked(
                filter,
                &pushed,
                sort,
                walk_order,
                page_request,
                limits,
            ) {
                // The walk reads a tie group whole, so one gone instance can
                // fail it; the scan below reads past that group.
                Err(CorrPageError::Narrow(NarrowFilter::Budget(_))) if scan.is_some() => {}
                page => return page,
            }
        }
        if let Some(work) = scan {
            return fixed.correlated_page_scanned(
                filter,
                &pushed,
                sort,
                page_request,
                (visible, work),
            );
        }
        fixed.correlated_page_in_memory(filter, &pushed, sort, page_request, visible)
    }

    /// [`Self::correlated_page_in_memory`] charging only the rows whose
    /// instance is still projected ([`CorrWalk::scan`]).
    fn correlated_page_scanned(
        &self,
        filter: Option<&models::CorrelatedMessageSubscriptionFilter>,
        pushed: &Pushed,
        sort: &[query::SortKey],
        page: Option<&models::SearchQueryPageRequest>,
        (visible, work): (Option<&[String]>, &mut Allowance),
    ) -> Result<CorrPage, CorrPageError> {
        let mut matched = Vec::new();
        if let Some(predicates) = pushed.predicates("subscriptionKey", true) {
            let walk = CorrWalk {
                filter,
                predicates: &predicates,
                order: layer::CorrelationOrder::MessageKey,
                descending: false,
                backwards: false,
                budget: CANDIDATE_BUDGET,
                visible,
                scan: true,
                by_row: true,
            };
            for (_, shard) in self.store.shards() {
                let out =
                    self.walk_correlations(&shard, &walk, None, (usize::MAX, usize::MAX), work)?;
                matched.extend(out.kept);
            }
        }
        page_correlations(matched, sort, page)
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
        visible: Option<&[String]>,
    ) -> Result<CorrPage, CorrPageError> {
        let _snapshot = self.store.pin();
        let rows = self
            .correlation_rows(pushed, true, CANDIDATE_BUDGET, false, visible)?
            .into_iter()
            .flat_map(|(_, rows)| rows)
            .collect();
        let matched: Vec<CorrEntry> = self
            .correlated_entries(rows)?
            .into_iter()
            .filter(|e| corr_matches(filter, e))
            .collect();
        page_correlations(matched, sort, page)
    }

    /// Walks `shard`'s history in `walk` order strictly after `from`, in
    /// bounded chunks, checking the residual filter over each chunk: keeps
    /// the first `keep` matches and counts matches up to `count_upto` (at
    /// least `keep`). Charges at most `walk.budget` rows; running out
    /// before `keep` matches is the caller's 400 (narrow the filter), after
    /// it only bounds the count.
    fn walk_correlations(
        &self,
        shard: &ReadStore,
        walk: &CorrWalk<'_>,
        from: Option<layer::CorrelationPos>,
        (keep, count_upto): (usize, usize),
        split: &mut Allowance,
    ) -> Result<WalkOut<CorrEntry>, NarrowFilter> {
        let mut pos = from;
        let mut out = WalkOut {
            kept: Vec::new(),
            counted: 0,
            budget_stopped: false,
            gone: false,
        };
        let mut charged = 0usize;
        let mut chunk = first_chunk(shard, keep);
        // Up to `budget + 1` rows are read: the extra row is only a probe
        // that another candidate exists, so a shard holding exactly
        // `budget` candidates is served (and counted) exactly, as the
        // reference path serves it.
        let reach = walk.budget.saturating_add(1);
        while out.counted < count_upto.max(keep) {
            let n = if walk.scan {
                chunk.min(reach)
            } else {
                chunk.min(reach.saturating_sub(charged))
            };
            let read = shard.with_read_conn(|c| {
                let from = pos.as_ref();
                if walk.by_row {
                    layer::correlations_by_row(c, walk.predicates, from, n, walk.visible, split)
                } else {
                    layer::correlations_in_order_visible(
                        c,
                        walk.predicates,
                        (walk.order, walk.descending, walk.backwards),
                        from,
                        (n, walk.budget),
                        walk.visible,
                        split,
                    )
                }
            });
            #[cfg(test)]
            super::agent_wait::interleave::reach(
                super::agent_wait::interleave::Point::CorrelationsRead,
            );
            let mut rows = match read.map_err(narrow) {
                // Nothing is left to count with: the total is a lower bound.
                Err(NarrowFilter::Budget(_)) if split.is_spent() && out.kept.len() >= keep => {
                    out.budget_stopped = true;
                    break;
                }
                r => r?,
            };
            let exhausted = rows.len() < n;
            let in_budget = walk.budget.saturating_sub(charged);
            let mut over = false;
            if !walk.scan {
                over = rows.len() > in_budget;
                rows.truncate(in_budget);
                charged = charged.saturating_add(rows.len());
            }
            pos = rows.last().map(|r| walk.order.row_pos(r));
            // Count-only chunks skip the definition hydration when the
            // filter cannot observe it (#4151).
            let hydrate = out.kept.len() < keep || filter_needs_definition(walk.filter);
            let read = rows.len();
            let mut entries = if hydrate {
                self.correlated_entries(rows)?
            } else {
                self.correlated_entries_unhydrated(rows)?
            };
            if !walk.scan {
                out.gone |= entries.len() < read;
            } else {
                over = entries.len() > in_budget;
                entries.truncate(in_budget);
                charged = charged.saturating_add(entries.len());
            }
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

    /// The position a correlated-search cursor resumes from: the `pinned`
    /// one, wherever its row is now, else that of the history row it names,
    /// if that still exists and matches the filter. Like the in-memory path
    /// (which looks the cursor up among the matches), a cursor with nothing
    /// pinned whose row is gone or no longer matches is rejected, never
    /// restarted at the first page.
    fn correlated_cursor_pos(
        &self,
        filter: Option<&models::CorrelatedMessageSubscriptionFilter>,
        order: layer::CorrelationOrder,
        pinned: Option<layer::CorrelationPos>,
        (message_key, subscription_key): (u64, u64),
        field: &'static str,
    ) -> Result<layer::CorrelationPos, CorrPageError> {
        if let Some(pos) = pinned {
            return Ok(pos);
        }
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
                return Ok(order.row_pos(&row));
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
        (budget, visible, work): (usize, Option<&[String]>, Option<&mut Allowance>),
    ) -> Result<CorrPage, CorrPageError> {
        let _snapshot = self.store.pin();
        let scan = work.is_some();
        let window = page_window::<(u64, u64)>(page).map_err(CorrPageError::Cursor)?;
        let pinned = match window {
            PageWindow::Forward { after, .. } => after,
            PageWindow::Backward { before, .. } => Some(before),
        }
        .and_then(|key| {
            let values = query::pinned_position::<(u64, u64), _>(page, sort, corr_sort_field)?;
            order.pos(query::value_of_sort_val(values.first()?)?, key)
        });
        let Some(predicates) = pushed.predicates("subscriptionKey", true) else {
            // No row can match, so no cursor row can either.
            return match window {
                _ if pinned.is_some() => Ok(CorrPage {
                    items: Vec::new(),
                    response: query::page_response::<(u64, u64)>(0, None, None),
                    capped_by_gone: false,
                }),
                PageWindow::Forward { after: Some(_), .. } => {
                    Err(CorrPageError::Cursor(query::InvalidCursor {
                        field: "after",
                    }))
                }
                PageWindow::Backward { .. } => Err(CorrPageError::Cursor(query::InvalidCursor {
                    field: "before",
                })),
                PageWindow::Forward { .. } => Ok(CorrPage {
                    items: Vec::new(),
                    response: query::page_response::<(u64, u64)>(0, None, None),
                    capped_by_gone: false,
                }),
            };
        };
        if predicates
            .iter()
            .map(|p| p.values.len())
            .fold(0, usize::saturating_add)
            .saturating_add(order.seek_params())
            .saturating_add(1)
            .saturating_add(usize::from(visible.is_some()))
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
            visible,
            scan,
            by_row: false,
        };
        // One allowance for all the split stores; the page is paid first.
        let mut own = Allowance::for_files(budget.saturating_add(1));
        let split = work.unwrap_or(&mut own);
        let page_first = shards.iter().any(|s| s.is_split());
        // (from, backwards, keep, whether this walk also counts the total)
        let (from, backwards, keep, counts) = match window {
            PageWindow::Forward {
                after: None,
                start,
                limit,
            } => (None, false, start.saturating_add(limit), true),
            PageWindow::Forward {
                after: Some(k),
                limit,
                ..
            } => (
                Some(self.correlated_cursor_pos(filter, order, pinned, k, "after")?),
                false,
                limit,
                false,
            ),
            PageWindow::Backward { before, limit } => (
                Some(self.correlated_cursor_pos(filter, order, pinned, before, "before")?),
                true,
                limit,
                false,
            ),
        };
        let counts = counts && !page_first;
        // Every shard counts under its own budget, exactly as the reference
        // path reads each shard under its own budget, and the counts sum
        // unclipped: a shard that stopped at its budget makes the total a
        // lower bound (`hasMoreTotalItems`) instead of failing the page.
        let mut found = Vec::new();
        let mut total = 0usize;
        let mut capped = false;
        let mut capped_by_gone = false;
        let mut page_gone = false;
        for shard in &shards {
            let count_upto = if counts {
                budget.saturating_add(1)
            } else {
                keep
            };
            let out = self.walk_correlations(
                shard,
                &walk(backwards),
                from.clone(),
                (keep, count_upto),
                split,
            )?;
            if counts {
                total = total.saturating_add(out.counted);
                capped |= out.budget_stopped;
                capped_by_gone |= out.budget_stopped && out.gone;
            }
            // Its cost is taken from what the count has.
            page_gone |= out.gone;
            found.extend(out.kept);
        }
        if !counts {
            for shard in &shards {
                let out = self.walk_correlations(
                    shard,
                    &walk(false),
                    None,
                    (0, budget.saturating_add(1)),
                    split,
                )?;
                total = total.saturating_add(out.counted);
                capped |= out.budget_stopped;
                page_gone |= out.gone;
                capped_by_gone |= out.budget_stopped && page_gone;
            }
        }
        sort_corr_entries(&mut found, sort);
        let items: Vec<CorrEntry> = match window {
            PageWindow::Forward { start, limit, .. } => {
                found.into_iter().skip(start).take(limit).collect()
            }
            PageWindow::Backward { limit, .. } => {
                let skip = found.len().saturating_sub(limit);
                found.into_iter().skip(skip).collect()
            }
        };
        if capped {
            total = total.max(items.len());
        }
        let mut response = query::pinned_page_response(
            i64::try_from(total).unwrap_or(i64::MAX),
            sort,
            "",
            &items,
            corr_key,
            corr_sort_val,
        );
        response.has_more_total_items = capped;
        Ok(CorrPage {
            items,
            response,
            capped_by_gone,
        })
    }
}

/// The order a `searchMessageSubscriptions` sorted by `sort` can be walked
/// in (#4142): unsorted (the reference order is then the subscription key)
/// or one native column constant per subscription. `None` for a joined
/// attribute, `elementId` / `lastUpdatedDate` (they change between a
/// subscription's correlations), a computed or constant one, or several
/// keys: those keep the bounded in-memory path.
fn subscription_walk_order(sort: &[query::SortKey]) -> Option<(layer::SubscriptionOrder, bool)> {
    match sort {
        [] => Some((layer::SubscriptionOrder::SubscriptionKey, false)),
        [k] => layer::SubscriptionOrder::from_field(&k.field).map(|o| (o, k.descending)),
        _ => None,
    }
}

/// Whether a `searchMessageSubscriptions` filtered by `pushed` walks its
/// sources in `order` (#4142) rather than taking the bounded reference
/// path: only in the index-served subscription-key order, which sorts no
/// source (a keyed filter does not bound the candidates), and only while
/// the cursor seek still fits the parameter bound.
fn subscription_walk_admitted(order: layer::SubscriptionOrder, pushed: &Pushed) -> bool {
    // A keyed filter does not bound the candidates (one instance or one
    // non-interrupting subscription can have unboundedly many correlations),
    // so only the index-served order walks (#4142 review).
    order.index_served()
        && pushed
            .value_count()
            .saturating_add(order.seek_params())
            .saturating_add(1)
            <= layer::MAX_CANDIDATE_PARAMS
}

/// The stored value of `order`'s column for `e`; `None` where the entry has
/// none (a `START_EVENT` row has no instance, element instance or
/// correlation key), which the reference order sorts first.
fn subscription_order_value(order: layer::SubscriptionOrder, e: &MsgSubEntry) -> Option<Value> {
    use layer::SubscriptionOrder as O;
    match order {
        O::SubscriptionKey => Some(stored_key(e.subscription_key)),
        O::InstanceKey => e.process_instance_key.map(stored_key),
        O::ElementInstanceKey => e.element_instance_key.map(stored_key),
        O::MessageName => Some(Value::Text(e.message_name.clone())),
        O::CorrelationKey => e.correlation_key.clone().map(Value::Text),
    }
}

/// A `searchMessageSubscriptions` page and its response envelope.
struct MsgSubPage {
    items: Vec<MsgSubEntry>,
    response: models::SearchQueryPageResponse,
}

/// The page of a search whose scope admits no process (#4136): no row, after
/// checking the cursor as the search itself would, over its own key type `K`,
/// `sort`, `key_field` and `sort_field` ([`query::paginate_pinned`]).
pub(super) fn empty_page<K: query::CursorKey + Ord, R>(
    page: Option<&models::SearchQueryPageRequest>,
    sort: &[query::SortKey],
    key_field: &str,
    sort_field: impl Fn(&str) -> query::SortField<R>,
) -> Result<models::SearchQueryPageResponse, query::InvalidCursor> {
    let none = Vec::<(K, R)>::new();
    query::paginate_pinned::<R, R, K>(none, page, sort, key_field, sort_field).map(|p| p.response)
}

/// Sorts the `matched` subscriptions in the reference order and pages them.
fn page_subscriptions(
    mut matched: Vec<MsgSubEntry>,
    sort: &[query::SortKey],
    page: Option<&models::SearchQueryPageRequest>,
) -> Result<MsgSubPage, CorrPageError> {
    sort_msg_sub_entries(&mut matched, sort);
    let sorted: Vec<(u64, MsgSubEntry)> = matched
        .into_iter()
        .map(|e| (e.subscription_key, e))
        .collect();
    let page = query::paginate_pinned(
        sorted,
        page,
        sort,
        "messageSubscriptionKey",
        msg_sub_sort_field,
    )
    .map_err(CorrPageError::Cursor)?;
    Ok(MsgSubPage {
        items: page.items,
        response: page.response,
    })
}

/// A walked `searchMessageSubscriptions` source read from SQL. Start
/// subscriptions are a small table, read budgeted and merged in memory.
#[derive(Clone, Copy)]
enum SubSource {
    /// Open instance-scoped rows (`message_subscriptions`).
    Open,
    /// The settled history: the latest correlation of each subscription
    /// that is no longer open.
    Settled,
}

/// Subscription keys per batched latest-correlation read of a settled chunk
/// (#4142 review). The read itself fits any accepted filter's values next to
/// a batch, so a wide filter never shrinks it (#4136 review).
const SETTLED_KEY_BATCH: usize = 500;

/// One ordered walk over one source of one shard.
struct SubWalk<'a> {
    filter: Option<&'a models::MessageSubscriptionFilter>,
    source: SubSource,
    predicates: &'a [Predicate],
    order: layer::SubscriptionOrder,
    descending: bool,
    backwards: bool,
    /// Rows read per source and shard at most (plus one probe row).
    budget: usize,
    /// As [`CorrWalk::scope`], over entries.
    scope: Option<&'a ReadScope>,
    /// See [`ServerImpl::open_entries`].
    restricted: bool,
}

/// The entries of one chunk of a restricted walk (#4136) that count against
/// its budget: those `scope` admits, cut to the `in_budget` left. Returns
/// them with whether one more existed. Hidden entries never match the filter
/// (it carries the scope), so dropping them here changes no result.
fn charge_visible<T>(
    entries: Vec<T>,
    scope: &ReadScope,
    in_budget: usize,
    process_id: impl Fn(&T) -> &str,
) -> (Vec<T>, bool) {
    let mut visible: Vec<T> = entries
        .into_iter()
        .filter(|e| scope.admits(process_id(e)))
        .collect();
    let over = visible.len() > in_budget;
    visible.truncate(in_budget);
    (visible, over)
}

/// One chunk a [`SubWalk`] read.
struct SubChunk {
    /// Rows the read returned (before the budget cut).
    read: usize,
    /// Rows kept within the budget.
    kept_rows: usize,
    /// The walk position of the last kept row.
    last: Option<layer::SubscriptionPos>,
    /// The kept rows' entries, in walk order.
    entries: Vec<MsgSubEntry>,
}

impl ServerImpl {
    /// One page of `searchMessageSubscriptions`.
    ///
    /// `scope` is `None` on the first attempt, where every row read counts
    /// against the candidate budget. A restricted caller's retry passes its
    /// scope, under scan admission: only rows it may read count, so hidden
    /// rows never fail the search (#4136). `restricted` is whether the caller
    /// may not read every process, on either attempt.
    fn subscription_page(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        sort: &[query::SortKey],
        page_request: Option<&models::SearchQueryPageRequest>,
        scope: Option<&ReadScope>,
        restricted: bool,
    ) -> Result<MsgSubPage, CorrPageError> {
        // As in [`Self::correlated_page`].
        let fixed = Self {
            store: std::sync::Arc::new(self.store.fixed()),
            ..self.clone()
        };
        // One snapshot for every plan, as there: each reads in several steps,
        // and an attribution between two of them would show a part of it.
        let _snapshot = if scope.is_some() {
            fixed.store.pin_scan_snapshot()
        } else if restricted {
            fixed.store.pin_snapshot()
        } else {
            fixed.store.pin()
        };
        let pushed = Pushed::open(filter);
        // A sort every source can be walked in (#4142) reads only the page's
        // candidates; any other sort (a joined attribute, `elementId`,
        // `lastUpdatedDate`, several keys) keeps the bounded in-memory
        // reference path. The walk is taken only where it never sorts a whole
        // source: the index-served `messageSubscriptionKey` order, filtered or not;
        // a keyed filter does not bound the candidates.
        match (
            subscription_walk_order(sort)
                .filter(|(order, _)| subscription_walk_admitted(*order, &pushed)),
            scope,
        ) {
            (Some(walk_order), _) => fixed.subscription_page_walked(
                filter,
                &pushed,
                sort,
                walk_order,
                page_request,
                (CANDIDATE_BUDGET, scope, restricted),
            ),
            (None, None) => {
                fixed.subscription_page_in_memory(filter, sort, page_request, restricted)
            }
            (None, Some(scope)) => fixed.subscription_page_scoped(
                filter,
                &pushed,
                sort,
                page_request,
                CANDIDATE_BUDGET,
                scope,
            ),
        }
    }

    /// The start subscriptions matching `filter`. A restricted caller's
    /// `scope` is pushed into the read (#4136), so a hidden subscription is
    /// never loaded and never charged against `budget`.
    fn start_matches(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        wants: &SourceWants,
        pushed: &Pushed,
        budget: usize,
        scope: Option<&ReadScope>,
    ) -> Result<Vec<MsgSubEntry>, NarrowFilter> {
        if !wants.start {
            return Ok(Vec::new());
        }
        let visible: Option<Vec<String>> = match scope {
            None | Some(ReadScope::All) => None,
            Some(ReadScope::Only(ids)) => Some(ids.iter().cloned().collect()),
        };
        let rows = self.start_subscription_rows(pushed, budget, visible.as_deref())?;
        let mut entries = self.start_entries(rows)?;
        entries.retain(|e| msg_sub_matches(filter, e));
        Ok(entries)
    }

    /// [`Self::subscription_page_in_memory`] for a restricted caller (#4136):
    /// each source is walked in key order, so only the rows `scope` admits
    /// are held and counted against `budget` (per source and shard).
    fn subscription_page_scoped(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        pushed: &Pushed,
        sort: &[query::SortKey],
        page: Option<&models::SearchQueryPageRequest>,
        budget: usize,
        scope: &ReadScope,
    ) -> Result<MsgSubPage, CorrPageError> {
        let wants = SourceWants::of(filter, SubscriptionHistory::Include);
        // One allowance for all the split stores.
        let mut split = Allowance::for_files(budget.saturating_add(1));
        let mut matched = self.start_matches(filter, &wants, pushed, budget, Some(scope))?;
        let mut seen = std::collections::HashSet::new();
        for (wanted, source, field) in [
            (wants.open, SubSource::Open, "messageSubscriptionKey"),
            (wants.settled, SubSource::Settled, "subscriptionKey"),
        ] {
            let Some(predicates) = wanted.then(|| pushed.predicates(field, false)).flatten() else {
                continue;
            };
            let walk = SubWalk {
                filter,
                source,
                predicates: &predicates,
                order: layer::SubscriptionOrder::SubscriptionKey,
                descending: false,
                backwards: false,
                budget,
                scope: Some(scope),
                restricted: true,
            };
            for (_, shard) in self.store.shards() {
                let all = (usize::MAX, usize::MAX);
                let out =
                    self.walk_subscriptions(&shard, &walk, None, all, &mut seen, &mut split)?;
                matched.extend(out.kept);
            }
        }
        page_subscriptions(matched, sort, page)
    }

    /// The reference path: every candidate under the per-shard budget,
    /// joined, matched, sorted and paged in memory. Serves the sorts no
    /// walk orders ([`subscription_walk_order`]).
    fn subscription_page_in_memory(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        sort: &[query::SortKey],
        page: Option<&models::SearchQueryPageRequest>,
        restricted: bool,
    ) -> Result<MsgSubPage, CorrPageError> {
        let matched = self.matched_message_subscriptions_within(
            filter,
            SubscriptionHistory::Include,
            CANDIDATE_BUDGET,
            restricted,
        )?;
        page_subscriptions(matched, sort, page)
    }

    /// Reads one chunk of `walk` on `shard`: at most `n` rows strictly after
    /// `pos`, of which the first `in_budget` are kept and turned into
    /// entries (settled rows: one per subscription, its latest correlation,
    /// unless the subscription is still open).
    fn subscription_chunk(
        &self,
        shard: &ReadStore,
        walk: &SubWalk<'_>,
        pos: Option<&layer::SubscriptionPos>,
        (n, in_budget): (usize, usize),
        split: &mut Allowance,
    ) -> Result<SubChunk, NarrowFilter> {
        let read = layer::SubscriptionWalk {
            order: walk.order,
            descending: walk.descending,
            backwards: walk.backwards,
            from: pos,
            limit: n,
        };
        match walk.source {
            SubSource::Open => {
                let mut open = shard
                    .with_read_conn(|c| {
                        layer::open_subscriptions_in_order(c, walk.predicates, read, split)
                    })
                    .map_err(narrow)?;
                let returned = open.rows.len();
                open.rows.truncate(in_budget);
                let last = open.rows.last().map(|r| layer::SubscriptionPos {
                    at: walk.order.open_value(r),
                    subscription_key: r.subscription_key,
                });
                Ok(SubChunk {
                    read: returned,
                    kept_rows: open.rows.len(),
                    last,
                    entries: self.open_entries(shard, open, walk.restricted)?,
                })
            }
            SubSource::Settled => {
                let mut rows = shard
                    .with_read_conn(|c| {
                        layer::settled_correlations_in_order(c, walk.predicates, read, split)
                    })
                    .map_err(narrow)?;
                #[cfg(test)]
                super::agent_wait::interleave::reach(
                    super::agent_wait::interleave::Point::CorrelationsRead,
                );
                let returned = rows.len();
                rows.truncate(in_budget);
                let last = rows.last().map(|r| layer::SubscriptionPos {
                    at: walk.order.correlation_value(r),
                    subscription_key: r.subscription_key,
                });
                // A subscription's rows are adjacent in walk order.
                let mut keys: Vec<u64> = Vec::new();
                for r in &rows {
                    if keys.last() != Some(&r.subscription_key) {
                        keys.push(r.subscription_key);
                    }
                }
                let open = open_subscription_keys(&self.store, &keys)?;
                keys.retain(|k| !open.contains(k));
                // One latest-correlation read per bounded key batch, then
                // restored to walk order.
                let mut by_key = std::collections::HashMap::with_capacity(keys.len());
                for part in keys.chunks(SETTLED_KEY_BATCH) {
                    let got = shard
                        .with_read_conn(|c| {
                            layer::latest_settled_correlations(c, walk.predicates, part, split)
                        })
                        .map_err(narrow)?;
                    by_key.extend(got.into_iter().map(|r| (r.subscription_key, r)));
                }
                let latest: Vec<_> = keys.iter().filter_map(|k| by_key.remove(k)).collect();
                Ok(SubChunk {
                    read: returned,
                    kept_rows: rows.len(),
                    last,
                    entries: self.settled_entries(
                        self.attributable_correlations(shard, latest, walk.restricted),
                        walk.restricted,
                    )?,
                })
            }
        }
    }

    /// Walks one source of `shard` in `walk` order strictly after `from`,
    /// in bounded chunks, checking the residual filter over each chunk:
    /// keeps the first `keep` matches and counts matches up to `count_upto`
    /// (at least `keep`). Reads at most `walk.budget` rows plus one probe;
    /// running out before `keep` matches is the caller's 400 (narrow the
    /// filter), after it only bounds the count.
    ///
    /// `seen` carries the open subscriptions this search already counted
    /// across its walks: an open walk records every match it counts, and a
    /// settled walk skips them, so a subscription correlated between the two
    /// reads is never returned or counted twice (#4142 review).
    fn walk_subscriptions(
        &self,
        shard: &ReadStore,
        walk: &SubWalk<'_>,
        from: Option<layer::SubscriptionPos>,
        (keep, count_upto): (usize, usize),
        seen: &mut std::collections::HashSet<u64>,
        split: &mut Allowance,
    ) -> Result<WalkOut<MsgSubEntry>, NarrowFilter> {
        let mut pos = from;
        let mut out = WalkOut {
            kept: Vec::new(),
            counted: 0,
            budget_stopped: false,
            gone: false,
        };
        let mut scanned = 0usize;
        let mut chunk = first_chunk(shard, keep);
        let reach = walk.budget.saturating_add(1);
        while out.counted < count_upto.max(keep) {
            let in_budget = walk.budget.saturating_sub(scanned);
            // As in `walk_correlations`: hidden rows are read, not charged.
            let (n, cut) = match walk.scope {
                None => (chunk.min(reach.saturating_sub(scanned)), in_budget),
                Some(_) => (chunk.min(reach.max(WALK_CHUNK)), usize::MAX),
            };
            let read = self.subscription_chunk(shard, walk, pos.as_ref(), (n, cut), split);
            let mut got = match read {
                // Nothing is left to count with: the total is a lower bound.
                Err(NarrowFilter::Budget(_)) if split.is_spent() && out.kept.len() >= keep => {
                    out.budget_stopped = true;
                    break;
                }
                r => r?,
            };
            let exhausted = got.read < n;
            let over = match walk.scope {
                None => {
                    scanned = scanned.saturating_add(got.kept_rows);
                    got.read > in_budget
                }
                Some(scope) => {
                    let (visible, over) =
                        charge_visible(got.entries, scope, in_budget, |e| &e.process_definition_id);
                    scanned = scanned.saturating_add(visible.len());
                    got.entries = visible;
                    over
                }
            };
            if got.last.is_some() {
                pos = got.last;
            }
            for e in got.entries {
                if !msg_sub_matches(walk.filter, &e) {
                    continue;
                }
                match walk.source {
                    SubSource::Open => {
                        seen.insert(e.subscription_key);
                    }
                    SubSource::Settled => {
                        if seen.contains(&e.subscription_key) {
                            continue;
                        }
                    }
                }
                out.counted += 1;
                if out.kept.len() < keep {
                    out.kept.push(e);
                }
            }
            if over {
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

    /// The entry a `searchMessageSubscriptions` cursor names, if it is still
    /// among the filter's matches. Like the in-memory path (which looks the
    /// cursor up among the matches), a cursor whose subscription is gone, or
    /// no longer matches, is rejected, never restarted at the first page.
    fn subscription_cursor_entry(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        (wants_open, settled, restricted): (bool, Option<&[Predicate]>, bool),
        starts: &[MsgSubEntry],
        (key, field): (u64, &'static str),
        split: &mut Allowance,
    ) -> Result<MsgSubEntry, CorrPageError> {
        let invalid = || CorrPageError::Cursor(query::InvalidCursor { field });
        if let Some(e) = starts.iter().find(|e| e.subscription_key == key) {
            return Ok(e.clone());
        }
        for (_, shard) in self.store.shards() {
            let open = shard
                .with_read_conn(|c| layer::open_subscription_by_key(c, key))
                .map_err(narrow)?;
            if !open.rows.is_empty() {
                // Still open: never a settled row.
                if !wants_open {
                    return Err(invalid());
                }
                return self
                    .open_entries(&shard, open, restricted)?
                    .into_iter()
                    .find(|e| msg_sub_matches(filter, e))
                    .ok_or_else(invalid);
            }
        }
        let Some(predicates) = settled else {
            return Err(invalid());
        };
        for (_, shard) in self.store.shards() {
            let row = shard
                .with_read_conn(|c| layer::latest_settled_correlation(c, predicates, key, split))
                .map_err(narrow)?;
            if let Some(row) = row {
                return self
                    .settled_entries(
                        self.attributable_correlations(&shard, vec![row], restricted),
                        restricted,
                    )?
                    .into_iter()
                    .find(|e| msg_sub_matches(filter, e))
                    .ok_or_else(invalid);
            }
        }
        Err(invalid())
    }

    /// The paged keyed read (#4142): each shard walks its open rows and its
    /// settled history in the requested order from the cursor position,
    /// checks the residual filter in bounded chunks and stops once it holds
    /// the page; start subscriptions (a small table) are read budgeted and
    /// merged in memory. The per-source pages merge in the reference order,
    /// so the candidate budget applies after the cursor, not to the whole
    /// filter. The total is counted by the same walks from the first row, up
    /// to `budget` rows per source and shard (beyond it, a lower bound with
    /// `hasMoreTotalItems`). Page-for-page identical to
    /// [`Self::subscription_page_in_memory`] wherever that one answers.
    fn subscription_page_walked(
        &self,
        filter: Option<&models::MessageSubscriptionFilter>,
        pushed: &Pushed,
        sort: &[query::SortKey],
        (order, descending): (layer::SubscriptionOrder, bool),
        page: Option<&models::SearchQueryPageRequest>,
        (budget, scope, restricted): (usize, Option<&ReadScope>, bool),
    ) -> Result<MsgSubPage, CorrPageError> {
        let window = page_window::<u64>(page).map_err(CorrPageError::Cursor)?;
        let wants = SourceWants::of(filter, SubscriptionHistory::Include);
        let open_preds = wants
            .open
            .then(|| pushed.predicates("messageSubscriptionKey", false))
            .flatten();
        let settled_preds = wants
            .settled
            .then(|| pushed.predicates("subscriptionKey", false))
            .flatten();
        let starts = self.start_matches(filter, &wants, pushed, budget, scope)?;
        // One allowance for all the split stores; the page is paid first.
        let mut split = Allowance::for_files(budget.saturating_add(1));
        let mut cursor_entry = |key: u64, field: &'static str| {
            self.subscription_cursor_entry(
                filter,
                (wants.open, settled_preds.as_deref(), restricted),
                &starts,
                (key, field),
                &mut split,
            )
        };
        // (cursor, backwards, keep, whether this walk also counts the total)
        let (cursor, backwards, keep, counts) = match window {
            PageWindow::Forward {
                after: None,
                start,
                limit,
            } => (None, false, start.saturating_add(limit), true),
            PageWindow::Forward {
                after: Some(k),
                limit,
                ..
            } => (Some(cursor_entry(k, "after")?), false, limit, false),
            PageWindow::Backward { before, limit } => {
                (Some(cursor_entry(before, "before")?), true, limit, false)
            }
        };
        // The SQL walks' start: strictly after the cursor's position. A
        // cursor without a value in this order (a start subscription) sorts
        // first, so a walk running up the order starts at its first row and
        // one running down has nothing left.
        let walk_ascending = descending == backwards;
        let from = match &cursor {
            None => Some(None),
            Some(c) => match subscription_order_value(order, c) {
                Some(at) => Some(Some(layer::SubscriptionPos {
                    at,
                    subscription_key: c.subscription_key,
                })),
                None if walk_ascending => Some(None),
                None => None,
            },
        };
        let mut sources: Vec<(SubSource, &[Predicate])> = Vec::new();
        if let Some(p) = &open_preds {
            sources.push((SubSource::Open, p));
        }
        if let Some(p) = &settled_preds {
            sources.push((SubSource::Settled, p));
        }
        let shards: Vec<std::sync::Arc<ReadStore>> =
            self.store.shards().into_iter().map(|(_, s)| s).collect();
        let counts = counts && !shards.iter().any(|s| s.is_split());
        // Every source and shard counts under its own budget, exactly as the
        // reference path reads each under its own budget, and the counts sum
        // unclipped: one that stopped at its budget makes the total a lower
        // bound (`hasMoreTotalItems`) instead of failing the page.
        let mut found = Vec::new();
        let mut total = starts.len();
        let mut capped = false;
        let mut seen = std::collections::HashSet::new();
        for &(source, predicates) in &sources {
            for shard in &shards {
                let Some(from) = &from else {
                    break;
                };
                let count_upto = if counts {
                    budget.saturating_add(1)
                } else {
                    keep
                };
                let out = self.walk_subscriptions(
                    shard,
                    &SubWalk {
                        filter,
                        source,
                        predicates,
                        order,
                        descending,
                        backwards,
                        budget,
                        scope,
                        restricted,
                    },
                    from.clone(),
                    (keep, count_upto),
                    &mut seen,
                    &mut split,
                )?;
                if counts {
                    total = total.saturating_add(out.counted);
                    capped |= out.budget_stopped;
                }
                found.extend(out.kept);
            }
        }
        if !counts {
            let mut seen = std::collections::HashSet::new();
            for &(source, predicates) in &sources {
                for shard in &shards {
                    let out = self.walk_subscriptions(
                        shard,
                        &SubWalk {
                            filter,
                            source,
                            predicates,
                            order,
                            descending,
                            backwards: false,
                            budget,
                            scope,
                            restricted,
                        },
                        None,
                        (0, budget.saturating_add(1)),
                        &mut seen,
                        &mut split,
                    )?;
                    total = total.saturating_add(out.counted);
                    capped |= out.budget_stopped;
                }
            }
        }
        // Start subscriptions: placed around the cursor in the reference
        // order itself.
        match &cursor {
            None => found.extend(starts),
            Some(c) => {
                let mut all = starts;
                if !all.iter().any(|e| e.subscription_key == c.subscription_key) {
                    all.push(c.clone());
                }
                sort_msg_sub_entries(&mut all, sort);
                if let Some(at) = all
                    .iter()
                    .position(|e| e.subscription_key == c.subscription_key)
                {
                    if backwards {
                        all.truncate(at);
                        found.extend(all);
                    } else {
                        found.extend(all.into_iter().skip(at.saturating_add(1)));
                    }
                }
            }
        }
        sort_msg_sub_entries(&mut found, sort);
        let items: Vec<MsgSubEntry> = match window {
            PageWindow::Forward { start, limit, .. } => {
                found.into_iter().skip(start).take(limit).collect()
            }
            PageWindow::Backward { limit, .. } => {
                let skip = found.len().saturating_sub(limit);
                found.into_iter().skip(skip).collect()
            }
        };
        if capped {
            total = total.max(items.len());
        }
        let mut response = query::pinned_page_response(
            i64::try_from(total).unwrap_or(i64::MAX),
            sort,
            "messageSubscriptionKey",
            &items,
            |e| e.subscription_key,
            msg_sub_sort_val,
        );
        response.has_more_total_items = capped;
        Ok(MsgSubPage { items, response })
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
                // Each was consumed under what its instance runs.
                c.execute(
                    "INSERT OR IGNORE INTO message_correlation_definitions (message_key, \
                     subscription_key, instance_key, process_definition_key, event_position) \
                     SELECT h.message_key, h.subscription_key, i.key, i.process_definition_key, 0 \
                     FROM correlated_message_subscriptions h \
                     JOIN process_instances i ON i.key = h.instance_key",
                    [],
                )?;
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

    /// #4136 review: a restricted caller's visibility clause binds one more
    /// parameter, so at the boundary the walk is not admitted for it and the
    /// search takes the reference path instead of a 400 (the unrestricted
    /// walk at the same filter still fits).
    #[test]
    fn restricted_walk_admission_reserves_the_visibility_parameter() {
        let order = layer::CorrelationOrder::MessageKey;
        let n = layer::MAX_CANDIDATE_PARAMS - order.seek_params() - 1;
        let names: Vec<String> = (0..n).map(|i| format!("m{i}")).collect();
        let pushed = Pushed::correlated(Some(
            &serde_json::from_value(serde_json::json!({"messageName": {"$in": names}})).unwrap(),
        ));
        assert_eq!(pushed.value_count(), n);
        assert!(walk_admitted(order, &pushed, false));
        assert!(!walk_admitted(order, &pushed, true));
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
            assert_eq!(walk_admitted(order, &unfiltered, false), served, "{field}");
            assert_eq!(walk_admitted(order, &by_name, false), served, "{field}");
            assert!(walk_admitted(order, &by_instance, false), "{field}");
            assert!(walk_admitted(order, &by_message, false), "{field}");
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
        let Ok(rows) = server.correlation_rows(
            &Pushed::correlated(None),
            true,
            CANDIDATE_BUDGET,
            false,
            None,
        ) else {
            panic!("rows");
        };
        let rows: Vec<_> = rows.into_iter().flat_map(|(_, rows)| rows).collect();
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
            .correlated_page_in_memory(None, &Pushed::correlated(None), &[], None, None)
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
                                (CANDIDATE_BUDGET, None, None),
                            )
                            .ok()
                            .expect("walked page");
                        let reference = server
                            .correlated_page_in_memory(
                                filter.as_ref(),
                                &pushed,
                                &sort,
                                page.as_ref(),
                                None,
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
                (CANDIDATE_BUDGET, None, None),
            );
            let reference = server.correlated_page_in_memory(None, &pushed, &[], Some(&p), None);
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
                (budget, None, None),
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
            .correlated_page_in_memory(Some(&one), &narrowed, &[], None, None)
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
                (89, None, None),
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
                            (CANDIDATE_BUDGET, None, None),
                        )
                        .ok()
                        .expect("walked page");
                    let reference = server
                        .correlated_page_in_memory(
                            filter.as_ref(),
                            &pushed,
                            &sort,
                            Some(&page),
                            None,
                        )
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
                (400, None, None),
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

    /// Seeds the three `searchMessageSubscriptions` sources on the server's
    /// first read-model shard: open subscriptions (some still open after a
    /// non-interrupting correlation), a settled history with several
    /// correlations per subscription (some message-start rows, some owned by
    /// the unprojected instance 106), high-partition keys, and message start
    /// subscriptions with their definitions.
    fn seed_subscriptions(server: &ServerImpl, open: i64, settled: i64) {
        let shards = server.store.shards();
        let (_, shard) = shards.first().expect("a shard");
        let high = ((5000u64 << 51) | 3) as i64;
        shard
            .with_read_conn(|c| {
                use nanobpmn_read_model::query::rusqlite::params;
                for i in 0..6i64 {
                    c.execute(
                        "INSERT INTO process_instances (key, process_id, \
                         process_definition_id, process_definition_key, version, state, \
                         start_date_ms, has_incident, tags, business_id) \
                         VALUES (?1, ?2, ?2, ?3, 1, 0, 0, 0, '[]', ?4)",
                        params![
                            100 + i,
                            format!("proc{}", i % 3),
                            (900 + i).to_string(),
                            (i % 2 == 0).then(|| format!("b{i}")),
                        ],
                    )?;
                    c.execute(
                        "INSERT INTO process_definitions (key, process_id, version) \
                         VALUES (?1, ?2, ?3)",
                        params![900 + i, format!("proc{}", i % 3), 1 + i % 2],
                    )?;
                }
                // Attributes constant per subscription, derived from its key.
                let attrs = |s: i64| {
                    let u = (s as u64) % 1000;
                    (
                        100 + (u % 7) as i64,
                        500 + (u % 9) as i64,
                        format!("msg{}", u % 3),
                        format!("ck{}", u % 5),
                    )
                };
                let sub_key = |i: i64| if i % 13 == 0 { high - i } else { 3000 + i * 3 };
                for i in 0..open {
                    let s = sub_key(i);
                    let (inst, eik, name, ck) = attrs(s);
                    c.execute(
                        "INSERT INTO message_subscriptions (subscription_key, instance_key, \
                         element_instance_key, element_id, message_name, correlation_key, \
                         created_at_ms, business_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                        params![
                            s,
                            inst,
                            eik,
                            format!("el{}", i % 4),
                            name,
                            ck,
                            i % 10,
                            (i % 3 == 0).then_some("hit"),
                        ],
                    )?;
                }
                for i in 0..settled {
                    // Three correlations per subscription; every fifth
                    // subscription is one of the open ones above.
                    let g = i / 3;
                    let s = if g % 5 == 0 {
                        sub_key(g % open.max(1))
                    } else if g % 17 == 0 {
                        high + g
                    } else {
                        // Insertion order runs against key order.
                        1_000_000 - g * 11
                    };
                    let (inst, eik, name, ck) = attrs(s);
                    let eik = if g % 11 == 1 { 0 } else { eik };
                    c.execute(
                        "INSERT INTO correlated_message_subscriptions (message_key, \
                         subscription_key, instance_key, element_instance_key, element_id, \
                         message_name, correlation_key, correlation_time_ms, partition_id, \
                         business_id, subscription_business_id, \
                         subscription_business_id_captured) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, NULL, ?9, 1)",
                        params![
                            2000 + i,
                            s,
                            inst,
                            eik,
                            format!("el{}", i % 4),
                            name,
                            ck,
                            i % 10,
                            (g % 3 == 0).then_some("hit"),
                        ],
                    )?;
                }
                for (name, def) in [("msg1", 900), ("start-a", 901), ("start-b", 904)] {
                    c.execute(
                        "INSERT INTO message_start_subscriptions (message_name, \
                         process_definition_key, process_id, start_element_id, tool_name, \
                         tool_properties, created_at_ms) VALUES (?1, ?2, 'p', 'start', NULL, \
                         '{}', 3)",
                        params![name, def],
                    )?;
                }
                Ok(())
            })
            .expect("seed");
    }

    /// #4142 review: a subscription an open walk already counted is skipped
    /// by the settled walk of the same search, so one correlated between the
    /// two reads (open row seen, then a settled row) is never paged or
    /// counted twice. Simulated by handing the settled walk the keys a prior
    /// open walk recorded, including ones that have only settled rows now.
    #[tokio::test]
    async fn settled_walk_skips_subscriptions_the_open_walk_counted() {
        let server = ServerImpl::default();
        seed_subscriptions(&server, 30, 90);
        let pushed = Pushed::open(None);
        let shards = server.store.shards();
        let (_, shard) = shards.first().expect("a shard");
        let walk = |source, predicates: &[Predicate], seen: &mut std::collections::HashSet<u64>| {
            server
                .walk_subscriptions(
                    shard,
                    &SubWalk {
                        filter: None,
                        source,
                        predicates,
                        order: layer::SubscriptionOrder::SubscriptionKey,
                        descending: false,
                        backwards: false,
                        budget: CANDIDATE_BUDGET,
                        scope: None,
                        restricted: false,
                    },
                    None,
                    (usize::MAX, usize::MAX),
                    seen,
                    &mut Allowance::for_files(0),
                )
                .unwrap_or_else(|_| panic!("walk"))
        };
        let open_preds = pushed
            .predicates("messageSubscriptionKey", false)
            .expect("open predicates");
        let settled_preds = pushed
            .predicates("subscriptionKey", false)
            .expect("settled predicates");
        let mut seen = std::collections::HashSet::new();
        let open = walk(SubSource::Open, &open_preds, &mut seen);
        assert!(open.counted > 0);
        assert_eq!(
            seen.len(),
            open.counted,
            "the open walk records what it counts"
        );
        let all_settled = walk(SubSource::Settled, &settled_preds, &mut Default::default());
        let raced: Vec<u64> = all_settled
            .kept
            .iter()
            .take(3)
            .map(|e| e.subscription_key)
            .collect();
        assert_eq!(raced.len(), 3);
        // The raced subscriptions were open when the open walk read them.
        seen.extend(raced.iter().copied());
        let settled = walk(SubSource::Settled, &settled_preds, &mut seen);
        assert_eq!(settled.counted, all_settled.counted - 3);
        assert!(
            settled
                .kept
                .iter()
                .all(|e| !raced.contains(&e.subscription_key))
        );
    }

    /// #4142 review: the batched latest-correlation read returns, per key,
    /// exactly the row the single-key seek returns, across batches with keys
    /// that have no matching correlation.
    #[tokio::test]
    async fn batched_latest_correlations_equal_the_per_key_seek() {
        let server = ServerImpl::default();
        seed_subscriptions(&server, 30, 900);
        let shards = server.store.shards();
        let (_, shard) = shards.first().expect("a shard");
        let filter: models::MessageSubscriptionFilter =
            serde_json::from_value(serde_json::json!({ "messageName": "msg1" })).unwrap();
        for f in [None, Some(&filter)] {
            let preds = Pushed::open(f)
                .predicates("subscriptionKey", false)
                .expect("settled predicates");
            let keys: Vec<u64> = shard
                .with_read_conn(|c| {
                    let mut st = c.prepare(
                        "SELECT DISTINCT subscription_key FROM correlated_message_subscriptions",
                    )?;
                    let rows = st.query_map([], |r| r.get::<_, i64>(0))?;
                    rows.map(|r| r.map(|k| k as u64))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(Into::into)
                })
                .expect("keys");
            let mut keys = keys;
            keys.push(42); // no correlation at all
            let batched: std::collections::HashMap<u64, (u64, u64)> = shard
                .with_read_conn(|c| {
                    layer::latest_settled_correlations(
                        c,
                        &preds,
                        &keys,
                        &mut Allowance::for_files(0),
                    )
                })
                .expect("batched")
                .into_iter()
                .map(|r| (r.subscription_key, (r.message_key, r.subscription_key)))
                .collect();
            for k in &keys {
                let one = shard
                    .with_read_conn(|c| {
                        layer::latest_settled_correlation(
                            c,
                            &preds,
                            *k,
                            &mut Allowance::for_files(0),
                        )
                    })
                    .expect("single")
                    .map(|r| (r.message_key, r.subscription_key));
                assert_eq!(batched.get(k).copied(), one, "{k}");
            }
        }
    }

    fn sub_keys(p: &MsgSubPage) -> Vec<u64> {
        p.items.iter().map(|e| e.subscription_key).collect()
    }

    /// Pages the walked and the reference read through every forward page
    /// (by `endCursor`), back from each page (by `startCursor`), by offset
    /// and unpaged, asserting both agree; returns the pages compared.
    fn compare_subscription_pages(
        server: &ServerImpl,
        filter: Option<&models::MessageSubscriptionFilter>,
        sort: &[query::SortKey],
        (limit, back): (usize, usize),
        budget: usize,
    ) -> usize {
        let pushed = Pushed::open(filter);
        let order = subscription_walk_order(sort).expect("walkable");
        let sort_label: Vec<(&str, bool)> = sort
            .iter()
            .map(|k| (k.field.as_str(), k.descending))
            .collect();
        let both = |page: Option<models::SearchQueryPageRequest>| {
            let walked = server
                .subscription_page_walked(
                    filter,
                    &pushed,
                    sort,
                    order,
                    page.as_ref(),
                    (budget, None, false),
                )
                .ok()
                .expect("walked page");
            let reference = server
                .subscription_page_in_memory(filter, sort, page.as_ref(), false)
                .ok()
                .expect("reference page");
            assert_eq!(
                sub_keys(&walked),
                sub_keys(&reference),
                "{filter:?} {sort_label:?} {page:?}"
            );
            assert_eq!(
                walked.response, reference.response,
                "{filter:?} {sort_label:?} {page:?}"
            );
            walked
        };
        let mut compared = 0;
        let mut after: Option<String> = None;
        loop {
            let page = both(Some(
                serde_json::from_value(serde_json::json!({ "limit": limit, "after": after }))
                    .unwrap(),
            ));
            compared += 1;
            if let Some(start) = cursor(&page.response.start_cursor) {
                both(Some(
                    serde_json::from_value(serde_json::json!({ "limit": back, "before": start }))
                        .unwrap(),
                ));
            }
            assert!(compared < 200, "paging terminates");
            match cursor(&page.response.end_cursor) {
                Some(end) if page.items.len() == limit => after = Some(end),
                _ => break,
            }
        }
        both(Some(
            serde_json::from_value(serde_json::json!({ "from": 5, "limit": 6 })).unwrap(),
        ));
        both(None);
        compared
    }

    /// #4142: the walked `searchMessageSubscriptions` read (open rows and
    /// settled history walked in order from the cursor, start subscriptions
    /// merged in memory, residual filter checked per chunk) returns exactly
    /// the reference in-memory page, cursors and total for every walkable
    /// sort, filters with and without residual parts (state, type, joined
    /// attributes), forward / offset / backward pages, high-partition keys,
    /// still-open correlated subscriptions and unprojected instances.
    #[tokio::test]
    async fn walked_subscription_pages_equal_the_in_memory_reference() {
        let server = ServerImpl::default();
        seed_subscriptions(&server, 40, 90);
        let all = server
            .subscription_page_in_memory(None, &[], None, false)
            .ok()
            .expect("reference page");
        let states: std::collections::BTreeSet<String> = all
            .items
            .iter()
            .map(|e| format!("{}/{}", e.state, msg_sub_type_str(e)))
            .collect();
        assert_eq!(states.len(), 3, "every source is seeded: {states:?}");
        let filters = [
            None,
            Some(serde_json::json!({ "messageName": "msg1" })),
            Some(serde_json::json!({ "processDefinitionId": "proc1" })),
            Some(serde_json::json!({ "messageSubscriptionState": "CORRELATED" })),
            Some(serde_json::json!({ "messageSubscriptionState": "CREATED" })),
            Some(serde_json::json!({ "messageSubscriptionType": "START_EVENT" })),
            Some(serde_json::json!({ "messageSubscriptionType": "PROCESS_EVENT" })),
            Some(serde_json::json!({ "processInstanceKey": "101" })),
            Some(
                serde_json::json!({ "elementId": { "$like": "el*" }, "correlationKey": { "$in": ["ck1", "ck3"] } }),
            ),
            Some(serde_json::json!({ "businessId": "hit" })),
        ];
        let fields = [
            None,
            Some("messageSubscriptionKey"),
            Some("processInstanceKey"),
            Some("elementInstanceKey"),
            Some("messageName"),
            Some("correlationKey"),
        ];
        let mut compared = 0;
        for filter in &filters {
            let filter: Option<models::MessageSubscriptionFilter> =
                filter.clone().map(|f| serde_json::from_value(f).unwrap());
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
                    compared += compare_subscription_pages(
                        &server,
                        filter.as_ref(),
                        &sort,
                        (7, 4),
                        CANDIDATE_BUDGET,
                    );
                }
            }
        }
        assert!(compared > 200, "the comparison is not vacuous: {compared}");
    }

    /// #4142: open rows and a settled history crossing several
    /// [`WALK_CHUNK`] boundaries (three correlations per subscription, so a
    /// chunk can split one), with a sparse residual filter: every page equals
    /// the reference, and a budget running out mid-walk yields the 400 or
    /// `hasMoreTotalItems`.
    #[tokio::test]
    async fn walked_subscription_pages_cross_chunk_boundaries() {
        let server = ServerImpl::default();
        seed_subscriptions(&server, 600, 1500);
        for filter in [
            None,
            Some(serde_json::json!({ "businessId": "hit" })),
            Some(serde_json::json!({ "messageSubscriptionState": "CORRELATED" })),
        ] {
            let filter: Option<models::MessageSubscriptionFilter> =
                filter.map(|f| serde_json::from_value(f).unwrap());
            for descending in [false, true] {
                let sort = [query::SortKey {
                    field: "messageSubscriptionKey".to_string(),
                    descending,
                }];
                compare_subscription_pages(
                    &server,
                    filter.as_ref(),
                    &sort,
                    (97, 13),
                    CANDIDATE_BUDGET,
                );
            }
        }
        // A budget of 300 rows per source runs out inside the doubled chunk.
        let hit: models::MessageSubscriptionFilter =
            serde_json::from_value(serde_json::json!({ "businessId": "hit" })).unwrap();
        let pushed = Pushed::open(Some(&hit));
        let page = |limit: usize| {
            let p: models::SearchQueryPageRequest =
                serde_json::from_value(serde_json::json!({ "limit": limit })).unwrap();
            server.subscription_page_walked(
                Some(&hit),
                &pushed,
                &[],
                (layer::SubscriptionOrder::SubscriptionKey, false),
                Some(&p),
                (300, None, false),
            )
        };
        let bounded = page(3).ok().expect("page satisfied within the budget");
        assert_eq!(bounded.items.len(), 3);
        assert!(bounded.response.has_more_total_items);
        assert!(matches!(
            page(1000),
            Err(CorrPageError::Narrow(NarrowFilter::Budget(300)))
        ));
    }

    /// #4142: a cursor whose subscription is gone, or no longer matches the
    /// filter, is rejected by the walked read exactly as by the reference.
    #[tokio::test]
    async fn walked_subscription_pages_reject_unknown_cursors() {
        let server = ServerImpl::default();
        seed_subscriptions(&server, 40, 90);
        let created: models::MessageSubscriptionFilter =
            serde_json::from_value(serde_json::json!({ "messageSubscriptionState": "CREATED" }))
                .unwrap();
        // A settled subscription's key, then one that never existed.
        let settled = 1_000_000 - 22;
        for (filter, key) in [(Some(&created), settled), (None, 1)] {
            let gone = <u64 as query::CursorKey>::encode(key);
            for json in [
                serde_json::json!({ "limit": 3, "after": gone }),
                serde_json::json!({ "limit": 3, "before": gone }),
            ] {
                let p: models::SearchQueryPageRequest = serde_json::from_value(json).unwrap();
                let walked = server.subscription_page_walked(
                    filter,
                    &Pushed::open(filter),
                    &[],
                    (layer::SubscriptionOrder::SubscriptionKey, false),
                    Some(&p),
                    (CANDIDATE_BUDGET, None, false),
                );
                let reference = server.subscription_page_in_memory(filter, &[], Some(&p), false);
                assert!(matches!(walked, Err(CorrPageError::Cursor(_))));
                assert!(matches!(reference, Err(CorrPageError::Cursor(_))));
            }
        }
    }

    /// #4142: a search walks only the subscription-key order (an index
    /// serves it on every source), filtered or not; the other native orders
    /// keep the budget-first path even under a keyed filter, which does not
    /// bound the candidates, and joined or per-correlation attributes never
    /// walk.
    #[test]
    fn only_index_served_subscription_walks_are_admitted() {
        let pushed = |json: serde_json::Value| Pushed::open(Some(&open_filter(json)));
        let unfiltered = Pushed::default();
        let by_name = pushed(serde_json::json!({ "messageName": "m" }));
        let by_instance = pushed(serde_json::json!({ "processInstanceKey": "7" }));
        for field in [
            "messageSubscriptionKey",
            "processInstanceKey",
            "elementInstanceKey",
            "messageName",
            "correlationKey",
        ] {
            let order = layer::SubscriptionOrder::from_field(field).unwrap();
            let served = field == "messageSubscriptionKey";
            assert_eq!(subscription_walk_admitted(order, &unfiltered), served);
            assert_eq!(subscription_walk_admitted(order, &by_name), served);
            assert_eq!(
                subscription_walk_admitted(order, &by_instance),
                served,
                "{field}: a keyed filter does not bound the candidates"
            );
        }
        for field in [
            "elementId",
            "lastUpdatedDate",
            "processDefinitionId",
            "processDefinitionKey",
            "processDefinitionVersion",
            "messageSubscriptionState",
        ] {
            let sort = [query::SortKey {
                field: field.to_string(),
                descending: false,
            }];
            assert_eq!(subscription_walk_order(&sort), None, "{field}");
        }
        assert_eq!(
            subscription_walk_order(&[]),
            Some((layer::SubscriptionOrder::SubscriptionKey, false))
        );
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

    /// Two partitions in `dir`, `split` or each one file: the second has
    /// `instances` completed instances, each of which consumed a message of
    /// the first. The correlations are attributed, except the last
    /// `unattributed`.
    fn stored_correlations(
        dir: &std::path::Path,
        instances: u64,
        unattributed: u64,
        split: bool,
    ) -> ServerImpl {
        std::fs::create_dir_all(dir).expect("dir");
        let store = |pid| {
            if split {
                super::super::agent_wait::agent_layer_tests::split_store(dir, pid)
            } else {
                ReadStore::open(Some(&dir.join(format!("{pid}.db")))).expect("store")
            }
        };
        correlations_in([store(1), store(2)], instances, unattributed)
    }

    /// [`stored_correlations`] in these stores.
    fn correlations_in(stores: [ReadStore; 2], instances: u64, unattributed: u64) -> ServerImpl {
        use nanobpmn_engine_core::{Event, MessageSubscriptionKind, compose_key};
        let [messages, owner] = stores.map(std::sync::Arc::new);
        for i in 0..instances {
            let instance_key = compose_key(2, 10 + i);
            let message_key = compose_key(1, 5_000 + i);
            let subscription_key = compose_key(1, 9_000 + i);
            let waits = Event::MessageSubscriptionCreated {
                subscription_key,
                instance_key,
                element_instance_key: instance_key,
                element_id: "e".into(),
                message_name: "m".into(),
                correlation_key: "c".into(),
                kind: MessageSubscriptionKind::IntermediateCatch,
                start_message_key: None,
                process_id: None,
            };
            let sent = Event::RemoteMessageCorrelation {
                subscription_key,
                message_key,
                instance_key,
                element_instance_key: instance_key,
                element_id: "e".into(),
                kind: MessageSubscriptionKind::IntermediateCatch,
                variables: Default::default(),
                delivery_key: 0,
                ack_partition: None,
            };
            messages.export(&[&waits, &sent]).expect("export");
            let created = Event::ProcessInstanceCreated {
                instance_key,
                process_id: "p".into(),
                variables: Default::default(),
                created_at: 1,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: 42,
                version: 1,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            };
            let completed = Event::ProcessInstanceCompleted { instance_key };
            owner.export(&[&created, &completed]).expect("export");
        }
        let rows = messages
            .unattributed_correlations(None, 1_000)
            .expect("rows");
        assert_eq!(rows.len() as u64, instances);
        // Newest first.
        attribute(&messages, &rows[unattributed as usize..]);
        ServerImpl {
            store: std::sync::Arc::new(readstore::ReadModel::from_shards(vec![
                (1, messages),
                (2, owner),
            ])),
            ..ServerImpl::default()
        }
    }

    fn attribute(store: &ReadStore, rows: &[readstore::UnattributedCorrelation]) {
        let definition = readstore::CorrelationDefinition {
            process_id: "p".into(),
            key: 42,
            version: 1,
        };
        let rows: Vec<_> = rows.iter().map(|r| (*r, definition.clone())).collect();
        let filled = store.attribute_correlations(&rows).expect("attributed");
        assert_eq!(filled, rows.len());
    }

    /// #4692 review: a restricted page after a cursor and its total are two
    /// reads. A correlation attributed in between is in both or in neither.
    #[test]
    fn an_attribution_between_a_page_and_its_total_is_in_neither() {
        use super::super::agent_wait::interleave::{self, Point};
        let visible = ["p".to_string()];
        let scope = ReadScope::Only(visible.iter().cloned().collect());
        let cases = [false, true].into_iter().flat_map(|subscriptions| {
            [(false, false), (true, false), (false, true)]
                .map(|(split, memory)| (subscriptions, split, memory))
        });
        for (subscriptions, split, memory) in cases {
            let case = format!("{subscriptions} {split} {memory}");
            let dir = std::env::temp_dir().join(format!(
                "nano-4692-total-{subscriptions}-{split}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let server = if memory {
                let stores = [(); 2].map(|()| ReadStore::open(None).expect("a store"));
                correlations_in(stores, 3, 1)
            } else {
                stored_correlations(&dir, 3, 1, split)
            };
            // (items, total, cursor of the last item) of two rows after `after`.
            let search = |after: Option<String>, limit: i32| {
                let page = serde_json::from_value(match after {
                    Some(after) => serde_json::json!({ "after": after, "limit": limit }),
                    None => serde_json::json!({ "limit": limit }),
                })
                .expect("a page request");
                let (items, response) = if subscriptions {
                    let page = server
                        .subscription_page(None, &[], Some(&page), Some(&scope), true)
                        .ok()
                        .expect("a page");
                    (page.items.len(), page.response)
                } else {
                    let page = server
                        .correlated_page(
                            None,
                            &sorted("messageKey"),
                            Some(&page),
                            Some(&visible),
                            None,
                        )
                        .ok()
                        .expect("a page");
                    (page.items.len(), page.response)
                };
                let cursor = serde_json::to_value(&response).expect("json")["endCursor"]
                    .as_str()
                    .map(str::to_string);
                (items, response.total_items, cursor)
            };
            let (items, total, first) = search(None, 1);
            assert_eq!((items, total), (1, 2), "{case}");
            let messages = server.store.shard_for_partition(1).expect("a shard");
            let rows = messages.unattributed_correlations(None, 10).expect("rows");
            assert_eq!(rows.len(), 1);
            let definition = readstore::CorrelationDefinition {
                process_id: "p".into(),
                key: 42,
                version: 1,
            };
            let last = [(rows[0], definition)];
            let writer = std::sync::Arc::clone(&messages);
            let meanwhile = last.clone();
            let reached = std::rc::Rc::new(std::cell::Cell::new(false));
            let seen = std::rc::Rc::clone(&reached);
            let (items, total, _) = interleave::with(
                move |point| {
                    if point == Point::CorrelationsRead && !seen.replace(true) {
                        let filled = writer.attribute_correlations(&meanwhile).expect("written");
                        // A store without snapshots puts it off.
                        assert_eq!(filled, usize::from(!memory));
                    }
                },
                || search(first.clone(), 2),
            );
            assert!(reached.get(), "{case}");
            assert_eq!((items, total), (1, 2), "{case}");
            let filled = messages.attribute_correlations(&last).expect("written");
            assert_eq!(filled, usize::from(memory), "{case}");
            let (items, total, _) = search(first, 2);
            assert_eq!((items, total), (2, 3), "{case}: in both of the next search");
            drop(server);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// #4692 review: a store replaced between a page of subscriptions and its
    /// total, as a voter's refill does, changes neither.
    #[test]
    fn a_store_replaced_between_a_page_and_its_total_is_in_neither() {
        use super::super::agent_wait::interleave::{self, Point};
        for split in [false, true] {
            let dir = std::env::temp_dir()
                .join(format!("nano-4692-replaced-{split}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let server = stored_correlations(&dir, 3, 0, split);
            let scope = ReadScope::Only(["p".to_string()].into());
            let search = |page: serde_json::Value| {
                let page = serde_json::from_value(page).expect("a page request");
                let page = server
                    .subscription_page(None, &[], Some(&page), Some(&scope), true)
                    .ok()
                    .expect("a page");
                (page.items.len(), page.response)
            };
            let (_, first) = search(serde_json::json!({ "limit": 1 }));
            let after = serde_json::to_value(&first).expect("json")["endCursor"].clone();
            let model = std::sync::Arc::clone(&server.store);
            let reached = std::rc::Rc::new(std::cell::Cell::new(false));
            let seen = std::rc::Rc::clone(&reached);
            let (items, response) = interleave::with(
                move |point| {
                    if point == Point::CorrelationsRead && !seen.replace(true) {
                        let empty = ReadStore::open(None).expect("a store");
                        model.replace_shard(2, std::sync::Arc::new(empty));
                    }
                },
                || search(serde_json::json!({ "after": after, "limit": 2 })),
            );
            assert!(reached.get(), "{split}");
            assert_eq!((items, response.total_items), (2, 3), "{split}");
            drop(server);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    fn sorted(field: &str) -> Vec<query::SortKey> {
        vec![query::SortKey {
            field: field.to_string(),
            descending: false,
        }]
    }

    /// #4692: the second attempt of a restricted search reads the correlations
    /// and their instances in one snapshot, in both of its plans,
    /// also when a store is replaced in between, as a voter's refill does.
    #[test]
    fn a_removal_during_the_second_attempt_drops_no_row() {
        use super::super::agent_wait::interleave::{self, Point};
        let visible = ["p".to_string()];
        let cases = ["messageKey", "elementId"].into_iter().flat_map(|field| {
            [(true, false), (false, false), (true, true), (false, true)]
                .map(|(split, replaced)| (field, split, replaced))
        });
        for (field, split, replaced) in cases {
            let dir = std::env::temp_dir().join(format!(
                "nano-4692-pin-{field}-{split}-{replaced}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let server = stored_correlations(&dir, 1, 0, split);
            let search = || {
                let mut work = Allowance::for_rows(1_000);
                server
                    .correlated_page(None, &sorted(field), None, Some(&visible), Some(&mut work))
                    .ok()
                    .expect("a page")
                    .items
                    .len()
            };
            let model = std::sync::Arc::clone(&server.store);
            let owner = model.shard_for_partition(2).expect("a shard");
            let removed = nanobpmn_engine_core::Event::ProcessInstanceHistoryDeleted {
                instance_key: nanobpmn_engine_core::compose_key(2, 10),
            };
            let reached = std::rc::Rc::new(std::cell::Cell::new(false));
            let seen = std::rc::Rc::clone(&reached);
            let found = interleave::with(
                move |point| {
                    if point == Point::CorrelationsRead && !seen.replace(true) {
                        if replaced {
                            let empty = ReadStore::open(None).expect("a store");
                            model.replace_shard(2, std::sync::Arc::new(empty));
                        } else {
                            owner.export(&[&removed]).expect("removed");
                        }
                    }
                },
                search,
            );
            assert!(reached.get(), "{field} {split} {replaced}");
            assert_eq!(found, 1, "{field} {split} {replaced}");
            assert_eq!(
                search(),
                0,
                "{field} {split} {replaced}: removed for the next search"
            );
            drop(server);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// #4692 review: a restricted subscription search reads its rows in chunks.
    /// One attribution that fills a row in the first chunk and one in the next
    /// is in neither, also in the plan no walk orders.
    #[test]
    fn an_attribution_between_two_chunks_is_in_neither() {
        use super::super::agent_wait::interleave::{self, Point};
        let scope = ReadScope::Only(["p".to_string()].into());
        let instances = WALK_CHUNK as u64 + 10;
        for (split, memory) in [(false, false), (true, false), (false, true)] {
            let case = format!("split {split}, memory {memory}");
            let dir = std::env::temp_dir().join(format!(
                "nano-4692-chunks-{split}-{memory}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let server = if memory {
                let stores = [(); 2].map(|()| ReadStore::open(None).expect("a store"));
                correlations_in(stores, instances, instances)
            } else {
                stored_correlations(&dir, instances, instances, split)
            };
            let search = || {
                let page = server
                    .subscription_page(
                        None,
                        &sorted("processDefinitionVersion"),
                        None,
                        Some(&scope),
                        true,
                    )
                    .ok()
                    .expect("a page");
                (page.items.len(), page.response.total_items)
            };
            let messages = server.store.shard_for_partition(1).expect("a shard");
            let rows = messages
                .unattributed_correlations(None, 1_000)
                .expect("rows");
            let definition = readstore::CorrelationDefinition {
                process_id: "p".into(),
                key: 42,
                version: 1,
            };
            let ends = [rows[0], rows[rows.len() - 1]].map(|r| (r, definition.clone()));
            let writer = std::sync::Arc::clone(&messages);
            let meanwhile = ends.clone();
            let chunks = std::rc::Rc::new(std::cell::Cell::new(0));
            let seen = std::rc::Rc::clone(&chunks);
            let found = interleave::with(
                move |point| {
                    if point == Point::CorrelationsRead {
                        // The first chunk is done, the second is under way.
                        if seen.get() == 1 {
                            let filled = writer.attribute_correlations(&meanwhile);
                            // A store without snapshots puts it off.
                            assert_eq!(filled.expect("written"), if memory { 0 } else { 2 });
                        }
                        seen.set(seen.get() + 1);
                    }
                },
                search,
            );
            assert!(chunks.get() > 1, "{case}: the rows take two chunks");
            assert_eq!(found, (0, 0), "{case}");
            let filled = messages.attribute_correlations(&ends).expect("written");
            assert_eq!(filled, if memory { 2 } else { 0 }, "{case}");
            assert_eq!(search(), (2, 2), "{case}: both in the next search");
            drop(server);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// #4692: the plans of the second attempt share one finite allowance, over
    /// split stores and others.
    #[test]
    fn the_second_attempt_of_a_restricted_search_is_bounded() {
        let dir = std::env::temp_dir().join(format!("nano-4692-work-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let split = stored_correlations(&dir, 20, 0, true);
        let one = ServerImpl::default();
        seed_correlations(&one);
        let visible = ["p".to_string(), "proc0".to_string()];
        for server in [&split, &one] {
            for field in ["messageKey", "elementId"] {
                let search = |rows| {
                    let mut work = Allowance::for_rows(rows).over_every_store();
                    let page = server.correlated_page(
                        None,
                        &sorted(field),
                        None,
                        Some(&visible),
                        Some(&mut work),
                    );
                    (page, work)
                };
                let (page, left) = search(10_000);
                assert!(!page.ok().expect("a page").items.is_empty(), "{field}");
                assert!(left.rows() < 10_000, "{field}: the work is charged");
                let (page, left) = search(5);
                assert!(
                    matches!(page, Err(CorrPageError::Narrow(NarrowFilter::Budget(5)))),
                    "{field}"
                );
                assert!(left.is_spent(), "{field}");
            }
        }
        drop(split);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
