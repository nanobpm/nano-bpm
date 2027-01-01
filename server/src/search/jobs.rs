//! `jobs` search family handlers (ADR 0073, epic #3641).
//!
//! `searchJobs` reads through the declarative query layer
//! (`nanobpmn_read_model::query::resources::jobs::JOBS`) instead of loading
//! the jobs table:
//!
//! * **Phase 1 (narrow).** The filter fields the shared matcher
//!   ([`crate::job_matches_filter`]) checks and SQL can express exactly — job,
//!   process-instance, element-instance and process-definition keys, `type`,
//!   `elementId`, `state`, `errorCode`, `errorMessage`,
//!   `hasFailedWithRetriesLeft` and the `creationTime` / `lastUpdateTime` /
//!   `endTime` / `deadline` ranges (#3983) — become compiled predicates over
//!   the `qx_jobs_*` indexes. A request sorted
//!   by one index-ordered field (or unsorted) is read as a keyset page:
//!   `(sort, key) > (?, ?) LIMIT n + 1`.
//! * **Residual.** When the filter carries anything SQL does not select
//!   exactly (`$like`, which pushes only its literal prefix as a range), the
//!   full matcher runs over
//!   each pushed-down candidate on the read connection, so the result is the
//!   matcher's by construction; the SQL predicates only ever narrow.
//! * **Phase 2 (fetch).** Wide rows are read only for the returned page.
//!   Key selection, the exact count and the row fetch of one shard run in
//!   one read snapshot ([`ServerImpl::read_jobs`]), so a job that changes
//!   state mid-request cannot appear in a page it no longer matches, and
//!   keys bind in bounded chunks (never a whole-table read).
//!
//! A sort no index orders (several keys, or a computed field) is the bounded
//! fallback: the matching rows, at most [`FALLBACK_MAX_ROWS`], are sorted and
//! paged in memory with the shared `nano-search` pipeline.

use nanobpmn_engine_core::identity::read_scope::ReadScope;
use nanobpmn_read_model::query::resources::jobs::{
    CreatedJobAgg, CreatedJobGrouping, END_TIME_ABSENT, JOBS, JOBS_COLD, created_job_aggregates,
    end_time_value, job_on, jobs_on, state_code,
};
use nanobpmn_read_model::query::{
    Allowance, Cursor, Op, Page, PageDirection, Predicate, QuerySpec, QueryStats, ReadModelError,
    ReadOptions, RowBudget, Sort, Value, count_matching_capped_within, merge_key_pages,
    select_page_batched, validate,
};

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

/// Rows one job search may read in phase 1 (candidates scanned, residual
/// included). Above the nwf-scale jobs table, so no request the loader path
/// answered is refused; it bounds the read, not the result.
const JOB_SEARCH_ROW_BUDGET: usize = 2_000_000;

/// How many job searches may run on blocking workers at once; further
/// searches queue asynchronously for a permit. Each holds at most one read-pool
/// connection at a time, so this also bounds the read-pool connections job
/// searches take from other readers.
const JOB_SEARCH_CONCURRENCY: usize = 4;

/// Matches an exact (fully pushed-down) search counts for `totalItems`, over
/// every shard. Beyond it the total is reported as this lower bound with
/// `hasMoreTotalItems` (#3880). The cap limits matching rows, not rows
/// examined: an unseekable filter may still scan non-matching history
/// (#4111).
pub(crate) const JOB_TOTAL_COUNT_CAP: u64 = 10_000;

/// Blocking workers job reads (searches and bulk reads) may occupy at once.
static JOB_READ_PERMITS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(JOB_SEARCH_CONCURRENCY);

/// Jobs one page of [`ServerImpl::for_each_matching_job`] holds in memory.
pub(crate) const JOB_BULK_PAGE_ROWS: usize = 5_000;

/// Matches the fallback (a sort no index orders) sorts in memory.
pub(crate) const FALLBACK_MAX_ROWS: usize = 50_000;

/// Sort fields the query layer orders by an index, in the REST spelling;
/// each is a `JOBS` field of the same name whose column sorts exactly as
/// `job_sort_val` projects it.
const INDEXED_SORTS: &[&str] = &[
    "jobKey",
    "processInstanceKey",
    "elementInstanceKey",
    "type",
    "elementId",
    "processDefinitionId",
    "creationTime",
    // NOT NULL in SQL, an absent end below every present one (#4577).
    "endTime",
];

/// The pushed-down form of a job filter.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct JobPushdown {
    pub predicates: Vec<Predicate>,
    /// SQL selects exactly the matcher's rows: no residual is needed and a
    /// `COUNT(*)` of the predicates is the exact total.
    pub exact: bool,
}

/// One filter property's operators, values projected to the strings the
/// matcher compares (the `ops!` shape of `nano-search`).
struct Cond {
    eq: Option<String>,
    neq: Option<String>,
    exists: Option<bool>,
    in_: Option<Vec<String>>,
    not_in: Option<Vec<String>>,
    like: bool,
}

impl Cond {
    fn eq(v: String) -> Self {
        Cond {
            eq: Some(v),
            neq: None,
            exists: None,
            in_: None,
            not_in: None,
            like: false,
        }
    }
}

macro_rules! cond {
    ($a:expr, $conv:expr, $like:expr, $not_in:expr) => {{
        let a = $a;
        let conv = $conv;
        Cond {
            eq: a.dollar_eq.as_ref().map(&conv),
            neq: a.dollar_neq.as_ref().map(&conv),
            exists: a.dollar_exists,
            in_: a.dollar_in.as_ref().map(|v| v.iter().map(&conv).collect()),
            not_in: $not_in,
            like: $like,
        }
    }};
}

/// Adds `c` on `field` to `out`. `to_values` maps one matcher string to the
/// stored values equal to it (empty: no stored value can equal it). Returns
/// `false` when no row can match; clears `exact` when a part stays residual.
fn push_cond(
    out: &mut JobPushdown,
    field: &str,
    c: Cond,
    to_values: &dyn Fn(&str) -> Vec<Value>,
) -> bool {
    // Every job row carries every pushed field: `$exists: false` matches
    // nothing, `$exists: true` everything.
    if c.exists == Some(false) {
        return false;
    }
    if c.like {
        out.exact = false;
    }
    if let Some(eq) = c.eq {
        let vs = to_values(&eq);
        if vs.is_empty() {
            return false;
        }
        out.predicates.push(Predicate::new(field, Op::In, vs));
    }
    if let Some(neq) = c.neq {
        let vs = to_values(&neq);
        if !vs.is_empty() {
            out.predicates.push(Predicate::new(field, Op::NotIn, vs));
        }
    }
    if let Some(in_) = c.in_ {
        let vs: Vec<Value> = in_.iter().flat_map(|s| to_values(s)).collect();
        if vs.is_empty() {
            return false;
        }
        out.predicates.push(Predicate::new(field, Op::In, vs));
    }
    if let Some(not_in) = c.not_in {
        let vs: Vec<Value> = not_in.iter().flat_map(|s| to_values(s)).collect();
        if !vs.is_empty() {
            out.predicates.push(Predicate::new(field, Op::NotIn, vs));
        }
    }
    true
}

/// A key column holds the `u64` key as `i64`; the matcher compares the key's
/// decimal string, so only the canonical spelling of a `u64` can equal one.
fn key_values(s: &str) -> Vec<Value> {
    match s.parse::<u64>() {
        Ok(k) if k.to_string() == s => vec![Value::Int(k as i64)],
        _ => Vec::new(),
    }
}

fn text_values(s: &str) -> Vec<Value> {
    vec![Value::Text(s.to_string())]
}

/// Every engine job state. The `match` makes a new variant a compile error
/// here, so the state mapping cannot silently miss one.
fn all_job_states() -> [nanobpmn_engine_core::JobState; 6] {
    use nanobpmn_engine_core::JobState as S;
    let _exhaustive = |s: S| match s {
        S::Created | S::Activated | S::Failed | S::Errored | S::Completed | S::Canceled => (),
    };
    [
        S::Created,
        S::Activated,
        S::Failed,
        S::Errored,
        S::Completed,
        S::Canceled,
    ]
}

/// The stored state codes whose REST state is `name` (`CREATED` covers both
/// `Created` and `Activated`).
fn state_values(name: &str) -> Vec<Value> {
    all_job_states()
        .into_iter()
        .filter(|s| job_state_enum(*s).to_string() == name)
        .map(|s| Value::Int(state_code(s)))
        .collect()
}

/// `pushdown` restricted to the jobs of the process ids `visible` admits
/// (#2704), as an exact `IN` predicate, so the restriction runs inside the
/// query and the total counts only visible jobs. `None` when no process is
/// visible (no job can match).
pub(crate) fn visible_pushdown(
    mut pushdown: JobPushdown,
    visible: &ReadScope,
) -> Option<JobPushdown> {
    let ReadScope::Only(ids) = visible else {
        return Some(pushdown);
    };
    if ids.is_empty() {
        return None;
    }
    pushdown.predicates.push(Predicate::new(
        "processDefinitionId",
        Op::In,
        ids.iter().map(|id| Value::Text(id.clone())).collect(),
    ));
    // Re-cap after the scope's ids: a dropped predicate (possibly this one)
    // only widens SQL's candidates; the residual matcher checks visibility.
    cap_bind_params(&mut pushdown, MAX_FILTER_PARAMS);
    Some(pushdown)
}

/// The query-layer form of `f`, or `None` when no job can match it.
pub(crate) fn job_pushdown(f: &models::JobFilter) -> Option<JobPushdown> {
    let mut out = JobPushdown {
        predicates: Vec::new(),
        exact: true,
    };
    macro_rules! key_field {
        ($prop:expr, $field:literal, $bare:path, $adv:path, $conv:expr, $values:expr) => {
            match $prop {
                None => {}
                Some($bare(k)) => {
                    if !push_cond(&mut out, $field, Cond::eq(k.0.clone()), &$values) {
                        return None;
                    }
                }
                Some($adv(a)) => {
                    let not_in = a
                        .dollar_not_in
                        .as_ref()
                        .map(|v| v.iter().map($conv).collect());
                    if !push_cond(&mut out, $field, cond!(a, $conv, false, not_in), &$values) {
                        return None;
                    }
                }
            }
        };
    }
    key_field!(
        &f.job_key,
        "jobKey",
        models::JobKeyFilterProperty::JobKey,
        models::JobKeyFilterProperty::AdvancedJobKeyFilter,
        |k: &models::JobKey| k.0.clone(),
        key_values
    );
    key_field!(
        &f.process_instance_key,
        "processInstanceKey",
        models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey,
        models::ProcessInstanceKeyFilterProperty::AdvancedProcessInstanceKeyFilter,
        |k: &models::ProcessInstanceKey| k.0.clone(),
        key_values
    );
    key_field!(
        &f.element_instance_key,
        "elementInstanceKey",
        models::ElementInstanceKeyFilterProperty::ElementInstanceKey,
        models::ElementInstanceKeyFilterProperty::AdvancedElementInstanceKeyFilter,
        |k: &models::ElementInstanceKey| k.0.clone(),
        key_values
    );
    // `processDefinitionKey` is stored as its decimal string (TEXT) and the
    // matcher compares strings, so any spelling pushes as text.
    key_field!(
        &f.process_definition_key,
        "processDefinitionKey",
        models::ProcessDefinitionKeyFilterProperty::ProcessDefinitionKey,
        models::ProcessDefinitionKeyFilterProperty::AdvancedProcessDefinitionKeyFilter,
        |k: &models::ProcessDefinitionKey| k.0.clone(),
        text_values
    );
    for (field, prop) in [("type", &f.r_type), ("elementId", &f.element_id)] {
        match prop {
            None => {}
            Some(models::StringFilterProperty::String(v)) => {
                if !push_cond(&mut out, field, Cond::eq(v.clone()), &text_values) {
                    return None;
                }
            }
            Some(models::StringFilterProperty::AdvancedStringFilter(a)) => {
                let s = |v: &String| v.clone();
                let not_in = a.dollar_not_in.as_ref().map(|v| v.iter().map(s).collect());
                let like = a.dollar_like.is_some();
                if !push_cond(&mut out, field, cond!(a, s, like, not_in), &text_values) {
                    return None;
                }
                push_like_prefix(&mut out, field, a.dollar_like.as_deref());
            }
        }
    }
    match &f.state {
        None => {}
        Some(models::JobStateFilterProperty::JobStateEnum(e)) => {
            if !push_cond(&mut out, "state", Cond::eq(e.to_string()), &state_values) {
                return None;
            }
        }
        Some(models::JobStateFilterProperty::AdvancedJobStateFilter(a)) => {
            let conv = |e: &models::JobStateEnum| e.to_string();
            let like = a.dollar_like.is_some();
            if !push_cond(&mut out, "state", cond!(a, conv, like, None), &state_values) {
                return None;
            }
        }
    }
    // Error fields and timestamps (#3983): nullable columns, pushed with
    // the matcher's "absent matches no value operator" semantics.
    for (field, prop) in [
        ("errorCode", &f.error_code),
        ("errorMessage", &f.error_message),
    ] {
        if !push_opt_text(&mut out, field, prop.as_ref()) {
            return None;
        }
    }
    if let Some(want) = f.has_failed_with_retries_left {
        out.predicates.push(Predicate::new(
            "hasFailedWithRetriesLeft",
            Op::Eq,
            vec![Value::Int(i64::from(want))],
        ));
    }
    // `creationTime` is stored NOT NULL, `0` meaning absent.
    push_time(
        &mut out.predicates,
        "creationTime",
        f.creation_time.as_ref(),
        Absent::Zero,
    );
    push_time(
        &mut out.predicates,
        "lastUpdateTime",
        f.last_update_time.as_ref(),
        Absent::Null,
    );
    push_time(
        &mut out.predicates,
        "endTime",
        f.end_time.as_ref(),
        Absent::Sentinel(END_TIME_ABSENT),
    );
    if !push_priority(&mut out, f.priority.as_ref()) {
        return None;
    }
    match &f.deadline {
        None => {}
        // An explicit `null` selects the jobs with no deadline.
        Some(types::Nullable::Null) => {
            out.predicates
                .push(Predicate::new("deadline", Op::IsNull, Vec::new()))
        }
        Some(types::Nullable::Present(d)) => {
            push_time(&mut out.predicates, "deadline", Some(d), Absent::Null)
        }
    }
    cap_bind_params(&mut out, MAX_FILTER_PARAMS);
    Some(out)
}

/// Pushes a nullable text filter (`errorCode`, `errorMessage`) exactly as
/// `match_string_opt` decides it: a value operator never matches an absent
/// (NULL) value, which is how the compiler's `=`/`<>`/`IN`/`NOT IN` treat
/// NULL; `$exists` is a null test; `$like` pushes its literal prefix and
/// stays residual. Returns `false` when no row can match.
fn push_opt_text(
    out: &mut JobPushdown,
    field: &str,
    prop: Option<&models::StringFilterProperty>,
) -> bool {
    let a = match prop {
        None => return true,
        Some(models::StringFilterProperty::String(v)) => {
            out.predicates
                .push(Predicate::new(field, Op::Eq, text_values(v)));
            return true;
        }
        Some(models::StringFilterProperty::AdvancedStringFilter(a)) => a,
    };
    match a.dollar_exists {
        Some(true) => out
            .predicates
            .push(Predicate::new(field, Op::IsNotNull, Vec::new())),
        Some(false) => out
            .predicates
            .push(Predicate::new(field, Op::IsNull, Vec::new())),
        None => {}
    }
    let texts = |v: &Vec<String>| v.iter().map(|s| Value::Text(s.clone())).collect::<Vec<_>>();
    if let Some(v) = &a.dollar_eq {
        out.predicates
            .push(Predicate::new(field, Op::Eq, text_values(v)));
    }
    if let Some(v) = &a.dollar_neq {
        out.predicates
            .push(Predicate::new(field, Op::Neq, text_values(v)));
    }
    if let Some(v) = &a.dollar_in {
        if v.is_empty() {
            return false;
        }
        out.predicates.push(Predicate::new(field, Op::In, texts(v)));
    }
    if let Some(v) = &a.dollar_not_in {
        out.predicates
            .push(Predicate::new(field, Op::NotIn, texts(v)));
    }
    if a.dollar_like.is_some() {
        out.exact = false;
        // The matcher fails a `$like` on an absent value; so does a range.
        push_like_prefix(out, field, a.dollar_like.as_deref());
    }
    true
}

/// Whether `job` passes the `priority` filter. Any such filter, even an empty
/// one or `$exists: false`, excludes a job stored without a priority
/// (`spec/jobs.yaml`). [`push_priority`] is the same rule in SQL.
pub(crate) fn match_priority(
    filter: &Option<models::IntegerFilterProperty>,
    priority: Option<i32>,
) -> bool {
    filter.is_none()
        || (priority.is_some() && query::match_integer(filter, priority.map(i64::from)))
}

/// Pushes the `priority` filter exactly as [`match_priority`] decides it.
/// Returns `false` when no row can match (`$exists: false`, an empty `$in`).
fn push_priority(out: &mut JobPushdown, prop: Option<&models::IntegerFilterProperty>) -> bool {
    let field = "priority";
    let int = |v: i32| Value::Int(i64::from(v));
    let a = match prop {
        None => return true,
        Some(models::IntegerFilterProperty::I32(v)) => {
            out.predicates
                .push(Predicate::new(field, Op::Eq, vec![int(*v)]));
            return true;
        }
        Some(models::IntegerFilterProperty::AdvancedIntegerFilter(a)) => a,
    };
    if a.dollar_exists == Some(false) {
        return false;
    }
    out.predicates
        .push(Predicate::new(field, Op::IsNotNull, Vec::new()));
    for (op, v) in [
        (Op::Eq, a.dollar_eq),
        (Op::Neq, a.dollar_neq),
        (Op::Gt, a.dollar_gt),
        (Op::Gte, a.dollar_gte),
        (Op::Lt, a.dollar_lt),
        (Op::Lte, a.dollar_lte),
    ] {
        if let Some(v) = v {
            out.predicates.push(Predicate::new(field, op, vec![int(v)]));
        }
    }
    if let Some(v) = &a.dollar_in {
        if v.is_empty() {
            return false;
        }
        out.predicates.push(Predicate::new(
            field,
            Op::In,
            v.iter().copied().map(int).collect(),
        ));
    }
    true
}

/// The literal prefix of a `$like` pattern (`*` any run, `?` one
/// character, `\` escapes the next one, as `nano-search` matches it): every
/// matching value starts with it. A trailing lone `\` ends the prefix (the
/// prefix only has to be implied, never complete).
fn like_prefix(pattern: &str) -> String {
    let mut out = String::new();
    let mut it = pattern.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '*' | '?' => break,
            '\\' => match it.next() {
                Some(e) => out.push(e),
                None => break,
            },
            c => out.push(c),
        }
    }
    out
}

/// The least string greater than every string starting with `prefix` (in
/// SQLite's BINARY order, which for UTF-8 is code-point order): the prefix
/// with its last character incremented, carrying past `char::MAX`. `None`
/// when no such bound exists (an empty or all-`char::MAX` prefix).
fn prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let next = (u32::from(last) + 1..=u32::from(char::MAX)).find_map(char::from_u32);
        if let Some(n) = next {
            chars.push(n);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

/// Narrows a `$like` filter on `field` to its literal prefix's range (#3983):
/// `field >= prefix AND field < upper`. Implied by the pattern, so SQL only
/// narrows; the residual matcher still decides the pattern itself (the
/// caller has cleared `exact`).
fn push_like_prefix(out: &mut JobPushdown, field: &str, like: Option<&str>) {
    let Some(pattern) = like else {
        return;
    };
    let prefix = like_prefix(pattern);
    if prefix.is_empty() {
        return;
    }
    if let Some(upper) = prefix_upper_bound(&prefix) {
        out.predicates
            .push(Predicate::new(field, Op::Lt, vec![Value::Text(upper)]));
    }
    out.predicates
        .push(Predicate::new(field, Op::Gte, vec![Value::Text(prefix)]));
}

/// How a time field's column reads an absent value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Absent {
    /// NULL: a value operator already fails it.
    Null,
    /// `0` (NOT NULL, the matcher's `creationTime`): present is `> 0`.
    Zero,
    /// A negative sentinel below every (clamped, non-negative) present
    /// value (`endTime`, #4577): present is `>= 0`.
    Sentinel(i64),
    /// The field is never absent (NOT NULL, always written): every row is
    /// present, so `$exists: true` adds no term.
    Never,
}

/// Pushes a date-time filter on `field` exactly as `match_date_time_ms`
/// decides it (epoch milliseconds; a value operator never matches an absent
/// value). A column that reads absent as a value ([`Absent::Zero`],
/// [`Absent::Sentinel`]) has every value operator also require presence,
/// and `$exists` reads `= absent` / presence; otherwise absent is NULL.
pub(crate) fn push_time(
    out: &mut Vec<Predicate>,
    field: &str,
    prop: Option<&models::DateTimeFilterProperty>,
    absent: Absent,
) {
    let ms = |d: &chrono::DateTime<chrono::Utc>| Value::Int(d.timestamp_millis());
    let mut preds: Vec<Predicate> = Vec::new();
    let mut valued = false;
    let mut exists = None;
    match prop {
        None => return,
        Some(models::DateTimeFilterProperty::DateTimeUtc(d)) => {
            preds.push(Predicate::new(field, Op::Eq, vec![ms(d)]));
            valued = true;
        }
        Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(a)) => {
            exists = a.dollar_exists;
            for (op, v) in [
                (Op::Eq, &a.dollar_eq),
                (Op::Neq, &a.dollar_neq),
                (Op::Gt, &a.dollar_gt),
                (Op::Gte, &a.dollar_gte),
                (Op::Lt, &a.dollar_lt),
                (Op::Lte, &a.dollar_lte),
            ] {
                if let Some(d) = v {
                    preds.push(Predicate::new(field, op, vec![ms(d)]));
                    valued = true;
                }
            }
            if let Some(v) = &a.dollar_in {
                preds.push(Predicate::new(field, Op::In, v.iter().map(ms).collect()));
                valued = true;
            }
        }
    }
    let present = |out: &mut Vec<Predicate>| match absent {
        Absent::Zero => out.push(Predicate::new(field, Op::Gt, vec![Value::Int(0)])),
        Absent::Sentinel(_) => out.push(Predicate::new(field, Op::Gte, vec![Value::Int(0)])),
        Absent::Null => out.push(Predicate::new(field, Op::IsNotNull, Vec::new())),
        Absent::Never => {}
    };
    match (exists, absent) {
        (Some(true), _) => present(&mut preds),
        (Some(false), Absent::Zero) => {
            preds.push(Predicate::new(field, Op::Eq, vec![Value::Int(0)]))
        }
        (Some(false), Absent::Sentinel(v)) => {
            preds.push(Predicate::new(field, Op::Eq, vec![Value::Int(v)]))
        }
        (Some(false), Absent::Null) => preds.push(Predicate::new(field, Op::IsNull, Vec::new())),
        // An empty `IN` matches no row.
        (Some(false), Absent::Never) => preds.push(Predicate::new(field, Op::In, Vec::new())),
        (None, _) => {}
    }
    // A NULL already fails every value operator; a stored absent value
    // does not.
    if valued && absent != Absent::Null {
        present(&mut preds);
    }
    out.extend(preds);
}

/// Filter values one job search binds as SQL parameters, leaving ample room
/// under SQLite's bind limit (32766) for the cursor, the limit and the
/// per-key comparisons the compiler adds.
pub(crate) const MAX_FILTER_PARAMS: usize = 16_000;

/// Keeps the pushed-down predicates' combined values within `cap` by
/// dropping the largest lists to the residual matcher (dropping a predicate
/// only widens SQL's candidate set; the matcher decides the rest exactly).
fn cap_bind_params(out: &mut JobPushdown, cap: usize) {
    let mut total: usize = out.predicates.iter().map(|p| p.values.len()).sum();
    while total > cap {
        let Some((i, _)) = out
            .predicates
            .iter()
            .enumerate()
            .max_by_key(|(_, p)| p.values.len())
        else {
            break;
        };
        total = total.saturating_sub(out.predicates.remove(i).values.len());
        out.exact = false;
    }
}

/// A predicate every job satisfies that the compiler cannot push down
/// (`creationTime` declares no null tests): it makes the layer hand each
/// candidate to the residual callback, which runs the full matcher.
fn force_residual() -> Predicate {
    Predicate::new("creationTime", Op::IsNotNull, Vec::new())
}

/// `(totalItems, hasMoreTotalItems)` of a residual-filtered page: the
/// matches seen are a lower bound when rows lie beyond the page (`more`: the
/// lookahead row proves the total is strictly greater than `seen`, as
/// `hasMoreTotalItems` promises) or before it (`before`: earlier pages were
/// not counted).
fn residual_page_total(seen: usize, more: bool, before: bool) -> (i64, bool) {
    (i64::try_from(seen).unwrap_or(i64::MAX), more || before)
}

/// One search read over every shard: the merged key page, its stats, the
/// page's rows and (when asked) the count (exact up to the requested cap).
struct JobsRead {
    page: Page<i64>,
    stats: QueryStats,
    rows: std::collections::HashMap<u64, readstore::JobRow>,
    total: u64,
    /// More than [`JOB_TOTAL_COUNT_CAP`] jobs match: `total` is that cap.
    total_capped: bool,
}

/// A keyset cursor to resolve inside its owning shard's snapshot: the
/// cursor job's key and the search's matcher (a cursor row that no longer
/// matches is rejected, never restarted from the first page).
struct CursorAt<'a> {
    key: u64,
    matches: &'a dyn Fn(&readstore::JobRow) -> bool,
}

/// The `JOBS` position a cursor pins under `sort` (#4718), if any.
fn pinned_cursor(
    page: Option<&models::SearchQueryPageRequest>,
    key: u64,
    sort: &[query::SortKey],
) -> Option<Cursor> {
    let pinned = query::pinned_position::<u64, _>(page, sort, job_sort_field)?;
    let sort_values = pinned
        .iter()
        .zip(sort)
        .map(|(v, k)| match (k.field.as_str(), v) {
            // The layer stores an absent end as a sentinel, not NULL.
            ("endTime", query::SortVal::Null) => Some(Value::Int(end_time_value(None))),
            ("endTime", query::SortVal::Num(ms)) => {
                Some(Value::Int(end_time_value(u64::try_from(*ms).ok())))
            }
            (_, v) => query::value_of_sort_val(v),
        })
        .collect::<Option<Vec<Value>>>()?;
    Some(Cursor {
        sort_values,
        key: key as i64,
    })
}

/// Why a job search read produced no page.
#[derive(Debug)]
pub(crate) enum JobsReadError {
    /// The cursor job is gone or no longer matches the search.
    BadCursor,
    /// The search read more candidate rows than the per-request budget,
    /// summed over every shard; `scanned` is what it read before stopping.
    RowBudget {
        budget: usize,
        scanned: u64,
    },
    Store(ReadModelError),
}

impl JobsReadError {
    /// Candidate rows read before the failure (for the request's metrics).
    fn rows_scanned(&self) -> u64 {
        match self {
            Self::RowBudget { scanned, .. } => *scanned,
            _ => 0,
        }
    }
}

/// One request's candidate-row budget, shared by every shard it reads: each
/// shard gets only what the shards before it left, so a multi-shard gateway
/// scans at most `limit` rows per request, the same as a single shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SharedBudget {
    limit: usize,
    scanned: usize,
    /// What is left where a shard reads several files (ADR 0075, Q4).
    split: Allowance,
}

impl SharedBudget {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            scanned: 0,
            split: Allowance::for_rows(limit),
        }
    }

    /// What the next shard may spend.
    fn next_shard(&self) -> ReadOptions {
        ReadOptions {
            budget: RowBudget(self.limit.saturating_sub(self.scanned)),
            explain: false,
            split: Some(self.split),
        }
    }

    /// Charges what a completed read cost.
    fn charge(&mut self, cost: &QueryStats) {
        let rows = usize::try_from(cost.rows_scanned).unwrap_or(usize::MAX);
        self.scanned = self.scanned.saturating_add(rows);
        self.split.charge(cost);
    }

    /// The error for a shard that exhausted its share: reported against the
    /// request's limit, with everything scanned (the shard spent all it had).
    fn exhausted(&self) -> JobsReadError {
        JobsReadError::RowBudget {
            budget: self.limit,
            scanned: u64::try_from(self.limit.max(self.scanned)).unwrap_or(u64::MAX),
        }
    }
}

impl From<ReadModelError> for JobsReadError {
    fn from(e: ReadModelError) -> Self {
        Self::Store(e)
    }
}

/// The response for a failed read: a bad cursor or an exhausted row budget
/// is the caller's to fix (400); anything else is a storage fault (500).
fn read_failed(e: JobsReadError, cursor: Option<PageDirection>) -> apis::job::SearchJobsResponse {
    use apis::job::SearchJobsResponse as Resp;
    match e {
        JobsReadError::BadCursor => {
            let field = if cursor == Some(PageDirection::Before) {
                "before"
            } else {
                "after"
            };
            Resp::Status400_TheProvidedDataIsNotValid(crate::invalid_cursor_problem(
                &query::InvalidCursor { field },
            ))
        }
        JobsReadError::RowBudget { budget, .. }
        | JobsReadError::Store(ReadModelError::RowBudgetExceeded { budget }) => {
            Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                crate::ProblemKind::InvalidArgument,
                format!(
                    "this job search reads more than {budget} rows; narrow the filter, or page \
                     with a cursor instead of a deep offset"
                ),
            ))
        }
        JobsReadError::Store(e) => {
            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                "Job search failed",
                500,
                e.to_string(),
            ))
        }
    }
}

/// A failed [`ServerImpl::for_each_matching_job`] as a problem for routes
/// other than the search: `Ok` carries a 400 problem (the read exceeded the
/// row budget, so the caller must narrow it), `Err` a 500 storage fault.
pub(crate) fn bulk_read_problem(
    e: JobsReadError,
    what: &str,
) -> Result<models::ProblemDetail, models::ProblemDetail> {
    match e {
        JobsReadError::RowBudget { budget, .. }
        | JobsReadError::Store(ReadModelError::RowBudgetExceeded { budget }) => {
            Ok(crate::rejection(
                crate::ProblemKind::InvalidArgument,
                format!("{what} reads more than {budget} jobs; narrow the filter or the window"),
            ))
        }
        JobsReadError::BadCursor => Err(problem(
            "Job read failed",
            500,
            "unexpected cursor failure".to_string(),
        )),
        JobsReadError::Store(e) => Err(problem("Job read failed", 500, e.to_string())),
    }
}

/// The page a request asks for, in keyset terms.
#[derive(Debug, PartialEq, Eq)]
struct Window {
    /// Rows to skip from the start (`from` of an offset page).
    skip: usize,
    limit: usize,
    /// The cursor row's key and the direction to walk from it.
    cursor: Option<(u64, PageDirection)>,
}

fn window(page: Option<&models::SearchQueryPageRequest>) -> Result<Window, query::InvalidCursor> {
    use models::SearchQueryPageRequest as P;
    if let Some(P::CursorBackwardPagination(p)) = page {
        let before = query::decode_page_cursor("before", p.before.as_deref(), |c| {
            <u64 as query::CursorKey>::decode(c)
        })?;
        // The same clamp as every page request; without a cursor a backward
        // page is the first `limit` rows, as `query::paginate` serves it.
        let mut limit_page = models::LimitPagination::new();
        limit_page.limit = p.limit;
        let (_, limit) =
            query::positional_window(Some(&P::LimitPagination(limit_page))).unwrap_or((0, 0));
        return Ok(Window {
            skip: 0,
            limit,
            cursor: before.map(|k| (k, PageDirection::Before)),
        });
    }
    if let Some((after, limit)) = query::keyset_window::<u64>(page)? {
        return Ok(Window {
            skip: 0,
            limit,
            cursor: after.map(|k| (k, PageDirection::After)),
        });
    }
    let (skip, limit) = query::positional_window(page).unwrap_or((0, 0));
    Ok(Window {
        skip,
        limit,
        cursor: None,
    })
}

/// The value the `JOBS` sort field holds for `job` (the keyset position of a
/// cursor row).
fn sort_value(job: &readstore::JobRow, sort: Option<&Sort>) -> Value {
    let int = |v: u64| Value::Int(v as i64);
    match sort.map(|s| s.field.as_str()) {
        Some("processInstanceKey") => int(job.instance_key),
        Some("elementInstanceKey") => int(job.element_instance_key),
        Some("type") => Value::Text(job.job_type.clone()),
        Some("elementId") => Value::Text(job.element_id.clone()),
        Some("processDefinitionId") => Value::Text(job.process_definition_id.clone()),
        Some("creationTime") => int(job.created_at_ms),
        Some("endTime") => Value::Int(end_time_value(job.end_ms)),
        _ => int(job.key),
    }
}

/// The layer sort for a request's sort list, or `None` when no single index
/// orders it (the fallback).
fn indexed_sort(sort: &[query::SortKey]) -> Option<Option<Sort>> {
    match sort {
        [] => Some(None),
        [k] if INDEXED_SORTS.contains(&k.field.as_str()) => Some(Some(Sort {
            field: k.field.clone(),
            descending: k.descending,
        })),
        _ => None,
    }
}

impl ServerImpl {
    /// Phases 1 and 2 of `spec` over every shard. Each shard selects its
    /// keys, counts (`count`: the predicates and the total cap) and fetches its page rows inside ONE read
    /// snapshot, so the rows, the selection and the total agree.
    ///
    /// `cursor` is resolved inside its owning shard's snapshot (that shard
    /// is read first) and the position it yields is reused for the other
    /// shards, so an update to the cursor job between the request and the
    /// read cannot shift the page. `skip_rows_on_more`: a shard whose page
    /// overflows reads no rows (the fallback rejects that request).
    fn read_jobs(
        &self,
        spec: &QuerySpec,
        opts: ReadOptions,
        residual: &mut nanobpmn_read_model::query::conn::BatchResidualFn<'_>,
        count: Option<(&[Predicate], u64)>,
        cursor: Option<CursorAt<'_>>,
        skip_rows_on_more: bool,
    ) -> Result<JobsRead, JobsReadError> {
        // Validate independent of the shard count (an observer has none).
        validate(&JOBS, spec)?;
        let mut shards: Vec<_> = self.store.shards().into_iter().map(|(_, s)| s).collect();
        let mut spec = spec.clone();
        let mut pending = cursor;
        if let Some(c) = &pending {
            let key = c.key as i64;
            let mut owner = None;
            for (i, shard) in shards.iter().enumerate() {
                if shard.with_read_conn(|conn| job_on(conn, key))?.is_some() {
                    owner = Some(i);
                    break;
                }
            }
            let Some(owner) = owner else {
                return Err(JobsReadError::BadCursor);
            };
            let first = shards.remove(owner);
            shards.insert(0, first);
        }
        let mut pages = Vec::new();
        let mut rows = std::collections::HashMap::new();
        let mut total = 0u64;
        let mut total_capped = false;
        let mut budget = SharedBudget::new(opts.budget.0);
        let mut counting =
            Allowance::for_rows(count.map_or(0, |(_, c)| usize::try_from(c).unwrap_or(usize::MAX)));
        // A fallback read (`skip_rows_on_more`) caps the matches over every
        // shard, not per shard (#3904): each shard reads at most what the
        // shards before it left of `spec.limit` (one row once nothing is left,
        // to detect an overflow), and a shard that overflows stops the read.
        // So at most `spec.limit + 1` rows are loaded, whatever the shard count.
        let cap = spec.limit;
        let mut kept = 0usize;
        for shard in shards {
            if skip_rows_on_more {
                spec.limit = cap.saturating_sub(kept).max(1);
            }
            let shard_opts = ReadOptions {
                explain: opts.explain,
                ..budget.next_shard()
            };
            let resolve = pending.take();
            let (page, shard_rows, n) = shard
                .with_read_conn(|conn| {
                    if let Some(c) = resolve {
                        // The cursor's position, read in the snapshot this page
                        // is selected from.
                        match job_on(conn, c.key as i64)?.filter(|r| (c.matches)(r)) {
                            Some(row) => {
                                spec.cursor = Some(Cursor {
                                    sort_values: vec![sort_value(&row, spec.sort.first())],
                                    key: row.key as i64,
                                })
                            }
                            None => return Ok(None),
                        }
                    }
                    // Hot, then cold jobs (#3979): a key lives in exactly
                    // one table, so the merged page is one `jobs` table's.
                    // The cold read spends what the hot one left.
                    let hot = select_page_batched(
                        conn,
                        &JOBS,
                        &spec,
                        shard_opts,
                        &mut *residual,
                        |_, k| Ok(k.to_vec()),
                    )?;
                    let mut cold_opts = ReadOptions {
                        budget: RowBudget(
                            shard_opts
                                .budget
                                .0
                                .saturating_sub(hot.1.rows_scanned as usize),
                        ),
                        ..shard_opts
                    };
                    cold_opts.charge(&hot.1);
                    let cold = select_page_batched(
                        conn,
                        &JOBS_COLD,
                        &spec,
                        cold_opts,
                        &mut *residual,
                        |_, k| Ok(k.to_vec()),
                    )?;
                    let page = merge_key_pages(&JOBS, &spec, vec![hot, cold]);
                    let shard_rows = if skip_rows_on_more && page.0.has_more {
                        Vec::new()
                    } else {
                        jobs_on(conn, &page.0.items)?
                    };
                    // Budgeted, unordered count: this shard counts at most
                    // what the cap leaves after the shards before it.
                    let n = match count {
                        Some((p, cap)) => {
                            let cap = cap.saturating_sub(total);
                            let hot =
                                count_matching_capped_within(conn, &JOBS, p, cap, &mut counting)?;
                            if hot.1 {
                                (hot.0, true)
                            } else {
                                let cold = count_matching_capped_within(
                                    conn,
                                    &JOBS_COLD,
                                    p,
                                    cap.saturating_sub(hot.0),
                                    &mut counting,
                                )?;
                                (hot.0.saturating_add(cold.0), cold.1)
                            }
                        }
                        None => (0, false),
                    };
                    Ok(Some((page, shard_rows, n)))
                })
                .map_err(|e| match e {
                    // This shard spent what the shards before it left.
                    ReadModelError::RowBudgetExceeded { .. } => budget.exhausted(),
                    e => JobsReadError::Store(e),
                })?
                .ok_or(JobsReadError::BadCursor)?;
            budget.charge(&page.1);
            kept = kept.saturating_add(page.0.items.len());
            let overflow = skip_rows_on_more && (page.0.has_more || kept > cap);
            pages.push(page);
            rows.extend(shard_rows.into_iter().map(|r| (r.key, r)));
            total = total.saturating_add(n.0);
            total_capped |= n.1;
            if overflow {
                break;
            }
        }
        spec.limit = cap;
        let (page, stats) = merge_key_pages(&JOBS, &spec, pages);
        Ok(JobsRead {
            page,
            stats,
            rows,
            total,
            total_capped,
        })
    }

    /// Visits every job that `predicates` (and, when `!exact`, the residual
    /// `matches`) select, once each, shard by shard and, within a shard, hot
    /// then cold jobs, each in job-key order (#3949 A). Callers are order-independent. It replaces the
    /// whole-table `store.jobs()` load for non-search callers: memory is one
    /// page at a time, and the rows scanned over all shards and pages are
    /// capped by [`JOB_SEARCH_ROW_BUDGET`] (a [`JobsReadError::RowBudget`]
    /// beyond it). Each shard is walked with its own keyset cursor, so no
    /// shard ever rereads rows another shard's progress discarded; likewise
    /// the hot and cold tables of a shard each have their own cursor. Each page
    /// is its own read snapshot; a job archived from hot to cold between the
    /// walks is still visited once. Synchronous: call it only from a blocking
    /// worker (see [`Self::run_bulk_job_read`]).
    pub(crate) fn for_each_matching_job(
        &self,
        predicates: Vec<Predicate>,
        exact: bool,
        matches: &dyn Fn(&readstore::JobRow) -> bool,
        f: &mut dyn FnMut(readstore::JobRow),
    ) -> Result<(), JobsReadError> {
        self.for_each_matching_job_paged(
            predicates,
            exact,
            matches,
            JOB_BULK_PAGE_ROWS,
            JOB_SEARCH_ROW_BUDGET,
            f,
        )
        .map(|_| ())
    }

    /// [`Self::for_each_matching_job`] with `page_rows` jobs per page and a
    /// `budget_rows` row budget (tests use tiny pages and budgets). Returns
    /// the rows scanned.
    pub(super) fn for_each_matching_job_paged(
        &self,
        mut predicates: Vec<Predicate>,
        exact: bool,
        matches: &dyn Fn(&readstore::JobRow) -> bool,
        page_rows: usize,
        budget_rows: usize,
        f: &mut dyn FnMut(readstore::JobRow),
    ) -> Result<u64, JobsReadError> {
        if !exact {
            predicates.push(force_residual());
        }
        let mut residual = |conn: &nanobpmn_read_model::query::rusqlite::Connection,
                            keys: &[i64],
                            _: &[Predicate]|
         -> Result<Vec<bool>, ReadModelError> {
            let hits: std::collections::HashSet<u64> = jobs_on(conn, keys)?
                .iter()
                .filter(|job| matches(job))
                .map(|job| job.key)
                .collect();
            Ok(keys.iter().map(|k| hits.contains(&(*k as u64))).collect())
        };
        let mut spec = QuerySpec {
            predicates,
            sort: vec![Sort {
                field: "jobKey".to_string(),
                descending: false,
            }],
            cursor: None,
            direction: PageDirection::After,
            limit: page_rows.max(1),
        };
        validate(&JOBS, &spec)?;
        let mut budget = SharedBudget::new(budget_rows);
        for (_, shard) in self.store.shards() {
            // Keys visited in this shard's hot walk. Each page is its own
            // snapshot, so the archiver can move an already-visited hot job
            // into `jobs_cold` before the cold walk reaches it; skipping these
            // keys there keeps visitation once-only. Bounded by the row budget.
            let mut seen_hot: std::collections::HashSet<u64> = std::collections::HashSet::new();
            // Hot, then cold jobs (#3979), each walked to exhaustion with its
            // own cursor: a table whose rows the residual rejects is scanned
            // once, never again per page of the other table.
            for table in [&JOBS, &JOBS_COLD] {
                spec.cursor = None;
                loop {
                    let opts = budget.next_shard();
                    let ((page, stats), rows) = shard
                        .with_read_conn(|conn| {
                            let page = select_page_batched(
                                conn,
                                table,
                                &spec,
                                opts,
                                &mut residual,
                                |_, k| Ok(k.to_vec()),
                            )?;
                            let rows = jobs_on(conn, &page.0.items)?;
                            Ok((page, rows))
                        })
                        .map_err(|e| match e {
                            ReadModelError::RowBudgetExceeded { .. } => budget.exhausted(),
                            e => JobsReadError::Store(e),
                        })?;
                    budget.charge(&stats);
                    let mut rows: std::collections::HashMap<u64, readstore::JobRow> =
                        rows.into_iter().map(|r| (r.key, r)).collect();
                    let is_hot = std::ptr::eq(table, &JOBS);
                    for k in &page.items {
                        let key = *k as u64;
                        if is_hot {
                            seen_hot.insert(key);
                        } else if seen_hot.contains(&key) {
                            continue;
                        }
                        if let Some(row) = rows.remove(&key) {
                            f(row);
                        }
                    }
                    match page.items.last() {
                        Some(last) if page.has_more => {
                            spec.cursor = Some(Cursor {
                                sort_values: vec![Value::Int(*last)],
                                key: *last,
                            })
                        }
                        _ => break,
                    }
                }
            }
        }
        Ok(u64::try_from(budget.scanned).unwrap_or(u64::MAX))
    }

    /// The job-statistics `created` aggregates (#3949): per shard, one SQL
    /// aggregate over its hot and cold jobs in one read transaction (see
    /// [`created_job_aggregates`]), the shards' groups then summed. It visits
    /// no rows and has no row budget, so a window over any number of jobs
    /// succeeds. Synchronous: call it only from a blocking worker (see
    /// [`Self::run_bulk_job_read`]).
    pub(crate) fn created_job_aggregates(
        &self,
        from_ms: u64,
        to_ms: u64,
        job_type: Option<&str>,
        grouping: CreatedJobGrouping,
    ) -> Result<Vec<CreatedJobAgg>, ReadModelError> {
        let mut merged: std::collections::BTreeMap<(Option<String>, u64), (u64, u64)> =
            std::collections::BTreeMap::new();
        for (_, shard) in self.store.shards() {
            let groups = shard.with_read_conn(|conn| {
                created_job_aggregates(conn, from_ms, to_ms, job_type, grouping)
            })?;
            for g in groups {
                let slot = merged.entry((g.job_type, g.bucket)).or_insert((0, 0));
                slot.0 = slot.0.saturating_add(g.count);
                slot.1 = slot.1.max(g.last_ms);
            }
        }
        Ok(merged
            .into_iter()
            .map(|((job_type, bucket), (count, last_ms))| CreatedJobAgg {
                job_type,
                bucket,
                count,
                last_ms,
            })
            .collect())
    }

    /// Runs a synchronous bulk job read (`f`) on a blocking worker, never on
    /// a Tokio worker: it reads SQLite and waits for read-pool connections.
    /// It shares the job search's permits, so bulk reads and searches
    /// together occupy at most [`JOB_SEARCH_CONCURRENCY`] blocking workers.
    /// A caller that disconnects while queued never starts the read.
    pub(crate) async fn run_bulk_job_read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&ServerImpl) -> T + Send + 'static,
    ) -> Result<T, ()> {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct CancelOnDrop(Arc<AtomicBool>);
        impl Drop for CancelOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        let _cancel = CancelOnDrop(Arc::clone(&cancelled));
        let permit =
            nanobpmn_read_model::hold::waiting_for("a search permit", JOB_READ_PERMITS.acquire())
                .await
                .map_err(|_| ())?;
        let server = self.clone();
        tokio::task::spawn_blocking(nanobpmn_read_model::hold::propagate(move || {
            let _permit = permit;
            if cancelled.load(Ordering::SeqCst) {
                return Err(());
            }
            #[cfg(test)]
            tests::record_search_thread();
            Ok(f(&server))
        }))
        .await
        .map_err(|_| ())?
    }

    /// `POST /v2/jobs/search`. The search reads SQLite synchronously and waits
    /// for read-pool connections, so it runs on a blocking worker, never on a
    /// Tokio worker: a burst of slow searches cannot starve unrelated routes.
    /// The semaphore bounds how many blocking workers job searches occupy, and
    /// a search whose client disconnects while queued for a permit never runs
    /// (same shape as `search_agent_instances_impl`, #3398).
    pub(crate) async fn search_jobs_impl(
        &self,
        body: &Option<models::JobSearchQuery>,
    ) -> Result<apis::job::SearchJobsResponse, ()> {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct CancelOnDrop(Arc<AtomicBool>);
        impl Drop for CancelOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        let _cancel = CancelOnDrop(Arc::clone(&cancelled));
        // #2704: the jobs of processes the caller may read, pushed into the
        // query as a predicate.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        let permit =
            nanobpmn_read_model::hold::waiting_for("a search permit", JOB_READ_PERMITS.acquire())
                .await
                .map_err(|_| ())?;
        let server = self.clone();
        let body = body.clone();
        // The permit moves into the blocking task, so a cancelled caller still
        // holds it until the blocking work really ends.
        tokio::task::spawn_blocking(nanobpmn_read_model::hold::propagate(move || {
            let _permit = permit;
            if cancelled.load(Ordering::SeqCst) {
                return Err(());
            }
            server.search_jobs_blocking(&body, &visible)
        }))
        .await
        .map_err(|_| ())?
    }

    /// The synchronous body of [`Self::search_jobs_impl`]; call it only from a
    /// blocking worker.
    fn search_jobs_blocking(
        &self,
        body: &Option<models::JobSearchQuery>,
        visible: &ReadScope,
    ) -> Result<apis::job::SearchJobsResponse, ()> {
        use apis::job::SearchJobsResponse as Resp;
        #[cfg(test)]
        tests::record_search_thread();

        let started = std::time::Instant::now();
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let page_request = body.as_ref().and_then(|q| q.page.as_ref());
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::JobSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        let observe = |stats: &QueryStats| {
            crate::search::observe_query("searchJobs", stats, started.elapsed());
        };
        let bad_cursor = |dir: PageDirection| {
            let field = if dir == PageDirection::After {
                "after"
            } else {
                "before"
            };
            Resp::Status400_TheProvidedDataIsNotValid(crate::invalid_cursor_problem(
                &query::InvalidCursor { field },
            ))
        };
        let roots = readstore::RootResolver::new(|k| self.store.process_instance(k));
        let window = page_or_400!(window(page_request), Resp);
        let pushdown = match filter {
            None => Some(JobPushdown {
                predicates: Vec::new(),
                exact: true,
            }),
            Some(f) => job_pushdown(f),
        };
        let pushdown = pushdown.and_then(|p| visible_pushdown(p, visible));
        let Some(pushdown) = pushdown else {
            // A contradiction: no job can match, so no cursor row can either.
            observe(&QueryStats::default());
            if let Some((_, dir)) = window.cursor {
                return Ok(bad_cursor(dir));
            }
            return Ok(Resp::Status200_TheJobSearchResult(
                models::JobSearchQueryResult::new(
                    query::page_response::<u64>(0, None, None),
                    Vec::new(),
                ),
            ));
        };
        let mut predicates = pushdown.predicates.clone();
        if !pushdown.exact {
            predicates.push(force_residual());
        }
        let matches = |job: &readstore::JobRow| {
            visible.admits(&job.process_definition_id)
                && filter.is_none_or(|f| job_matches_filter(f, job))
        };
        // One `jobs_on` read per candidate batch, not one row read per
        // candidate (#3880).
        let mut residual = |conn: &nanobpmn_read_model::query::rusqlite::Connection,
                            keys: &[i64],
                            _: &[Predicate]|
         -> Result<Vec<bool>, ReadModelError> {
            let hits: std::collections::HashSet<u64> = jobs_on(conn, keys)?
                .iter()
                .filter(|job| matches(job))
                .map(|job| job.key)
                .collect();
            Ok(keys.iter().map(|k| hits.contains(&(*k as u64))).collect())
        };
        let opts = ReadOptions {
            budget: RowBudget(JOB_SEARCH_ROW_BUDGET),
            explain: false,
            split: None,
        };

        let Some(layer_sort) = indexed_sort(&sort) else {
            // Fallback: a sort no index orders. Read the matches (bounded),
            // then sort and page them with the shared pipeline.
            let spec = QuerySpec {
                predicates,
                limit: FALLBACK_MAX_ROWS,
                ..Default::default()
            };
            let JobsRead {
                page: keys,
                stats,
                rows: mut by_key,
                ..
            } = match self.read_jobs(&spec, opts, &mut residual, None, None, true) {
                Ok(read) => read,
                Err(e) => {
                    observe(&QueryStats {
                        rows_scanned: e.rows_scanned(),
                        ..Default::default()
                    });
                    return Ok(read_failed(e, None));
                }
            };
            if keys.has_more {
                observe(&stats);
                let fields: Vec<&str> = sort.iter().map(|k| k.field.as_str()).collect();
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                    crate::ProblemKind::InvalidArgument,
                    format!(
                        "more than {FALLBACK_MAX_ROWS} jobs match; sorting them by {} needs a \
                         narrower filter (sort by one of {} to page any number of jobs)",
                        fields.join(", "),
                        INDEXED_SORTS.join(", ")
                    ),
                )));
            }
            let rows: Vec<readstore::JobRow> = keys
                .items
                .iter()
                .filter_map(|k| by_key.remove(&(*k as u64)))
                .collect();
            let mut matched: Vec<&readstore::JobRow> = rows.iter().collect();
            query::sort_items(
                &mut matched,
                &sort,
                |job, field| job_sort_val(job, field),
                |job| job.key,
            );
            let sorted: Vec<(u64, &readstore::JobRow)> =
                matched.into_iter().map(|job| (job.key, job)).collect();
            let page =
                match query::paginate_pinned(sorted, page_request, &sort, "jobKey", job_sort_field)
                {
                    Ok(page) => page,
                    Err(e) => {
                        observe(&stats);
                        return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                            crate::invalid_cursor_problem(&e),
                        ));
                    }
                };
            let items: Vec<models::JobSearchResult> = page
                .items
                .into_iter()
                .map(|job| job_search_result(job, &roots))
                .collect();
            observe(&QueryStats {
                rows_returned: items.len() as u64,
                ..stats
            });
            return Ok(Resp::Status200_TheJobSearchResult(
                models::JobSearchQueryResult::new(page.response, items),
            ));
        };

        // Keyset path. A cursor that pins its position resumes from it. The
        // row of a key-only cursor must still exist and match the search: a
        // cursor this search could not have issued is rejected, never
        // restarted from the first page.
        let direction = window.cursor.map_or(PageDirection::After, |(_, d)| d);
        let pinned = window
            .cursor
            .and_then(|(key, _)| pinned_cursor(page_request, key, &sort))
            .and_then(|c| query::seekable(&JOBS, layer_sort.as_slice(), c));
        let cursor_at = match (&pinned, window.cursor) {
            (None, Some((key, _))) => Some(CursorAt {
                key,
                matches: &matches,
            }),
            _ => None,
        };
        let spec = QuerySpec {
            predicates: predicates.clone(),
            sort: layer_sort.into_iter().collect(),
            cursor: pinned,
            direction,
            limit: window.skip.saturating_add(window.limit),
        };
        let count = pushdown
            .exact
            .then_some((predicates.as_slice(), JOB_TOTAL_COUNT_CAP));
        let JobsRead {
            page,
            stats,
            rows: mut by_key,
            total,
            total_capped,
        } = match self.read_jobs(&spec, opts, &mut residual, count, cursor_at, false) {
            Ok(read) => read,
            Err(e) => {
                observe(&QueryStats {
                    rows_scanned: e.rows_scanned(),
                    ..Default::default()
                });
                return Ok(read_failed(e, window.cursor.map(|(_, d)| d)));
            }
        };
        let rows: Vec<readstore::JobRow> = page
            .items
            .iter()
            .skip(window.skip)
            .filter_map(|k| by_key.remove(&(*k as u64)))
            .collect();
        let (total, has_more_total) = if pushdown.exact {
            (i64::try_from(total).unwrap_or(i64::MAX), total_capped)
        } else if window.limit == 0 {
            // Count-only page: the read above validated any cursor and keeps
            // no rows, so count the matches separately, over the whole
            // filter (no offset, no cursor), up to `FALLBACK_MAX_ROWS`; a
            // capped count is a lower bound flagged by `hasMoreTotalItems`.
            let count_spec = QuerySpec {
                predicates: predicates.clone(),
                sort: Vec::new(),
                cursor: None,
                direction: PageDirection::After,
                limit: FALLBACK_MAX_ROWS,
            };
            match self.read_jobs(&count_spec, opts, &mut residual, None, None, true) {
                Ok(read) => residual_page_total(read.page.items.len(), read.page.has_more, false),
                Err(e) => {
                    observe(&QueryStats {
                        rows_scanned: stats.rows_scanned.saturating_add(e.rows_scanned()),
                        ..Default::default()
                    });
                    return Ok(read_failed(e, None));
                }
            }
        } else {
            let before = window.cursor.is_some();
            residual_page_total(page.items.len(), page.has_more, before)
        };
        let mut response =
            query::pinned_page_response(total, &sort, "jobKey", &rows, |job| job.key, job_sort_val);
        response.has_more_total_items = has_more_total;
        let items: Vec<models::JobSearchResult> = rows
            .iter()
            .map(|job| job_search_result(job, &roots))
            .collect();
        observe(&QueryStats {
            rows_returned: items.len() as u64,
            ..stats
        });
        Ok(Resp::Status200_TheJobSearchResult(
            models::JobSearchQueryResult::new(response, items),
        ))
    }
}

#[cfg(test)]
#[path = "tests/jobs.rs"]
mod tests;
