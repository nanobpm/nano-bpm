//! Search-query support: the advanced filter algebra, multi-field sorting, and
//! cursor/offset pagination shared by the `search*` endpoints.
//!
//! The generated request models express filters as either a bare value (exact
//! match) or an "advanced" object carrying the `$eq`/`$neq`/`$exists`/`$in`/
//! `$notIn`/`$like` operators. Every advanced filter has the same shape, so we
//! normalise each one into a single [`Ops`] matcher that compares against a
//! string projection of the engine value. Keys project to their decimal string,
//! enums to their wire spelling (their `Display`), and string fields to
//! themselves.

use nanobpm_gateway_rest::{models, types};

/// The advanced-filter operators, normalised to string comparisons. `None`
/// fields are simply not constrained.
#[derive(Default)]
pub struct Ops {
    eq: Option<String>,
    neq: Option<String>,
    exists: Option<bool>,
    in_: Option<Vec<String>>,
    not_in: Option<Vec<String>>,
    like: Option<String>,
}

impl Ops {
    /// Whether `value` (the engine value's string projection, or `None` when the
    /// property is absent) satisfies every operator present on this filter.
    pub fn matches(&self, value: Option<&str>) -> bool {
        if matches!(self.exists, Some(e) if e != value.is_some()) {
            return false;
        }
        let v = match value {
            Some(v) => v,
            None => {
                // An absent value can only satisfy an `$exists: false` (handled
                // above); any value-based operator fails to match.
                return self.eq.is_none()
                    && self.neq.is_none()
                    && self.in_.is_none()
                    && self.not_in.is_none()
                    && self.like.is_none();
            }
        };
        if self.eq.as_deref().is_some_and(|eq| v != eq) {
            return false;
        }
        if self.neq.as_deref().is_some_and(|neq| v == neq) {
            return false;
        }
        if self
            .in_
            .as_ref()
            .is_some_and(|in_| !in_.iter().any(|x| x == v))
        {
            return false;
        }
        if self
            .not_in
            .as_ref()
            .is_some_and(|not_in| not_in.iter().any(|x| x == v))
        {
            return false;
        }
        if self
            .like
            .as_deref()
            .is_some_and(|like| !like_matches(like, v))
        {
            return false;
        }
        true
    }
}

/// The numeric advanced-filter operators (integer and date-time), normalised to
/// `i64` comparisons. Date-times are projected to epoch milliseconds so integer
/// and timestamp filters share one comparator. `None` fields are unconstrained.
#[derive(Default)]
struct NumOps {
    eq: Option<i64>,
    neq: Option<i64>,
    exists: Option<bool>,
    gt: Option<i64>,
    gte: Option<i64>,
    lt: Option<i64>,
    lte: Option<i64>,
    in_: Option<Vec<i64>>,
}

impl NumOps {
    /// Whether `value` (the engine value's `i64` projection, or `None` when the
    /// property is absent) satisfies every operator present on this filter.
    fn matches(&self, value: Option<i64>) -> bool {
        if matches!(self.exists, Some(e) if e != value.is_some()) {
            return false;
        }
        let v = match value {
            Some(v) => v,
            None => {
                // An absent value can only satisfy an `$exists: false` (handled
                // above); any value-based operator fails to match.
                return self.eq.is_none()
                    && self.neq.is_none()
                    && self.gt.is_none()
                    && self.gte.is_none()
                    && self.lt.is_none()
                    && self.lte.is_none()
                    && self.in_.is_none();
            }
        };
        if self.eq.is_some_and(|eq| v != eq) {
            return false;
        }
        if self.neq.is_some_and(|neq| v == neq) {
            return false;
        }
        if self.gt.is_some_and(|gt| v <= gt) {
            return false;
        }
        if self.gte.is_some_and(|gte| v < gte) {
            return false;
        }
        if self.lt.is_some_and(|lt| v >= lt) {
            return false;
        }
        if self.lte.is_some_and(|lte| v > lte) {
            return false;
        }
        if self.in_.as_ref().is_some_and(|in_| !in_.contains(&v)) {
            return false;
        }
        true
    }
}

/// Matches a `$like` pattern against a value. `*` matches any run of characters,
/// `?` matches a single character, and `\` escapes the next metacharacter. The
/// match is anchored to the whole string.
fn like_matches(pattern: &str, value: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let v: Vec<char> = value.chars().collect();
    // Classic backtracking wildcard matcher with a remembered `*` position.
    let (mut pi, mut vi) = (0usize, 0usize);
    let (mut star_p, mut star_v): (Option<usize>, usize) = (None, 0);
    while vi < v.len() {
        let lit = if pi < p.len() && p[pi] == '\\' && pi + 1 < p.len() {
            Some(p[pi + 1])
        } else {
            None
        };
        if let Some(c) = lit {
            if c == v[vi] {
                pi += 2;
                vi += 1;
                continue;
            }
        } else if pi < p.len() && p[pi] == '?' {
            pi += 1;
            vi += 1;
            continue;
        } else if pi < p.len() && p[pi] == '*' {
            star_p = Some(pi);
            star_v = vi;
            pi += 1;
            continue;
        } else if pi < p.len() && p[pi] == v[vi] {
            pi += 1;
            vi += 1;
            continue;
        }
        // Mismatch: backtrack to the last `*` if there was one.
        if let Some(sp) = star_p {
            pi = sp + 1;
            star_v += 1;
            vi = star_v;
        } else {
            return false;
        }
    }
    // Consume any trailing `*`s in the pattern.
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Builds an [`Ops`] from an advanced filter's standard fields, projecting each
/// typed value to a string via `conv`. The optional `like` token is passed
/// through directly (only string-bearing filters carry one).
macro_rules! ops {
    ($adv:expr, $conv:expr) => {{
        let a = $adv;
        let conv = $conv;
        Ops {
            eq: a.dollar_eq.as_ref().map(&conv),
            neq: a.dollar_neq.as_ref().map(&conv),
            exists: a.dollar_exists,
            in_: a.dollar_in.as_ref().map(|v| v.iter().map(&conv).collect()),
            not_in: a
                .dollar_not_in
                .as_ref()
                .map(|v| v.iter().map(&conv).collect()),
            like: None,
        }
    }};
    ($adv:expr, $conv:expr, like) => {{
        let mut o = ops!($adv, $conv);
        o.like = $adv.dollar_like.clone();
        o
    }};
    // Variant for filters that carry `$like` but no `$notIn` (the enum-state
    // filters): omit `not_in`, include `like`.
    ($adv:expr, $conv:expr, like_no_notin) => {{
        let a = $adv;
        let conv = $conv;
        Ops {
            eq: a.dollar_eq.as_ref().map(&conv),
            neq: a.dollar_neq.as_ref().map(&conv),
            exists: a.dollar_exists,
            in_: a.dollar_in.as_ref().map(|v| v.iter().map(&conv).collect()),
            not_in: None,
            like: a.dollar_like.clone(),
        }
    }};
}

/// Matches a `StringFilterProperty` (bare string or advanced) against a value.
pub fn match_string(filter: &Option<models::StringFilterProperty>, value: &str) -> bool {
    match_string_opt(filter, Some(value))
}

/// Matches a `StringFilterProperty` against a possibly-absent string value.
/// Passing `None` models a schema field Nano does not yet project: an equality/
/// `$like`/`$in` filter then correctly yields no match (so the field is not
/// silently ignored), while `$exists: false` still matches. This keeps declared
/// filters honest instead of returning rows a client asked to exclude.
pub fn match_string_opt(
    filter: &Option<models::StringFilterProperty>,
    value: Option<&str>,
) -> bool {
    match filter {
        None => true,
        Some(f) => match_string_property(f, value),
    }
}

/// Matches a required (non-optional) `StringFilterProperty` against a
/// possibly-absent string value — the shape carried by nested filters where the
/// property itself is mandatory (e.g. `VariableValueFilterProperty.value`).
/// Shares its semantics with [`match_string_opt`] so the two cannot drift.
pub fn match_string_property(filter: &models::StringFilterProperty, value: Option<&str>) -> bool {
    match filter {
        models::StringFilterProperty::String(s) => value == Some(s.as_str()),
        models::StringFilterProperty::AdvancedStringFilter(a) => {
            ops!(a, |s: &String| s.clone(), like).matches(value)
        }
    }
}

/// Matches an `IntegerFilterProperty` (bare int or advanced `$eq`/`$neq`/
/// `$exists`/`$gt`/`$gte`/`$lt`/`$lte`/`$in`) against a possibly-absent integer.
pub fn match_integer(filter: &Option<models::IntegerFilterProperty>, value: Option<i64>) -> bool {
    match filter {
        None => true,
        Some(models::IntegerFilterProperty::I32(n)) => value == Some(*n as i64),
        Some(models::IntegerFilterProperty::AdvancedIntegerFilter(a)) => NumOps {
            eq: a.dollar_eq.map(i64::from),
            neq: a.dollar_neq.map(i64::from),
            exists: a.dollar_exists,
            gt: a.dollar_gt.map(i64::from),
            gte: a.dollar_gte.map(i64::from),
            lt: a.dollar_lt.map(i64::from),
            lte: a.dollar_lte.map(i64::from),
            in_: a
                .dollar_in
                .as_ref()
                .map(|v| v.iter().map(|&n| i64::from(n)).collect()),
        }
        .matches(value),
    }
}

/// Matches a `DateTimeFilterProperty` (bare date-time or advanced range filter)
/// against a possibly-absent value expressed as epoch milliseconds. Comparisons
/// are performed in millisecond space so `$gt`/`$lt` behave as calendar
/// comparisons; passing `None` correctly yields no match for value operators
/// while satisfying `$exists: false`.
pub fn match_date_time_ms(
    filter: &Option<models::DateTimeFilterProperty>,
    value_ms: Option<i64>,
) -> bool {
    match filter {
        None => true,
        Some(models::DateTimeFilterProperty::DateTimeUtc(dt)) => {
            value_ms == Some(dt.timestamp_millis())
        }
        Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(a)) => NumOps {
            eq: a.dollar_eq.map(|d| d.timestamp_millis()),
            neq: a.dollar_neq.map(|d| d.timestamp_millis()),
            exists: a.dollar_exists,
            gt: a.dollar_gt.map(|d| d.timestamp_millis()),
            gte: a.dollar_gte.map(|d| d.timestamp_millis()),
            lt: a.dollar_lt.map(|d| d.timestamp_millis()),
            lte: a.dollar_lte.map(|d| d.timestamp_millis()),
            in_: a
                .dollar_in
                .as_ref()
                .map(|v| v.iter().map(|d| d.timestamp_millis()).collect()),
        }
        .matches(value_ms),
    }
}

/// Matches an `ElementIdFilterProperty` (bare string or `$like` advanced
/// filter) against an element id. Its advanced filter mixes `String` (`$eq`/
/// `$neq`) and `ElementId` (`$in`/`$notIn`) field types, so the `Ops` matcher is
/// assembled by hand rather than via the single-`conv` `ops!` macro.
pub fn match_element_id(filter: &Option<models::ElementIdFilterProperty>, value: &str) -> bool {
    match filter {
        None => true,
        Some(models::ElementIdFilterProperty::String(s)) => s == value,
        Some(models::ElementIdFilterProperty::AdvancedElementIdFilter(a)) => Ops {
            eq: a.dollar_eq.clone(),
            neq: a.dollar_neq.clone(),
            exists: a.dollar_exists,
            in_: a
                .dollar_in
                .as_ref()
                .map(|v| v.iter().map(|e| e.0.clone()).collect()),
            not_in: a
                .dollar_not_in
                .as_ref()
                .map(|v| v.iter().map(|e| e.0.clone()).collect()),
            like: a.dollar_like.clone(),
        }
        .matches(Some(value)),
    }
}

/// Matches an `ElementInstanceStateFilterProperty` against a state's wire
/// spelling (`ACTIVE`/`COMPLETED`/`TERMINATED`).
pub fn match_element_instance_state(
    filter: &Option<models::ElementInstanceStateFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::ElementInstanceStateFilterProperty::ElementInstanceStateEnum(e)) => {
            e.to_string() == value
        }
        Some(models::ElementInstanceStateFilterProperty::AdvancedElementInstanceStateFilter(a)) => {
            ops!(
                a,
                |e: &models::ElementInstanceStateEnum| e.to_string(),
                like_no_notin
            )
            .matches(Some(value))
        }
    }
}

/// Matches a `WaitStateElementTypeFilterProperty` (bare enum or advanced) against
/// an element type's wire spelling (e.g. `SERVICE_TASK`).
pub fn match_wait_state_element_type(
    filter: &Option<models::WaitStateElementTypeFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::WaitStateElementTypeFilterProperty::WaitStateElementTypeEnum(e)) => {
            e.to_string() == value
        }
        Some(models::WaitStateElementTypeFilterProperty::AdvancedWaitStateElementTypeFilter(a)) => {
            ops!(
                a,
                |e: &models::WaitStateElementTypeEnum| e.to_string(),
                like_no_notin
            )
            .matches(Some(value))
        }
    }
}

/// Matches a `WaitStateTypeFilterProperty` (bare enum or advanced) against a wait
/// state type's wire spelling (`JOB`/`MESSAGE`).
pub fn match_wait_state_type(
    filter: &Option<models::WaitStateTypeFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::WaitStateTypeFilterProperty::WaitStateTypeEnum(e)) => e.to_string() == value,
        Some(models::WaitStateTypeFilterProperty::AdvancedWaitStateTypeFilter(a)) => ops!(
            a,
            |e: &models::WaitStateTypeEnum| e.to_string(),
            like_no_notin
        )
        .matches(Some(value)),
    }
}

/// Matches a `ClusterVariableScopeFilterProperty` (bare enum or advanced)
/// against a scope's wire spelling (`GLOBAL`/`TENANT`).
pub fn match_cluster_variable_scope(
    filter: &Option<models::ClusterVariableScopeFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::ClusterVariableScopeFilterProperty::ClusterVariableScopeEnum(e)) => {
            e.to_string() == value
        }
        Some(models::ClusterVariableScopeFilterProperty::AdvancedClusterVariableScopeFilter(a)) => {
            ops!(
                a,
                |e: &models::ClusterVariableScopeEnum| e.to_string(),
                like_no_notin
            )
            .matches(Some(value))
        }
    }
}

/// Matches a `GlobalListenerSourceFilterProperty` (bare enum or advanced)
/// against a source's wire spelling (`API`/`CONFIGURATION`, #3277).
pub fn match_global_listener_source(
    filter: &Option<models::GlobalListenerSourceFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::GlobalListenerSourceFilterProperty::GlobalListenerSourceEnum(e)) => {
            e.to_string() == value
        }
        Some(models::GlobalListenerSourceFilterProperty::AdvancedGlobalListenerSourceFilter(a)) => {
            ops!(
                a,
                |e: &models::GlobalListenerSourceEnum| e.to_string(),
                like_no_notin
            )
            .matches(Some(value))
        }
    }
}

/// Matches a global task listener's `eventTypes` filter (#3277): every
/// filter entry (bare enum or advanced) must match at least one of the
/// listener's event types (wire spelling, `all`/`creating`/…).
pub fn match_global_task_listener_event_types(
    filter: &Option<Vec<models::GlobalTaskListenerEventTypeFilterProperty>>,
    values: &[&str],
) -> bool {
    let Some(entries) = filter else {
        return true;
    };
    entries.iter().all(|entry| match entry {
        models::GlobalTaskListenerEventTypeFilterProperty::GlobalTaskListenerEventTypeEnum(e) => {
            let want = e.to_string();
            values.iter().any(|v| *v == want)
        }
        models::GlobalTaskListenerEventTypeFilterProperty::AdvancedGlobalTaskListenerEventTypeFilter(a) => {
            let mut ops = ops!(
                a,
                |e: &models::GlobalTaskListenerEventTypeEnum| e.to_string(),
                like_no_notin
            );
            if values.is_empty() {
                return ops.matches(None);
            }
            // `$neq` is an exclusion over the whole set: a listener subscribed
            // to the excluded type never matches, even when another of its
            // types differs from it. The positive operators stay existential.
            if let Some(neq) = ops.neq.take()
                && values.iter().any(|v| *v == neq)
            {
                return false;
            }
            values.iter().any(|v| ops.matches(Some(*v)))
        }
    })
}

/// Matches a `ClusterVariableKindFilterProperty` (bare enum or advanced)
/// against a kind's wire spelling (`JSON`/`SECRET_REFERENCE`).
pub fn match_cluster_variable_kind(
    filter: &Option<models::ClusterVariableKindFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::ClusterVariableKindFilterProperty::ClusterVariableKindEnum(e)) => {
            e.to_string() == value
        }
        Some(models::ClusterVariableKindFilterProperty::AdvancedClusterVariableKindFilter(a)) => {
            ops!(
                a,
                |e: &models::ClusterVariableKindEnum| e.to_string(),
                like_no_notin
            )
            .matches(Some(value))
        }
    }
}

/// A metadata scalar, borrowed from any of the generated string-or-number
/// unions (stored value, `$eq`, `$neq`, `$in` item). Comparison is type-strict:
/// the string `"30"` is not the number `30`.
#[derive(Clone, Copy, PartialEq)]
enum MetaScalar<'a> {
    Str(&'a str),
    Num(f64),
}

impl<'a> From<&'a models::ClusterVariableResultBaseMetadataValue> for MetaScalar<'a> {
    fn from(v: &'a models::ClusterVariableResultBaseMetadataValue) -> Self {
        match v {
            models::ClusterVariableResultBaseMetadataValue::String(s) => Self::Str(s),
            models::ClusterVariableResultBaseMetadataValue::F64(n) => Self::Num(*n),
        }
    }
}

impl<'a> From<&'a models::AdvancedMetadataValueFilterEq> for MetaScalar<'a> {
    fn from(v: &'a models::AdvancedMetadataValueFilterEq) -> Self {
        match v {
            models::AdvancedMetadataValueFilterEq::String(s) => Self::Str(s),
            models::AdvancedMetadataValueFilterEq::F64(n) => Self::Num(*n),
        }
    }
}

impl<'a> From<&'a models::AdvancedMetadataValueFilterNeq> for MetaScalar<'a> {
    fn from(v: &'a models::AdvancedMetadataValueFilterNeq) -> Self {
        match v {
            models::AdvancedMetadataValueFilterNeq::String(s) => Self::Str(s),
            models::AdvancedMetadataValueFilterNeq::F64(n) => Self::Num(*n),
        }
    }
}

/// Matches one metadata entry (absent = `None`) against its
/// `AdvancedMetadataValueFilter`. Absent-value semantics mirror [`Ops`]: only
/// `$exists: false` (or no value operator at all) matches a missing key. Range
/// operators match numbers only; `$like` matches strings only.
fn metadata_value_matches(
    f: &models::AdvancedMetadataValueFilter,
    value: Option<&models::ClusterVariableResultBaseMetadataValue>,
) -> bool {
    if matches!(f.dollar_exists, Some(e) if e != value.is_some()) {
        return false;
    }
    let Some(v) = value.map(MetaScalar::from) else {
        return f.dollar_eq.is_none()
            && f.dollar_neq.is_none()
            && f.dollar_gt.is_none()
            && f.dollar_gte.is_none()
            && f.dollar_lt.is_none()
            && f.dollar_lte.is_none()
            && f.dollar_in.is_none()
            && f.dollar_like.is_none();
    };
    let num = match v {
        MetaScalar::Num(n) => Some(n),
        MetaScalar::Str(_) => None,
    };
    let range = |bound: Option<f64>, ok: fn(f64, f64) -> bool| {
        bound.is_none_or(|b| num.is_some_and(|n| ok(n, b)))
    };
    f.dollar_eq
        .as_ref()
        .is_none_or(|eq| v == MetaScalar::from(eq))
        && f.dollar_neq
            .as_ref()
            .is_none_or(|neq| v != MetaScalar::from(neq))
        && range(f.dollar_gt, |n, b| n > b)
        && range(f.dollar_gte, |n, b| n >= b)
        && range(f.dollar_lt, |n, b| n < b)
        && range(f.dollar_lte, |n, b| n <= b)
        && f.dollar_in
            .as_ref()
            .is_none_or(|in_| in_.iter().any(|x| v == MetaScalar::from(x)))
        && f.dollar_like.as_deref().is_none_or(|like| match v {
            MetaScalar::Str(s) => like_matches(like, s),
            MetaScalar::Num(_) => false,
        })
}

/// Matches a cluster variable's metadata bag against a per-key filter map:
/// every filtered key must match (AND).
pub fn match_cluster_variable_metadata(
    filter: &Option<std::collections::HashMap<String, models::AdvancedMetadataValueFilter>>,
    metadata: &std::collections::HashMap<String, models::ClusterVariableResultBaseMetadataValue>,
) -> bool {
    filter
        .iter()
        .flatten()
        .all(|(key, f)| metadata_value_matches(f, metadata.get(key)))
}

/// Matches a `BasicStringFilterProperty` (bare string or basic filter — no
/// `$like`) against a value.
pub fn match_basic_string(filter: &Option<models::BasicStringFilterProperty>, value: &str) -> bool {
    match_basic_string_opt(filter, Some(value))
}

/// Matches a `BasicStringFilterProperty` against a possibly-absent value,
/// applying every operator conjunctively with [`Ops::matches`]' absence
/// semantics (`{}` matches, `$exists: false` with a value operator does not).
pub fn match_basic_string_opt(
    filter: &Option<models::BasicStringFilterProperty>,
    value: Option<&str>,
) -> bool {
    match filter {
        None => true,
        Some(models::BasicStringFilterProperty::String(s)) => value == Some(s.as_str()),
        Some(models::BasicStringFilterProperty::BasicStringFilter(a)) => {
            ops!(a, |s: &String| s.clone()).matches(value)
        }
    }
}

/// Matches a `ProcessInstanceKeyFilterProperty` against a key's decimal string.
pub fn match_process_instance_key(
    filter: &Option<models::ProcessInstanceKeyFilterProperty>,
    value: &str,
) -> bool {
    match_process_instance_key_opt(filter, Some(value))
}

/// Matches a `ProcessInstanceKeyFilterProperty` against a possibly-absent key.
/// Passing `None` (no key on the record, e.g. a top-level instance's
/// `parentProcessInstanceKey`) lets `$exists: false` match while a bare key or
/// any value operator fails — the honest semantics for an absent linkage.
pub fn match_process_instance_key_opt(
    filter: &Option<models::ProcessInstanceKeyFilterProperty>,
    value: Option<&str>,
) -> bool {
    match filter {
        None => true,
        Some(models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(k)) => {
            value == Some(k.0.as_str())
        }
        Some(models::ProcessInstanceKeyFilterProperty::AdvancedProcessInstanceKeyFilter(a)) => {
            ops!(a, |k: &models::ProcessInstanceKey| k.0.clone()).matches(value)
        }
    }
}

/// Matches a `ProcessDefinitionKeyFilterProperty` against a key's decimal string.
pub fn match_process_definition_key(
    filter: &Option<models::ProcessDefinitionKeyFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::ProcessDefinitionKeyFilterProperty::ProcessDefinitionKey(k)) => k.0 == value,
        Some(models::ProcessDefinitionKeyFilterProperty::AdvancedProcessDefinitionKeyFilter(a)) => {
            ops!(a, |k: &models::ProcessDefinitionKey| k.0.clone()).matches(Some(value))
        }
    }
}

/// Matches an `ElementInstanceKeyFilterProperty` against a key's decimal string.
pub fn match_element_instance_key(
    filter: &Option<models::ElementInstanceKeyFilterProperty>,
    value: &str,
) -> bool {
    match_element_instance_key_opt(filter, Some(value))
}

/// Matches an `ElementInstanceKeyFilterProperty` against a possibly-absent key.
/// Passing `None` (e.g. a top-level instance's `parentElementInstanceKey`) lets
/// `$exists: false` match while a bare key or value operator fails.
pub fn match_element_instance_key_opt(
    filter: &Option<models::ElementInstanceKeyFilterProperty>,
    value: Option<&str>,
) -> bool {
    match filter {
        None => true,
        Some(models::ElementInstanceKeyFilterProperty::ElementInstanceKey(k)) => {
            value == Some(k.0.as_str())
        }
        Some(models::ElementInstanceKeyFilterProperty::AdvancedElementInstanceKeyFilter(a)) => {
            ops!(a, |k: &models::ElementInstanceKey| k.0.clone()).matches(value)
        }
    }
}

/// Matches a `ProcessDefinitionIdFilterProperty` (bare string or advanced
/// `$eq`/`$neq`/`$exists`/`$in`/`$notIn`/`$like`) against a possibly-absent
/// process definition id. Passing `None` models a record without the id: value
/// operators then exclude the row (honest, not silently ignored) while
/// `$exists: false` still matches — the [`match_string_opt`] convention.
pub fn match_process_definition_id(
    filter: &Option<models::ProcessDefinitionIdFilterProperty>,
    value: Option<&str>,
) -> bool {
    match filter {
        None => true,
        Some(models::ProcessDefinitionIdFilterProperty::String(s)) => value == Some(s.as_str()),
        Some(models::ProcessDefinitionIdFilterProperty::AdvancedProcessDefinitionIdFilter(a)) => {
            Ops {
                eq: a.dollar_eq.clone(),
                neq: a.dollar_neq.clone(),
                exists: a.dollar_exists,
                in_: a
                    .dollar_in
                    .as_ref()
                    .map(|v| v.iter().map(|id| id.0.clone()).collect()),
                not_in: a
                    .dollar_not_in
                    .as_ref()
                    .map(|v| v.iter().map(|id| id.0.clone()).collect()),
                like: a.dollar_like.clone(),
            }
            .matches(value)
        }
    }
}

/// Matches an `AgentInstanceKeyFilterProperty` against a key's decimal string.
pub fn match_agent_instance_key(
    filter: &Option<models::AgentInstanceKeyFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::AgentInstanceKeyFilterProperty::AgentInstanceKey(k)) => k.0 == value,
        Some(models::AgentInstanceKeyFilterProperty::AdvancedAgentInstanceKeyFilter(a)) => {
            ops!(a, |k: &models::AgentInstanceKey| k.0.clone()).matches(Some(value))
        }
    }
}

pub fn match_agent_definition_key(
    filter: &Option<models::AgentDefinitionKeyFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::AgentDefinitionKeyFilterProperty::AgentDefinitionKey(key)) => key.0 == value,
        Some(models::AgentDefinitionKeyFilterProperty::AdvancedAgentDefinitionKeyFilter(
            filter,
        )) => ops!(filter, |key: &models::AgentDefinitionKey| key.0.clone()).matches(Some(value)),
    }
}

pub fn match_agent_history_item_key(
    filter: &Option<models::AgentHistoryItemKeyFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::AgentHistoryItemKeyFilterProperty::AgentHistoryItemKey(key)) => key.0 == value,
        Some(models::AgentHistoryItemKeyFilterProperty::AdvancedAgentHistoryItemKeyFilter(
            filter,
        )) => ops!(filter, |key: &models::AgentHistoryItemKey| key.0.clone()).matches(Some(value)),
    }
}

/// Matches an `AgentInstanceStatusFilterProperty` (exact enum or advanced
/// `$eq`/`$neq`/`$exists`/`$in`/`$like`) against a status's wire spelling
/// (`INITIALIZING`, `IDLE`, …).
pub fn match_agent_instance_status(
    filter: &Option<models::AgentInstanceStatusFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::AgentInstanceStatusFilterProperty::AgentInstanceStatusEnum(e)) => {
            e.to_string() == value
        }
        Some(models::AgentInstanceStatusFilterProperty::AdvancedAgentInstanceStatusFilter(a)) => {
            ops!(
                a,
                |e: &models::AgentInstanceStatusEnum| e.to_string(),
                like_no_notin
            )
            .matches(Some(value))
        }
    }
}

/// Matches a `ResourceKeyFilterProperty` against a key's decimal string.
pub fn match_resource_key(filter: &Option<models::ResourceKeyFilterProperty>, value: &str) -> bool {
    match filter {
        None => true,
        Some(models::ResourceKeyFilterProperty::ResourceKey(k)) => k.0 == value,
        Some(models::ResourceKeyFilterProperty::AdvancedResourceKeyFilter(a)) => {
            ops!(a, |k: &models::ResourceKey| k.0.clone()).matches(Some(value))
        }
    }
}

/// Matches a `JobKeyFilterProperty` against a key's decimal string.
pub fn match_job_key(filter: &Option<models::JobKeyFilterProperty>, value: &str) -> bool {
    match_job_key_opt(filter, Some(value))
}

/// Matches a `JobKeyFilterProperty` against a possibly-absent job key. Passing
/// `None` (no job key on the record) lets advanced `$exists: false` filters
/// match, and makes any value-based operator (including a bare key) fail —
/// unlike coercing absence to an empty string, which spuriously satisfies
/// `$exists: true`.
pub fn match_job_key_opt(
    filter: &Option<models::JobKeyFilterProperty>,
    value: Option<&str>,
) -> bool {
    match filter {
        None => true,
        Some(models::JobKeyFilterProperty::JobKey(k)) => value == Some(k.0.as_str()),
        Some(models::JobKeyFilterProperty::AdvancedJobKeyFilter(a)) => {
            ops!(a, |k: &models::JobKey| k.0.clone()).matches(value)
        }
    }
}

/// Matches a `VariableKeyFilterProperty` against a key's decimal string.
pub fn match_variable_key(filter: &Option<models::VariableKeyFilterProperty>, value: &str) -> bool {
    match filter {
        None => true,
        Some(models::VariableKeyFilterProperty::VariableKey(k)) => k.0 == value,
        Some(models::VariableKeyFilterProperty::AdvancedVariableKeyFilter(a)) => {
            ops!(a, |k: &models::VariableKey| k.0.clone()).matches(Some(value))
        }
    }
}

/// Matches a `MessageSubscriptionKeyFilterProperty` against a key's decimal string.
pub fn match_message_subscription_key(
    filter: &Option<models::MessageSubscriptionKeyFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::MessageSubscriptionKeyFilterProperty::MessageSubscriptionKey(k)) => {
            k.0 == value
        }
        Some(
            models::MessageSubscriptionKeyFilterProperty::AdvancedMessageSubscriptionKeyFilter(a),
        ) => ops!(a, |k: &models::MessageSubscriptionKey| k.0.clone()).matches(Some(value)),
    }
}

/// Matches a `MessageSubscriptionStateFilterProperty` against a state's wire spelling.
pub fn match_message_subscription_state(
    filter: &Option<models::MessageSubscriptionStateFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::MessageSubscriptionStateFilterProperty::MessageSubscriptionStateEnum(e)) => {
            e.to_string() == value
        }
        Some(
            models::MessageSubscriptionStateFilterProperty::AdvancedMessageSubscriptionStateFilter(
                a,
            ),
        ) => ops!(
            a,
            |e: &models::MessageSubscriptionStateEnum| e.to_string(),
            like_no_notin
        )
        .matches(Some(value)),
    }
}

/// Matches a `MessageSubscriptionTypeFilterProperty` against a type's wire spelling.
pub fn match_message_subscription_type(
    filter: &Option<models::MessageSubscriptionTypeFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::MessageSubscriptionTypeFilterProperty::MessageSubscriptionTypeEnum(e)) => {
            e.to_string() == value
        }
        Some(
            models::MessageSubscriptionTypeFilterProperty::AdvancedMessageSubscriptionTypeFilter(a),
        ) => ops!(
            a,
            |e: &models::MessageSubscriptionTypeEnum| e.to_string(),
            like_no_notin
        )
        .matches(Some(value)),
    }
}

/// Matches a `ScopeKeyFilterProperty` against a key's decimal string.
pub fn match_scope_key(filter: &Option<models::ScopeKeyFilterProperty>, value: &str) -> bool {
    match filter {
        None => true,
        Some(models::ScopeKeyFilterProperty::ScopeKey(k)) => k.0 == value,
        Some(models::ScopeKeyFilterProperty::AdvancedScopeKeyFilter(a)) => {
            ops!(a, |k: &models::ScopeKey| k.0.clone()).matches(Some(value))
        }
    }
}

/// Matches an `IncidentStateFilterProperty` against a state's wire spelling.
pub fn match_incident_state(
    filter: &Option<models::IncidentStateFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::IncidentStateFilterProperty::IncidentStateEnum(e)) => e.to_string() == value,
        Some(models::IncidentStateFilterProperty::AdvancedIncidentStateFilter(a)) => {
            ops!(a, |e: &models::IncidentStateEnum| e.to_string(), like).matches(Some(value))
        }
    }
}

/// Matches an `IncidentErrorTypeFilterProperty` against an error type's wire
/// spelling.
pub fn match_incident_error_type(
    filter: &Option<models::IncidentErrorTypeFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::IncidentErrorTypeFilterProperty::IncidentErrorTypeEnum(e)) => {
            e.to_string() == value
        }
        Some(models::IncidentErrorTypeFilterProperty::AdvancedIncidentErrorTypeFilter(a)) => {
            ops!(a, |e: &models::IncidentErrorTypeEnum| e.to_string(), like).matches(Some(value))
        }
    }
}

/// Matches a `DecisionDefinitionKeyFilterProperty` against a key's decimal
/// string. Shared by the decision-instance search's `decisionDefinitionKey` and
/// `rootDecisionDefinitionKey` filters.
pub fn match_decision_definition_key(
    filter: &Option<models::DecisionDefinitionKeyFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::DecisionDefinitionKeyFilterProperty::DecisionDefinitionKey(k)) => k.0 == value,
        Some(models::DecisionDefinitionKeyFilterProperty::AdvancedDecisionDefinitionKeyFilter(
            a,
        )) => ops!(a, |k: &models::DecisionDefinitionKey| k.0.clone()).matches(Some(value)),
    }
}

/// Matches a `DecisionRequirementsKeyFilterProperty` against a key's decimal
/// string.
pub fn match_decision_requirements_key(
    filter: &Option<models::DecisionRequirementsKeyFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::DecisionRequirementsKeyFilterProperty::DecisionRequirementsKey(k)) => {
            k.0 == value
        }
        Some(
            models::DecisionRequirementsKeyFilterProperty::AdvancedDecisionRequirementsKeyFilter(a),
        ) => ops!(a, |k: &models::DecisionRequirementsKey| k.0.clone()).matches(Some(value)),
    }
}

/// Matches a `DecisionInstanceStateFilterProperty` against a state's wire
/// spelling (`EVALUATED` / `FAILED`).
pub fn match_decision_instance_state(
    filter: &Option<models::DecisionInstanceStateFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::DecisionInstanceStateFilterProperty::DecisionInstanceStateEnum(e)) => {
            e.to_string() == value
        }
        Some(models::DecisionInstanceStateFilterProperty::AdvancedDecisionInstanceStateFilter(
            a,
        )) => ops!(
            a,
            |e: &models::DecisionInstanceStateEnum| e.to_string(),
            like
        )
        .matches(Some(value)),
    }
}

/// Matches a `DecisionEvaluationInstanceKeyFilterProperty` against a decision
/// instance's `<key>-<idx>` id. The advanced filter mixes a `String` `$eq`/`$neq`
/// with newtype `$in`/`$notIn`, so its [`Ops`] is assembled by hand.
pub fn match_decision_evaluation_instance_key(
    filter: &Option<models::DecisionEvaluationInstanceKeyFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::DecisionEvaluationInstanceKeyFilterProperty::String(s)) => s == value,
        Some(
            models::DecisionEvaluationInstanceKeyFilterProperty::AdvancedDecisionEvaluationInstanceKeyFilter(a),
        ) => Ops {
            eq: a.dollar_eq.clone(),
            neq: a.dollar_neq.clone(),
            exists: a.dollar_exists,
            in_: a
                .dollar_in
                .as_ref()
                .map(|v| v.iter().map(|k| k.0.clone()).collect()),
            not_in: a
                .dollar_not_in
                .as_ref()
                .map(|v| v.iter().map(|k| k.0.clone()).collect()),
            like: None,
        }
        .matches(Some(value)),
    }
}

/// Matches a `ProcessInstanceStateFilterProperty` against a state's wire
/// spelling.
pub fn match_process_instance_state(
    filter: &Option<models::ProcessInstanceStateFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::ProcessInstanceStateFilterProperty::ProcessInstanceStateEnum(e)) => {
            e.to_string() == value
        }
        Some(models::ProcessInstanceStateFilterProperty::AdvancedProcessInstanceStateFilter(a)) => {
            ops!(
                a,
                |e: &models::ProcessInstanceStateEnum| e.to_string(),
                like_no_notin
            )
            .matches(Some(value))
        }
    }
}

/// Matches a `JobStateFilterProperty` against a job state's wire spelling.
pub fn match_job_state(filter: &Option<models::JobStateFilterProperty>, value: &str) -> bool {
    match filter {
        None => true,
        Some(models::JobStateFilterProperty::JobStateEnum(e)) => e.to_string() == value,
        Some(models::JobStateFilterProperty::AdvancedJobStateFilter(a)) => {
            ops!(a, |e: &models::JobStateEnum| e.to_string(), like_no_notin).matches(Some(value))
        }
    }
}

/// Matches a `UserTaskStateFilterProperty` against a user-task state's wire
/// spelling.
pub fn match_user_task_state(
    filter: &Option<models::UserTaskStateFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::UserTaskStateFilterProperty::UserTaskStateEnum(e)) => e.to_string() == value,
        Some(models::UserTaskStateFilterProperty::AdvancedUserTaskStateFilter(a)) => ops!(
            a,
            |e: &models::UserTaskStateEnum| e.to_string(),
            like_no_notin
        )
        .matches(Some(value)),
    }
}

/// Matches a `BatchOperationStateFilterProperty` against a batch operation
/// state's wire spelling (`ACTIVE`, `SUSPENDED`, `CANCELED`, …).
pub fn match_batch_operation_state(
    filter: &Option<models::BatchOperationStateFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::BatchOperationStateFilterProperty::BatchOperationStateEnum(e)) => {
            e.to_string() == value
        }
        Some(models::BatchOperationStateFilterProperty::AdvancedBatchOperationStateFilter(a)) => {
            ops!(
                a,
                |e: &models::BatchOperationStateEnum| e.to_string(),
                like_no_notin
            )
            .matches(Some(value))
        }
    }
}

/// Matches a `BatchOperationTypeFilterProperty` against a batch operation type's
/// wire spelling (`CANCEL_PROCESS_INSTANCE`, `RESOLVE_INCIDENT`, …).
pub fn match_batch_operation_type(
    filter: &Option<models::BatchOperationTypeFilterProperty>,
    value: &str,
) -> bool {
    match_batch_operation_type_opt(filter, Some(value))
}

/// [`match_batch_operation_type`] over a possibly-absent value, with
/// [`Ops::matches`]' conjunctive absence semantics.
pub fn match_batch_operation_type_opt(
    filter: &Option<models::BatchOperationTypeFilterProperty>,
    value: Option<&str>,
) -> bool {
    match filter {
        None => true,
        Some(models::BatchOperationTypeFilterProperty::BatchOperationTypeEnum(e)) => {
            value == Some(e.to_string().as_str())
        }
        Some(models::BatchOperationTypeFilterProperty::AdvancedBatchOperationTypeFilter(a)) => {
            ops!(
                a,
                |e: &models::BatchOperationTypeEnum| e.to_string(),
                like_no_notin
            )
            .matches(value)
        }
    }
}

/// Matches a `BatchOperationItemStateFilterProperty` against a batch-operation
/// item state's wire spelling (`ACTIVE`, `COMPLETED`, `FAILED`, `CANCELED`).
pub fn match_batch_operation_item_state(
    filter: &Option<models::BatchOperationItemStateFilterProperty>,
    value: &str,
) -> bool {
    match filter {
        None => true,
        Some(models::BatchOperationItemStateFilterProperty::BatchOperationItemStateEnum(e)) => {
            e.to_string() == value
        }
        Some(
            models::BatchOperationItemStateFilterProperty::AdvancedBatchOperationItemStateFilter(a),
        ) => ops!(
            a,
            |e: &models::BatchOperationItemStateEnum| e.to_string(),
            like_no_notin
        )
        .matches(Some(value)),
    }
}

// --- Equality pushdown (#1886) ---------------------------------------------
//
// The candidate values an equality-style filter admits, derived from the SAME
// `ops!` normalisation the matchers above use (no second interpretation of the
// filter shape). `None` = the filter does not pin the field to a finite value
// set (absent, or only `$neq`/`$like`/`$exists`/… operators); `Some(set)` =
// every matching value is in `set`. A store may use this to narrow its scan to
// a superset of the true result; the matcher is still applied afterwards.

impl Ops {
    /// The finite value set this filter pins the field to, if any: `$eq` (a
    /// single value) or `$in`. When both are present every match equals `$eq`,
    /// so `$eq` alone is a valid (tighter) superset.
    pub fn equality_candidates(&self) -> Option<Vec<String>> {
        match (&self.eq, &self.in_) {
            (Some(eq), _) => Some(vec![eq.clone()]),
            (None, Some(in_)) => Some(in_.clone()),
            (None, None) => None,
        }
    }
}

/// Equality candidates for a `StringFilterProperty` (see [`Ops::equality_candidates`]).
pub fn string_candidates(filter: &Option<models::StringFilterProperty>) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::StringFilterProperty::String(s) => Some(vec![s.clone()]),
        models::StringFilterProperty::AdvancedStringFilter(a) => {
            ops!(a, |s: &String| s.clone(), like).equality_candidates()
        }
    }
}

/// Equality candidates for a `ProcessInstanceKeyFilterProperty`.
pub fn process_instance_key_candidates(
    filter: &Option<models::ProcessInstanceKeyFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(k) => Some(vec![k.0.clone()]),
        models::ProcessInstanceKeyFilterProperty::AdvancedProcessInstanceKeyFilter(a) => {
            ops!(a, |k: &models::ProcessInstanceKey| k.0.clone()).equality_candidates()
        }
    }
}

/// Equality candidates for an `AgentInstanceKeyFilterProperty` (#3398).
pub fn agent_instance_key_candidates(
    filter: &Option<models::AgentInstanceKeyFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::AgentInstanceKeyFilterProperty::AgentInstanceKey(k) => Some(vec![k.0.clone()]),
        models::AgentInstanceKeyFilterProperty::AdvancedAgentInstanceKeyFilter(a) => {
            ops!(a, |k: &models::AgentInstanceKey| k.0.clone()).equality_candidates()
        }
    }
}

/// Equality candidates for an `AgentDefinitionKeyFilterProperty` (#3398).
pub fn agent_definition_key_candidates(
    filter: &Option<models::AgentDefinitionKeyFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::AgentDefinitionKeyFilterProperty::AgentDefinitionKey(k) => Some(vec![k.0.clone()]),
        models::AgentDefinitionKeyFilterProperty::AdvancedAgentDefinitionKeyFilter(a) => {
            ops!(a, |k: &models::AgentDefinitionKey| k.0.clone()).equality_candidates()
        }
    }
}

/// Equality candidates (wire spellings) for an
/// `AgentInstanceStatusFilterProperty` (#3398).
pub fn agent_instance_status_candidates(
    filter: &Option<models::AgentInstanceStatusFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::AgentInstanceStatusFilterProperty::AgentInstanceStatusEnum(e) => {
            Some(vec![e.to_string()])
        }
        models::AgentInstanceStatusFilterProperty::AdvancedAgentInstanceStatusFilter(a) => ops!(
            a,
            |e: &models::AgentInstanceStatusEnum| e.to_string(),
            like_no_notin
        )
        .equality_candidates(),
    }
}

/// Equality candidates (wire spellings) for a
/// `ProcessInstanceStateFilterProperty` (#3103).
pub fn process_instance_state_candidates(
    filter: &Option<models::ProcessInstanceStateFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::ProcessInstanceStateFilterProperty::ProcessInstanceStateEnum(e) => {
            Some(vec![e.to_string()])
        }
        models::ProcessInstanceStateFilterProperty::AdvancedProcessInstanceStateFilter(a) => ops!(
            a,
            |e: &models::ProcessInstanceStateEnum| e.to_string(),
            like_no_notin
        )
        .equality_candidates(),
    }
}

/// Equality candidates for a `ScopeKeyFilterProperty`.
pub fn scope_key_candidates(
    filter: &Option<models::ScopeKeyFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::ScopeKeyFilterProperty::ScopeKey(k) => Some(vec![k.0.clone()]),
        models::ScopeKeyFilterProperty::AdvancedScopeKeyFilter(a) => {
            ops!(a, |k: &models::ScopeKey| k.0.clone()).equality_candidates()
        }
    }
}

/// Equality candidates for a `VariableKeyFilterProperty`.
pub fn variable_key_candidates(
    filter: &Option<models::VariableKeyFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::VariableKeyFilterProperty::VariableKey(k) => Some(vec![k.0.clone()]),
        models::VariableKeyFilterProperty::AdvancedVariableKeyFilter(a) => {
            ops!(a, |k: &models::VariableKey| k.0.clone()).equality_candidates()
        }
    }
}

/// Equality candidates for a `BasicStringFilterProperty` (e.g. `incidentKey`).
pub fn basic_string_candidates(
    filter: &Option<models::BasicStringFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::BasicStringFilterProperty::String(s) => Some(vec![s.clone()]),
        models::BasicStringFilterProperty::BasicStringFilter(a) => {
            ops!(a, |s: &String| s.clone()).equality_candidates()
        }
    }
}

/// Equality candidates for a `ProcessDefinitionKeyFilterProperty`.
pub fn process_definition_key_candidates(
    filter: &Option<models::ProcessDefinitionKeyFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::ProcessDefinitionKeyFilterProperty::ProcessDefinitionKey(k) => {
            Some(vec![k.0.clone()])
        }
        models::ProcessDefinitionKeyFilterProperty::AdvancedProcessDefinitionKeyFilter(a) => {
            ops!(a, |k: &models::ProcessDefinitionKey| k.0.clone()).equality_candidates()
        }
    }
}

/// Equality candidates for an `ElementInstanceKeyFilterProperty`.
pub fn element_instance_key_candidates(
    filter: &Option<models::ElementInstanceKeyFilterProperty>,
) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::ElementInstanceKeyFilterProperty::ElementInstanceKey(k) => Some(vec![k.0.clone()]),
        models::ElementInstanceKeyFilterProperty::AdvancedElementInstanceKeyFilter(a) => {
            ops!(a, |k: &models::ElementInstanceKey| k.0.clone()).equality_candidates()
        }
    }
}

/// Equality candidates for a `JobKeyFilterProperty`.
pub fn job_key_candidates(filter: &Option<models::JobKeyFilterProperty>) -> Option<Vec<String>> {
    match filter.as_ref()? {
        models::JobKeyFilterProperty::JobKey(k) => Some(vec![k.0.clone()]),
        models::JobKeyFilterProperty::AdvancedJobKeyFilter(a) => {
            ops!(a, |k: &models::JobKey| k.0.clone()).equality_candidates()
        }
    }
}

/// Converts decimal-string key candidates to numeric keys for an indexed
/// lookup. The matchers compare a key's canonical decimal string, so a
/// candidate that is not a valid `u64` can match no row and is dropped (an
/// all-invalid set yields `Some(vec![])`, i.e. no match).
pub fn key_candidates(candidates: Option<Vec<String>>) -> Option<Vec<u64>> {
    candidates.map(|c| c.iter().filter_map(|s| s.parse().ok()).collect())
}

/// One normalised sort instruction: the field name and whether it is descending.
#[derive(Debug, Clone)]
pub struct SortKey {
    pub field: String,
    pub descending: bool,
}

/// Normalises the generated sort requests (field + optional ASC/DESC) into a
/// flat list. `extract` pulls `(field, order)` from each request so this works
/// for every endpoint's sort-request type.
pub fn sort_keys<S>(
    sort: Option<&Vec<S>>,
    extract: impl Fn(&S) -> (String, Option<models::SortOrderEnum>),
) -> Vec<SortKey> {
    sort.map(|reqs| {
        reqs.iter()
            .map(|r| {
                let (field, order) = extract(r);
                SortKey {
                    field,
                    descending: matches!(order, Some(models::SortOrderEnum::Desc)),
                }
            })
            .collect()
    })
    .unwrap_or_default()
}

/// A value to sort by: numeric keys sort numerically, everything else
/// lexicographically. Numbers always sort before strings (they never mix in
/// practice).
/// A projected sort value. Ordering (ascending): [`SortVal::Null`] (an absent
/// value) first, then numbers, then strings. `Num` is `i128` so every `u64`
/// entity key (the full key space, incl. keys above `i64::MAX`) and every `i64`
/// timestamp — pre-epoch included — orders numerically without wrapping, and
/// absence never collides with a real value (#1298).
#[derive(PartialEq, Eq, Debug, Clone)]
pub enum SortVal {
    Null,
    Num(i128),
    Str(String),
    /// An absent value that sorts after every present one in BOTH directions
    /// (#4663), where the API contract asks for that. Compare with
    /// [`SortVal::cmp_directed`], never by reversing [`Ord`].
    Last,
}

impl SortVal {
    /// The order of two rows' values under a sort direction: the one place a
    /// descending sort reverses the ascending order.
    pub fn cmp_directed(&self, other: &Self, descending: bool) -> std::cmp::Ordering {
        let ord = self.cmp(other);
        if descending && *self != SortVal::Last && *other != SortVal::Last {
            ord.reverse()
        } else {
            ord
        }
    }

    fn rank(&self) -> u8 {
        match self {
            SortVal::Null => 0,
            SortVal::Num(_) => 1,
            SortVal::Str(_) => 2,
            SortVal::Last => 3,
        }
    }
}

impl PartialOrd for SortVal {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SortVal {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (SortVal::Num(a), SortVal::Num(b)) => a.cmp(b),
            (SortVal::Str(a), SortVal::Str(b)) => a.cmp(b),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

/// Sort value for a string-typed entity key (decimal `u64` rendered as a
/// string): numeric over the full `u64` range when it parses, so keys order
/// numerically rather than lexicographically; an empty key is absent
/// ([`SortVal::Null`]); any other string sorts after every number.
pub fn key_sort_val(key: &str) -> SortVal {
    if key.is_empty() {
        return SortVal::Null;
    }
    key.parse::<u64>().map_or_else(
        |_| SortVal::Str(key.to_string()),
        |k| SortVal::Num(i128::from(k)),
    )
}

/// Sort value for an optional timestamp/number/key: absent is
/// [`SortVal::Null`] (before every present value ascending, including negative
/// / pre-epoch values).
pub fn opt_num_sort_val<T: Into<i128>>(v: Option<T>) -> SortVal {
    v.map_or(SortVal::Null, |n| SortVal::Num(n.into()))
}

/// Sort value for an optional string: absent is [`SortVal::Null`] (before
/// every present string ascending, including the empty string).
pub fn opt_str_sort_val(v: Option<&str>) -> SortVal {
    v.map_or(SortVal::Null, |s| SortVal::Str(s.to_string()))
}

/// How a search sorts by one field: the type of its values, declared together
/// with the projection of a row, so neither can drift from the other. The type
/// is known without a row, also for a column no row has a value for (#4772).
pub enum SortField<R: ?Sized> {
    /// A number (key, timestamp, count) every row has.
    Num(fn(&R) -> i128),
    /// A number that sorts as [`SortVal::Null`] when absent.
    OptNum(fn(&R) -> Option<i128>),
    /// A number that sorts as [`SortVal::Last`] when absent.
    NumOrLast(fn(&R) -> Option<i128>),
    /// A text every row has.
    Text(fn(&R) -> String),
    /// A text that sorts as [`SortVal::Null`] when absent.
    OptText(fn(&R) -> Option<&str>),
    /// An entity key stored as text (see [`key_sort_val`]).
    Key(fn(&R) -> &str),
}

impl<R: ?Sized> SortField<R> {
    /// The row's sort value.
    pub fn value(&self, row: &R) -> SortVal {
        match self {
            Self::Num(f) => SortVal::Num(f(row)),
            Self::OptNum(f) => opt_num_sort_val(f(row)),
            Self::NumOrLast(f) => f(row).map_or(SortVal::Last, SortVal::Num),
            Self::Text(f) => SortVal::Str(f(row)),
            Self::OptText(f) => opt_str_sort_val(f(row)),
            Self::Key(f) => key_sort_val(f(row)),
        }
    }

    /// Whether a cursor may pin `pin` for this field: a value of its type, or
    /// the absence it projects. A key is a number: one that is not is placed
    /// by its row, as is any value that does not fit.
    fn admits(&self, pin: &SortVal) -> bool {
        matches!(
            (self, pin),
            (
                Self::Num(_) | Self::OptNum(_) | Self::NumOrLast(_) | Self::Key(_),
                SortVal::Num(_)
            ) | (Self::Text(_) | Self::OptText(_), SortVal::Str(_))
                | (
                    Self::OptNum(_) | Self::OptText(_) | Self::Key(_),
                    SortVal::Null
                )
                | (Self::NumOrLast(_), SortVal::Last)
        )
    }
}

/// Stably sorts `items` by the given sort keys, breaking ties by entity key so
/// the order is fully deterministic (and stable for cursor paging). `project`
/// returns the [`SortVal`] for a given `(item, field)`; `key` returns the
/// entity key used as the final tiebreaker.
pub fn sort_items<T, K: Ord>(
    items: &mut [T],
    keys: &[SortKey],
    project: impl Fn(&T, &str) -> SortVal,
    key: impl Fn(&T) -> K,
) {
    items.sort_by(|a, b| {
        for sk in keys {
            let ord = project(a, &sk.field).cmp_directed(&project(b, &sk.field), sk.descending);
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        key(a).cmp(&key(b))
    });
}

/// A page of results plus the response envelope describing it.
pub struct Page<T> {
    pub items: Vec<T>,
    pub response: models::SearchQueryPageResponse,
}

/// An entity key usable as an opaque page cursor: it must round-trip through a
/// spec-conformant base64 string (no padding, length a multiple of four) and
/// support equality so a forward/backward cursor can locate its resume point.
/// Implemented for a single `u64` entity key and for a composite `(u64, u64)`
/// key (used where no single column is unique, e.g. correlated message
/// subscriptions keyed by `(message_key, subscription_key)`).
pub trait CursorKey: Copy + Eq {
    /// How many `u64` words the key has.
    const WORDS: usize;
    /// The key's words, [`Self::WORDS`] of them.
    fn words(self) -> Vec<u64>;
    /// The key of exactly [`Self::WORDS`] words.
    fn from_words(words: &[u64]) -> Option<Self>;
    /// The key-only cursor: no sort value is pinned.
    fn encode(self) -> String;
    /// The key of a cursor of any shape a search over this key issues
    /// (key-only or [`PinnedCursor`]).
    fn decode(cursor: &str) -> Option<Self> {
        PinnedCursor::<Self>::decode(cursor).map(|c| c.key)
    }
    /// The key of a decoded key-only cursor's bytes.
    fn from_key_only(bytes: &[u8]) -> Option<Self>;
}

impl CursorKey for u64 {
    const WORDS: usize = 1;
    fn words(self) -> Vec<u64> {
        vec![self]
    }
    fn from_words(words: &[u64]) -> Option<Self> {
        match words {
            [k] => Some(*k),
            _ => None,
        }
    }
    fn encode(self) -> String {
        encode_cursor(self)
    }
    fn from_key_only(bytes: &[u8]) -> Option<Self> {
        match bytes {
            [_, key @ ..] => key.try_into().ok().map(u64::from_be_bytes),
            [] => None,
        }
    }
}

impl CursorKey for (u64, u64) {
    const WORDS: usize = 2;
    fn words(self) -> Vec<u64> {
        vec![self.0, self.1]
    }
    fn from_words(words: &[u64]) -> Option<Self> {
        match words {
            [a, b] => Some((*a, *b)),
            _ => None,
        }
    }
    /// Eighteen big-endian bytes — two leading zero bytes then the two `u64`s,
    /// contiguously — in standard base64 without padding. Eighteen is a multiple
    /// of three, so the result is exactly 24 characters with no `=` padding, a
    /// clean multiple of four that satisfies the spec's cursor charset. The two
    /// fixed leading zero bytes are validated on decode so there is exactly one
    /// canonical encoding per key.
    fn encode(self) -> String {
        let mut bytes = [0u8; 18];
        bytes[2..10].copy_from_slice(&self.0.to_be_bytes());
        bytes[10..18].copy_from_slice(&self.1.to_be_bytes());
        base64_encode(&bytes)
    }
    fn from_key_only(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != 18 || bytes[0] != 0 || bytes[1] != 0 {
            return None;
        }
        let mut a = [0u8; 8];
        let mut b = [0u8; 8];
        a.copy_from_slice(&bytes[2..10]);
        b.copy_from_slice(&bytes[10..18]);
        Some((u64::from_be_bytes(a), u64::from_be_bytes(b)))
    }
}

/// [`paginate`] for a list sorted ascending by its (unique) entity key alone.
/// Because key order is the sort order, a forward cursor resumes at the first
/// key strictly greater than the cursor even when the cursor's own row has
/// since disappeared — [`paginate`] cannot (its sort is arbitrary) and would
/// restart at the first row, repeating earlier pages. `totalItems` stays the
/// full count.
pub fn paginate_key_ordered<T, K: CursorKey + Ord>(
    sorted: Vec<(K, T)>,
    page: Option<&models::SearchQueryPageRequest>,
) -> Result<Page<T>, InvalidCursor> {
    if let Some(models::SearchQueryPageRequest::CursorForwardPagination(p)) = page
        && let Some(after) = decode_page_cursor("after", p.after.as_deref(), K::decode)?
    {
        let total = sorted.len() as i64;
        let skip = sorted.partition_point(|(k, _)| *k <= after);
        let rest: Vec<(K, T)> = sorted.into_iter().skip(skip).collect();
        let fresh = models::CursorForwardPagination {
            after: None,
            ..p.clone()
        };
        let mut out = paginate(
            rest,
            Some(&models::SearchQueryPageRequest::CursorForwardPagination(
                fresh,
            )),
        )?;
        out.response.total_items = total;
        return Ok(out);
    }
    paginate(sorted, page)
}

/// A page request whose `after` / `before` cursor is not a cursor this search
/// issued: undecodable, or of another search's cursor shape. Always a client
/// error (HTTP 400): a search never treats an invalid cursor as the first page
/// or as an empty page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidCursor {
    /// The page-request field holding the cursor (`after` or `before`).
    pub field: &'static str,
}

impl InvalidCursor {
    /// The client-facing validation message.
    pub fn detail(&self) -> String {
        format!(
            "page.{} is not a valid cursor for this search; pass a startCursor or endCursor \
             returned by the same search",
            self.field
        )
    }
}

impl std::fmt::Display for InvalidCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail())
    }
}

impl std::error::Error for InvalidCursor {}

/// The single cursor-decoding gate of every pagination helper: an absent
/// cursor is `None`; a present one decodes or fails closed.
pub fn decode_page_cursor<C>(
    field: &'static str,
    raw: Option<&str>,
    decode: impl Fn(&str) -> Option<C>,
) -> Result<Option<C>, InvalidCursor> {
    match raw {
        None => Ok(None),
        Some(c) => decode(c).map(Some).ok_or(InvalidCursor { field }),
    }
}

/// Which rows of a sorted list a page request reads, as [`paginate`] reads
/// them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageWindow<K> {
    /// The rows after the cursor row (`None`: from the first row).
    After(Option<K>),
    /// The rows immediately before the cursor row, in list order.
    Before(K),
    /// The rows from this position on (limit, offset or absent paging).
    Offset(usize),
}

/// The window and page size of a page request: the single reading of a
/// request's paging, shared by [`paginate`] and the query layers that
/// serve the same pages (#4364). A backward request without a cursor reads
/// from the first row; an undecodable cursor is an [`InvalidCursor`].
pub fn page_window<K: CursorKey>(
    page: Option<&models::SearchQueryPageRequest>,
) -> Result<(PageWindow<K>, usize), InvalidCursor> {
    Ok(match page {
        Some(models::SearchQueryPageRequest::CursorForwardPagination(p)) => {
            let after = decode_page_cursor("after", p.after.as_deref(), K::decode)?;
            (PageWindow::After(after), clamp_page_limit(p.limit))
        }
        Some(models::SearchQueryPageRequest::CursorBackwardPagination(p)) => {
            let before = decode_page_cursor("before", p.before.as_deref(), K::decode)?;
            let window = before.map_or(PageWindow::After(None), PageWindow::Before);
            (window, clamp_page_limit(p.limit))
        }
        _ => match positional_window(page) {
            Some((start, limit)) => (PageWindow::Offset(start), limit),
            None => (PageWindow::Offset(0), DEFAULT_PAGE_LIMIT),
        },
    })
}

/// Applies pagination (limit + offset/forward-cursor/backward-cursor) to an
/// already-sorted `sorted` list of `(entity key, item)` pairs. Cursors are
/// opaque encodings of the entity key (see [`CursorKey`]); because the sort
/// always ends in an entity-key tiebreaker, resuming from a key is unambiguous —
/// so the key MUST be unique per row (use a composite `(u64, u64)` key where no
/// single column is).
///
/// Only for a search whose every sort field is immutable: a key-only cursor
/// resumes at the boundary row's *current* position, so a sort value that
/// changes between pages skips or repeats rows. Every other search uses
/// [`paginate_pinned`] (#4718; the server's
/// `plain_paginate_is_only_for_immutable_sorts` guard enforces it).
pub fn paginate<T, K: CursorKey>(
    sorted: Vec<(K, T)>,
    page: Option<&models::SearchQueryPageRequest>,
) -> Result<Page<T>, InvalidCursor> {
    let total = sorted.len() as i64;
    let (window, limit) = page_window::<K>(page)?;
    let window: Vec<(K, T)> = match window {
        // A well-formed cursor whose row is gone cannot be resumed from in
        // an arbitrary sort order; it is rejected, never restarted at the
        // first page.
        PageWindow::After(after) => {
            let start = match after {
                None => 0,
                Some(k) => match sorted.iter().position(|(key, _)| *key == k) {
                    Some(i) => i + 1,
                    None => return Err(InvalidCursor { field: "after" }),
                },
            };
            sorted.into_iter().skip(start).take(limit).collect()
        }
        // Backward paging: take the `limit` items immediately preceding the
        // cursor (keeping ascending order within the page).
        PageWindow::Before(before_key) => {
            let Some(end) = sorted.iter().position(|(key, _)| *key == before_key) else {
                return Err(InvalidCursor { field: "before" });
            };
            let begin = end.saturating_sub(limit);
            sorted.into_iter().take(end).skip(begin).collect()
        }
        PageWindow::Offset(start) => sorted.into_iter().skip(start).take(limit).collect(),
    };

    let response = page_response(
        total,
        window.first().map(|(k, _)| *k),
        window.last().map(|(k, _)| *k),
    );
    Ok(Page {
        items: window.into_iter().map(|(_, item)| item).collect(),
        response,
    })
}

/// [`paginate`] over a list sorted by [`sort_items`] with `keys` and the
/// entity key as tiebreaker, whose cursors pin the boundary row's sort
/// values (#4638, #4718, see [`PinnedCursor`]).
///
/// A key cursor resumes at the cursor row's *current* position: when the
/// request sorts on a mutable field (a process instance's `state`, a user
/// task's `priority`) and the boundary row's value changed between pages, the
/// next page starts from its new position and skips or repeats the rows in
/// between. This issues [`PinnedCursor`]s carrying the value of every sort
/// key, and seeks a cursor pinned for the request's sort fields from its
/// `(values, key)` position, so the walk continues where the previous page
/// ended even when the boundary row moved or disappeared. A key-only cursor
/// (or one pinned for other fields) keeps [`paginate`]'s key lookup.
///
/// `key_field` names the sort field that is the entity key itself: a sort led
/// by it is key order, which is immutable and keeps key-only cursors. Pass
/// `""` when no single field is the key (a composite key). `totalItems` is
/// the full count. `sort_field` declares each sort field ([`SortField`]).
pub fn paginate_pinned<T: std::borrow::Borrow<R>, R, K: CursorKey + Ord>(
    sorted: Vec<(K, T)>,
    page: Option<&models::SearchQueryPageRequest>,
    keys: &[SortKey],
    key_field: &str,
    sort_field: impl Fn(&str) -> SortField<R>,
) -> Result<Page<T>, InvalidCursor> {
    let project = |t: &T, f: &str| sort_field(f).value(t.borrow());
    if !pins_sort(keys, key_field) {
        return paginate(sorted, page);
    }
    let total = i64::try_from(sorted.len()).unwrap_or(i64::MAX);
    let (window, limit) = page_window::<K>(page)?;
    let pinned = pinned_position::<K, R>(page, keys, &sort_field);
    // Orders a row against the pinned position as `sort_items` orders rows.
    let cmp_to = |(k, t): &(K, T), pv: &[SortVal], pk: K| {
        for (sk, pv) in keys.iter().zip(pv) {
            let ord = project(t, &sk.field).cmp_directed(pv, sk.descending);
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        k.cmp(&pk)
    };
    let position = |k: K, field: &'static str| {
        sorted
            .iter()
            .position(|(key, _)| *key == k)
            .ok_or(InvalidCursor { field })
    };
    let (begin, end) = match (window, &pinned) {
        (PageWindow::After(Some(k)), Some(pv)) => {
            let start = sorted.partition_point(|r| cmp_to(r, pv, k).is_le());
            (start, start.saturating_add(limit))
        }
        (PageWindow::Before(k), Some(pv)) => {
            let end = sorted.partition_point(|r| cmp_to(r, pv, k).is_lt());
            (end.saturating_sub(limit), end)
        }
        // A cursor with nothing pinned for this sort: resume at the row, as
        // `paginate` does (a row that is gone is rejected).
        (PageWindow::After(Some(k)), None) => {
            let start = position(k, "after")?.saturating_add(1);
            (start, start.saturating_add(limit))
        }
        (PageWindow::Before(k), None) => {
            let end = position(k, "before")?;
            (end.saturating_sub(limit), end)
        }
        (PageWindow::After(None), _) => (0, limit),
        (PageWindow::Offset(start), _) => (start, start.saturating_add(limit)),
    };
    let end = end.min(sorted.len());
    let window: Vec<(K, T)> = sorted.into_iter().take(end).skip(begin).collect();
    let response = pinned_page_response(
        total,
        keys,
        key_field,
        &window,
        |(k, _)| *k,
        |(_, t), f| project(t, f),
    );
    Ok(Page {
        items: window.into_iter().map(|(_, item)| item).collect(),
        response,
    })
}

/// Whether a search sorted by `keys` pins sort values in its cursors: not in
/// key order (no sort, or one led by the unique `key_field`).
fn pins_sort(keys: &[SortKey], key_field: &str) -> bool {
    keys.first().is_some_and(|k| k.field != key_field)
}

/// The read-model position a request's cursor pins for `keys`, for a query
/// layer whose stored sort values are the reference ones; `None` to resume by
/// key lookup.
pub fn pinned_values<R>(
    page: Option<&models::SearchQueryPageRequest>,
    keys: &[SortKey],
    sort_field: impl Fn(&str) -> SortField<R>,
) -> Option<Vec<nanobpmn_read_model::query::field::Value>> {
    pinned_position::<u64, R>(page, keys, sort_field)?
        .iter()
        .map(value_of_sort_val)
        .collect()
}

/// `cursor` if `resource` can resume a walk sorted by `sort` from it. A
/// cursor is client input, so its pinned values may have the wrong type for
/// their field: such a cursor is only good for its key.
pub fn seekable(
    resource: &nanobpmn_read_model::query::ResourceDecl,
    sort: &[nanobpmn_read_model::query::Sort],
    cursor: nanobpmn_read_model::query::Cursor,
) -> Option<nanobpmn_read_model::query::Cursor> {
    let spec = nanobpmn_read_model::query::QuerySpec {
        sort: sort.to_vec(),
        cursor: Some(cursor),
        limit: 1,
        ..Default::default()
    };
    nanobpmn_read_model::query::validate(resource, &spec).ok()?;
    spec.cursor
}

/// The read-model value of a pinned [`SortVal`], for a query layer seeking
/// from it. The read model stores a `u64` key as its `i64` bits, so a key
/// above `i64::MAX` converts to its (negative) stored value; `None` for a
/// number no column can hold and for [`SortVal::Last`], which no stored value
/// orders as.
pub fn value_of_sort_val(v: &SortVal) -> Option<nanobpmn_read_model::query::field::Value> {
    use nanobpmn_read_model::query::field::Value;
    Some(match v {
        SortVal::Null => Value::Null,
        SortVal::Num(n) => Value::Int(
            i64::try_from(*n)
                .or_else(|_| u64::try_from(*n).map(|key| key as i64))
                .ok()?,
        ),
        SortVal::Str(s) => Value::Text(s.clone()),
        SortVal::Last => return None,
    })
}

/// A seek cursor over a list sorted by `(sort values…, string id)` — the order
/// [`sort_items`] produces when its tiebreaker key is a unique string id.
/// Unlike an ordinal (row-position) cursor, it carries the row's sort values
/// and id, so a resumed page starts at the first row strictly after (or, going
/// backward, strictly before) the cursor's position in the sort order even
/// when rows were inserted or removed between pages, or when the cursor's own
/// row has disappeared (#3607).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeekCursor {
    pub vals: Vec<SortVal>,
    pub id: String,
}

const SEEK_CURSOR_VERSION: u8 = 2;

fn push_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_be_bytes());
    out.extend_from_slice(b);
}

fn push_sort_val(out: &mut Vec<u8>, v: &SortVal) {
    match v {
        SortVal::Null => out.push(0),
        SortVal::Num(n) => {
            out.push(1);
            out.extend_from_slice(&n.to_be_bytes());
        }
        SortVal::Str(s) => {
            out.push(2);
            push_bytes(out, s.as_bytes());
        }
        SortVal::Last => out.push(3),
    }
}

/// Base64 of `out` zero-padded to a multiple of three bytes, so the text
/// needs no `=` padding (the spec's cursor charset).
fn encode_padded(mut out: Vec<u8>) -> String {
    while !out.len().is_multiple_of(3) {
        out.push(0);
    }
    base64_encode(&out)
}

/// Reads the fields of a structured cursor; every read is `None` past the end.
struct CursorReader<'a> {
    rest: &'a [u8],
    len: usize,
}

impl<'a> CursorReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            rest: bytes,
            len: bytes.len(),
        }
    }
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.rest.split_at_checked(n)?;
        self.rest = rest;
        Some(head)
    }
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }
    fn byte(&mut self) -> Option<u8> {
        self.array::<1>().map(|[b]| b)
    }
    fn len_prefix(&mut self) -> Option<usize> {
        usize::try_from(u32::from_be_bytes(self.array()?)).ok()
    }
    /// An element count, bounded by the payload actually present (each
    /// element takes at least `min` bytes) before it sizes an allocation.
    fn count(&mut self, min: usize) -> Option<usize> {
        let n = self.len_prefix()?;
        (n.checked_mul(min)? <= self.rest.len()).then_some(n)
    }
    fn text(&mut self) -> Option<String> {
        let n = self.len_prefix()?;
        String::from_utf8(self.take(n)?.to_vec()).ok()
    }
    fn sort_val(&mut self) -> Option<SortVal> {
        Some(match self.byte()? {
            0 => SortVal::Null,
            1 => SortVal::Num(i128::from_be_bytes(self.array()?)),
            2 => SortVal::Str(self.text()?),
            3 => SortVal::Last,
            _ => return None,
        })
    }
    /// Accepts only the canonical zero padding of [`encode_padded`].
    fn finish(self) -> Option<()> {
        (self.len.is_multiple_of(3) && self.rest.len() < 3 && self.rest.iter().all(|b| *b == 0))
            .then_some(())
    }
}

impl SeekCursor {
    /// Version byte, a value count, each value (tag + payload), the id, then
    /// zero padding to a multiple of three bytes so the base64 form needs no
    /// `=` padding (length a multiple of four, as the spec charset requires).
    pub fn encode(&self) -> String {
        let mut out = vec![SEEK_CURSOR_VERSION];
        // Lossless u32 count: the schema does not bound the number of sort
        // criteria, so a u8 would truncate at 256 (#3673 review).
        let count = u32::try_from(self.vals.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&count.to_be_bytes());
        for v in &self.vals {
            push_sort_val(&mut out, v);
        }
        push_bytes(&mut out, self.id.as_bytes());
        encode_padded(out)
    }

    /// Inverse of [`SeekCursor::encode`]; `None` on any malformed input
    /// (including a non-canonical padding).
    pub fn decode(cursor: &str) -> Option<Self> {
        let bytes = base64_decode(cursor)?;
        let mut r = CursorReader::new(&bytes);
        if r.byte()? != SEEK_CURSOR_VERSION {
            return None;
        }
        // Every value takes at least one tag byte.
        let count = r.count(1)?;
        let mut vals = Vec::with_capacity(count);
        for _ in 0..count {
            vals.push(r.sort_val()?);
        }
        let id = r.text()?;
        r.finish()?;
        Some(SeekCursor { vals, id })
    }

    /// Orders two cursors exactly as [`sort_items`] orders their rows.
    fn cmp_in(&self, other: &Self, keys: &[SortKey]) -> std::cmp::Ordering {
        for (i, sk) in keys.iter().enumerate() {
            let ord = match (self.vals.get(i), other.vals.get(i)) {
                (Some(a), Some(b)) => a.cmp_directed(b, sk.descending),
                (a, b) => a.is_some().cmp(&b.is_some()),
            };
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        self.id.cmp(&other.id)
    }
}

/// Seek pagination over `sorted` — rows already ordered by [`sort_items`] with
/// `keys` and a unique string `id` tiebreaker. Cursors are [`SeekCursor`]s
/// (sort values + id), so forward/backward paging stays stable across
/// mutations between pages. Limit/offset pages are positional as usual; an
/// undecodable cursor restarts at the first row (forward) or yields an empty
/// page (backward), matching [`paginate`]. `totalItems` is the full count.
pub fn paginate_seek<T>(
    sorted: Vec<T>,
    page: Option<&models::SearchQueryPageRequest>,
    keys: &[SortKey],
    project: impl Fn(&T, &str) -> SortVal,
    id: impl Fn(&T) -> String,
) -> Result<Page<T>, InvalidCursor> {
    let total = sorted.len() as i64;
    let cursor_of = |t: &T| SeekCursor {
        vals: keys.iter().map(|k| project(t, &k.field)).collect(),
        id: id(t),
    };
    // A cursor issued for a different sort (another number of sort values)
    // cannot be positioned in this ordering: reject it, never restart.
    let decode = |c: &str| SeekCursor::decode(c).filter(|cur| cur.vals.len() == keys.len());
    let (begin, end) = match page {
        Some(models::SearchQueryPageRequest::CursorForwardPagination(p)) => {
            let limit = clamp_page_limit(p.limit);
            let start = match decode_page_cursor("after", p.after.as_deref(), decode)? {
                Some(after) => sorted.partition_point(|t| {
                    cursor_of(t).cmp_in(&after, keys) != std::cmp::Ordering::Greater
                }),
                None => 0,
            };
            (start, start.saturating_add(limit).min(sorted.len()))
        }
        Some(models::SearchQueryPageRequest::CursorBackwardPagination(p)) => {
            let limit = clamp_page_limit(p.limit);
            let end = match decode_page_cursor("before", p.before.as_deref(), decode)? {
                Some(before) => sorted.partition_point(|t| {
                    cursor_of(t).cmp_in(&before, keys) == std::cmp::Ordering::Less
                }),
                None => 0,
            };
            (end.saturating_sub(limit), end)
        }
        _ => {
            let (start, limit) = positional_window(page).unwrap_or((0, DEFAULT_PAGE_LIMIT));
            let start = start.min(sorted.len());
            (start, start.saturating_add(limit).min(sorted.len()))
        }
    };
    let window: Vec<T> = sorted.into_iter().take(end).skip(begin).collect();
    let cursor = |t: Option<&T>| {
        t.map(|t| types::Nullable::Present(cursor_of(t).encode()))
            .unwrap_or(types::Nullable::Null)
    };
    let response = models::SearchQueryPageResponse {
        total_items: total,
        has_more_total_items: false,
        start_cursor: cursor(window.first()),
        end_cursor: cursor(window.last()),
    };
    Ok(Page {
        items: window,
        response,
    })
}
/// Per the search spec every `limit` defaults to 100 when absent.
const DEFAULT_PAGE_LIMIT: usize = 100;

/// Clamps a requested `limit` to the spec's `[0, 10000]` (an explicit 0 is a
/// count-only query; an oversized limit can never materialize an unbounded
/// page). The generated `limit` fields differ in width across pagination
/// variants, so accept anything convertible to u64.
fn clamp_page_limit<T: Into<u64>>(limit: Option<T>) -> usize {
    const MAX_LIMIT: u64 = 10_000;
    match limit {
        Some(l) => (l.into().min(MAX_LIMIT)) as usize,
        None => DEFAULT_PAGE_LIMIT,
    }
}

/// The `(offset, limit)` window of a positional page request (absent, limit
/// or offset pagination); `None` for a cursor page, whose start depends on the
/// sorted rows. The single source [`paginate`] and the store-paged fast paths
/// (#3103) share, so the two cannot disagree on defaults or clamping.
pub fn positional_window(page: Option<&models::SearchQueryPageRequest>) -> Option<(usize, usize)> {
    match page {
        None => Some((0, DEFAULT_PAGE_LIMIT)),
        Some(models::SearchQueryPageRequest::LimitPagination(p)) => {
            Some((0, clamp_page_limit(p.limit)))
        }
        Some(models::SearchQueryPageRequest::OffsetPagination(p)) => Some((
            p.from.map(|f| f as usize).unwrap_or(0),
            clamp_page_limit(p.limit),
        )),
        Some(
            models::SearchQueryPageRequest::CursorForwardPagination(_)
            | models::SearchQueryPageRequest::CursorBackwardPagination(_),
        ) => None,
    }
}

/// The keyset window of a page request over a list in its default key order
/// (#3756): the forward cursor to resume after (`None`: from the start) and
/// the page size, or `None` when the request cannot be served by a keyset
/// read (a non-zero `from` offset, or a backward cursor) and the caller must
/// fall back to [`paginate`]. An undecodable cursor is an [`InvalidCursor`],
/// as in [`paginate`].
pub fn keyset_window<K: CursorKey>(
    page: Option<&models::SearchQueryPageRequest>,
) -> Result<Option<(Option<K>, usize)>, InvalidCursor> {
    match page {
        Some(models::SearchQueryPageRequest::CursorForwardPagination(p)) => {
            let after = decode_page_cursor("after", p.after.as_deref(), K::decode)?;
            Ok(Some((after, clamp_page_limit(p.limit))))
        }
        Some(models::SearchQueryPageRequest::CursorBackwardPagination(_)) => Ok(None),
        _ => Ok(match positional_window(page) {
            Some((0, limit)) => Some((None, limit)),
            _ => None,
        }),
    }
}

/// The page envelope for a window of `total` matches whose first / last row
/// keys are `first` / `last` (cursors are the encoded keys).
pub fn page_response<K: CursorKey>(
    total: i64,
    first: Option<K>,
    last: Option<K>,
) -> models::SearchQueryPageResponse {
    let cursor = |k: Option<K>| {
        k.map(|k| types::Nullable::Present(k.encode()))
            .unwrap_or(types::Nullable::Null)
    };
    models::SearchQueryPageResponse {
        total_items: total,
        has_more_total_items: false,
        start_cursor: cursor(first),
        end_cursor: cursor(last),
    }
}

/// Encodes an entity key as an opaque page cursor: nine big-endian bytes (a
/// leading zero plus the `u64`) in standard base64 without padding. Nine bytes
/// yield exactly twelve base64 characters, which satisfies the spec's cursor
/// charset (no `=` padding, length a multiple of four).
pub fn encode_cursor(key: u64) -> String {
    let mut bytes = [0u8; 9];
    bytes[1..].copy_from_slice(&key.to_be_bytes());
    base64_encode(&bytes)
}

/// Decodes a cursor produced by [`encode_cursor`] back into an entity key,
/// returning `None` if it is malformed.
///
/// A [`PinnedCursor`] decodes to its key too, so every key-cursor reader
/// (including the in-memory reference pipeline a keyset route falls back to)
/// accepts the cursors a keyset route issues.
pub fn decode_cursor(cursor: &str) -> Option<u64> {
    <u64 as CursorKey>::decode(cursor)
}

/// One value pinned for a single-`u64` key: what earlier releases issued, and
/// still issued where it can express the position, so a gateway of the
/// previous release resumes it during a rolling upgrade.
const PINNED_CURSOR_VERSION: u8 = 3;
/// Any number of values pinned for a key of any width.
const MULTI_PINNED_CURSOR_VERSION: u8 = 4;

/// The largest pinned cursor issued, in bytes before base64 (headers, length
/// prefixes and padding included). A sort value has no
/// length bound (a variable's `value`), and a client sends the cursor back
/// in its next request; past this the boundary gets a key-only cursor.
const MAX_PINNED_CURSOR_BYTES: usize = 64 * 1024;

/// A key cursor that also carries its boundary row's sort values as they
/// were read when the page was served (#4235, #4718).
///
/// A key-only cursor makes a search re-read the boundary row and seek from
/// its *current* sort values: if one changed between pages (an incident
/// toggling `hasIncident`, a job changing `state`), the seek starts from the
/// row's new position and skips or repeats the unchanged rows in between.
/// Seeking from the pinned values keeps the walk where the previous page
/// ended, as the read-model keyset walk does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedCursor<K = u64> {
    pub key: K,
    /// `(sort field, value as read)` for every sort key of the request that
    /// issued the cursor, in order; empty for a key-only cursor. Values
    /// pinned for one field list are never applied to another.
    pub pins: Vec<(String, SortVal)>,
}

/// The least a pin takes in an encoded cursor: the field's length prefix and
/// text, the value's tag, and its text.
fn pin_size_floor(field: &str, value: &SortVal) -> usize {
    let text = match value {
        SortVal::Str(s) => s.len(),
        SortVal::Null | SortVal::Num(_) | SortVal::Last => 0,
    };
    field.len().saturating_add(text).saturating_add(5)
}

impl<K: CursorKey> PinnedCursor<K> {
    /// The cursor pinning `project`'s value of every one of `keys`, or the
    /// key-only one if they cannot fit [`MAX_PINNED_CURSOR_BYTES`]. It stops
    /// projecting as soon as that is known: a request may sort by any number
    /// of criteria and a value has no length bound, so projecting them all
    /// first could exhaust memory.
    fn pinning(key: K, keys: &[SortKey], project: impl Fn(&str) -> SortVal) -> Self {
        let mut pins = Vec::new();
        let mut size = 0usize;
        for k in keys {
            let value = project(&k.field);
            size = size.saturating_add(pin_size_floor(&k.field, &value));
            if size > MAX_PINNED_CURSOR_BYTES {
                return Self {
                    key,
                    pins: Vec::new(),
                };
            }
            pins.push((k.field.clone(), value));
        }
        Self { key, pins }
    }

    /// The cursor's text form: key-only with nothing pinned; version 3 (key,
    /// field, `i64`-wide value) for one such value on a `u64` key; else
    /// version 4 (key width, key, count, then `(field, value)` pairs). Over
    /// [`MAX_PINNED_CURSOR_BYTES`] it degrades to the key-only form.
    pub fn encode(&self) -> String {
        // A lower bound, so an oversized value is never copied; the encoded
        // size is checked below.
        let floor = self
            .pins
            .iter()
            .fold(0usize, |n, (f, v)| n.saturating_add(pin_size_floor(f, v)));
        if self.pins.is_empty() || floor > MAX_PINNED_CURSOR_BYTES {
            return self.key.encode();
        }
        let words = self.key.words();
        let mut out = Vec::new();
        let push_words = |out: &mut Vec<u8>| {
            for w in &words {
                out.extend_from_slice(&w.to_be_bytes());
            }
        };
        if let ([_], [(field, value)]) = (words.as_slice(), self.pins.as_slice())
            && let Some(value) = v3_value(value)
        {
            out.push(PINNED_CURSOR_VERSION);
            push_words(&mut out);
            push_bytes(&mut out, field.as_bytes());
            out.extend_from_slice(&value);
        } else {
            out.push(MULTI_PINNED_CURSOR_VERSION);
            out.push(u8::try_from(K::WORDS).unwrap_or(u8::MAX));
            push_words(&mut out);
            let count = u32::try_from(self.pins.len()).unwrap_or(u32::MAX);
            out.extend_from_slice(&count.to_be_bytes());
            for (field, value) in &self.pins {
                push_bytes(&mut out, field.as_bytes());
                push_sort_val(&mut out, value);
            }
        }
        if out.len().next_multiple_of(3) > MAX_PINNED_CURSOR_BYTES {
            return self.key.encode();
        }
        encode_padded(out)
    }

    /// Decodes a pinned cursor, or a key-only one (nothing pinned); `None`
    /// on any malformed input or a key of another width.
    pub fn decode(cursor: &str) -> Option<Self> {
        let bytes = base64_decode(cursor)?;
        if let Some(key) = K::from_key_only(&bytes) {
            return Some(Self {
                key,
                pins: Vec::new(),
            });
        }
        let mut r = CursorReader::new(&bytes);
        let version = r.byte()?;
        let width = match version {
            PINNED_CURSOR_VERSION => 1,
            MULTI_PINNED_CURSOR_VERSION => usize::from(r.byte()?),
            _ => return None,
        };
        if width != K::WORDS {
            return None;
        }
        let mut words = Vec::with_capacity(width);
        for _ in 0..width {
            words.push(u64::from_be_bytes(r.array()?));
        }
        let key = K::from_words(&words)?;
        let pins = if version == PINNED_CURSOR_VERSION {
            let field = r.text()?;
            let value = match r.byte()? {
                0 => SortVal::Null,
                1 => SortVal::Num(i128::from(i64::from_be_bytes(r.array()?))),
                2 => SortVal::Str(r.text()?),
                _ => return None,
            };
            vec![(field, value)]
        } else {
            // A field length and a value tag at least.
            let count = r.count(5)?;
            let mut pins = Vec::with_capacity(count);
            for _ in 0..count {
                pins.push((r.text()?, r.sort_val()?));
            }
            pins
        };
        r.finish()?;
        Some(Self { key, pins })
    }
}

/// A sort value's version-3 bytes (tag + payload); `None` for a number
/// beyond `i64`, which needs version 4.
fn v3_value(v: &SortVal) -> Option<Vec<u8>> {
    // The released version 3 reader has no tag for it.
    if *v == SortVal::Last {
        return None;
    }
    let mut out = Vec::new();
    if let SortVal::Num(n) = v {
        out.push(1);
        out.extend_from_slice(&i64::try_from(*n).ok()?.to_be_bytes());
    } else {
        push_sort_val(&mut out, v);
    }
    Some(out)
}

/// The sort values pinned in a request's `after` / `before` cursor, one per
/// sort key, if the cursor pins exactly the fields of `keys` (see
/// [`PinnedCursor`]). Values pinned for another sort are ignored, so a cursor
/// reused under a different sort cannot seek from foreign values.
///
/// A cursor is client input, so every pin is checked against its declared
/// `sort_field`: one mistyped value would order before or after every row and
/// skip or repeat rows, so such a cursor is only good for its key. All the
/// request's pins are checked here, before a query layer may drop a criterion
/// that never decides (#4772).
pub fn pinned_position<K: CursorKey, R>(
    page: Option<&models::SearchQueryPageRequest>,
    keys: &[SortKey],
    sort_field: impl Fn(&str) -> SortField<R>,
) -> Option<Vec<SortVal>> {
    let cursor = match page? {
        models::SearchQueryPageRequest::CursorForwardPagination(p) => p.after.as_deref(),
        models::SearchQueryPageRequest::CursorBackwardPagination(p) => p.before.as_deref(),
        _ => None,
    }?;
    let c = PinnedCursor::<K>::decode(cursor)?;
    let same_sort = !c.pins.is_empty()
        && c.pins.len() == keys.len()
        && c.pins
            .iter()
            .zip(keys)
            .all(|((f, v), k)| *f == k.field && sort_field(f).admits(v));
    same_sort.then(|| c.pins.into_iter().map(|(_, v)| v).collect())
}

/// The page envelope for the served `rows` of a search sorted by `keys`: the
/// cursors [`paginate_pinned`] issues, shared by the query layers so both
/// read paths issue the same ones. `key`, `key_field` and `project` are as
/// there.
pub fn pinned_page_response<T, K: CursorKey>(
    total: i64,
    keys: &[SortKey],
    key_field: &str,
    rows: &[T],
    key: impl Fn(&T) -> K,
    project: impl Fn(&T, &str) -> SortVal,
) -> models::SearchQueryPageResponse {
    let pinned_keys = if pins_sort(keys, key_field) {
        keys
    } else {
        &[]
    };
    let cursor = |row: Option<&T>| match row {
        None => types::Nullable::Null,
        Some(t) => types::Nullable::Present(
            PinnedCursor::pinning(key(t), pinned_keys, |f| project(t, f)).encode(),
        ),
    };
    models::SearchQueryPageResponse {
        total_items: total,
        has_more_total_items: false,
        start_cursor: cursor(rows.first()),
        end_cursor: cursor(rows.last()),
    }
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64 without padding. Inputs are always nine bytes, so the output
/// is a clean multiple of four characters.
pub(crate) fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as usize;
        let b1 = chunk.get(1).copied().unwrap_or(0) as usize;
        let b2 = chunk.get(2).copied().unwrap_or(0) as usize;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(B64[(n >> 18) & 0x3f] as char);
        out.push(B64[(n >> 12) & 0x3f] as char);
        if chunk.len() > 1 {
            out.push(B64[(n >> 6) & 0x3f] as char);
        }
        if chunk.len() > 2 {
            out.push(B64[n & 0x3f] as char);
        }
    }
    out
}

/// Standard base64 decode (no padding expected), returning `None` on any invalid
/// character or length.
pub(crate) fn base64_decode(input: &str) -> Option<Vec<u8>> {
    fn val(c: u8) -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some((c - b'A') as u32),
            b'a'..=b'z' => Some((c - b'a' + 26) as u32),
            b'0'..=b'9' => Some((c - b'0' + 52) as u32),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        if chunk.len() < 2 {
            return None;
        }
        let mut n = 0u32;
        for &c in chunk {
            n = (n << 6) | val(c)?;
        }
        // Left-align when the final chunk is short.
        n <<= 6 * (4 - chunk.len());
        out.push((n >> 16) as u8);
        if chunk.len() > 2 {
            out.push((n >> 8) as u8);
        }
        if chunk.len() > 3 {
            out.push(n as u8);
        }
    }
    Some(out)
}
/// Defines a key-filter matcher over a possibly-absent key's decimal string
/// (the `*KeyFilterProperty` shape: a bare key or an advanced filter).
macro_rules! key_filter_opt {
    ($(#[$doc:meta])* $name:ident, $prop:ident, $bare:ident, $adv:ident, $key:ident) => {
        $(#[$doc])*
        pub fn $name(filter: &Option<models::$prop>, value: Option<&str>) -> bool {
            match filter {
                None => true,
                Some(models::$prop::$bare(k)) => value == Some(k.0.as_str()),
                Some(models::$prop::$adv(a)) => {
                    ops!(a, |k: &models::$key| k.0.clone()).matches(value)
                }
            }
        }
    };
}

/// Defines an enum-filter matcher over an enum's wire spelling (a bare enum
/// value or an advanced filter carrying `$like` but no `$notIn`).
macro_rules! enum_filter {
    ($(#[$doc:meta])* $name:ident, $prop:ident, $bare:ident, $adv:ident, $enum:ident) => {
        $(#[$doc])*
        pub fn $name(filter: &Option<models::$prop>, value: Option<&str>) -> bool {
            match filter {
                None => true,
                Some(models::$prop::$bare(e)) => value == Some(e.to_string().as_str()),
                Some(models::$prop::$adv(a)) => {
                    ops!(a, |e: &models::$enum| e.to_string(), like_no_notin).matches(value)
                }
            }
        }
    };
}

key_filter_opt!(
    /// Matches an `AuditLogKeyFilterProperty` (#2705).
    match_audit_log_key, AuditLogKeyFilterProperty, AuditLogKey, AdvancedAuditLogKeyFilter,
    AuditLogKey
);
key_filter_opt!(
    /// Matches a `DeploymentKeyFilterProperty` against a possibly-absent key.
    match_deployment_key_opt, DeploymentKeyFilterProperty, DeploymentKey,
    AdvancedDeploymentKeyFilter, DeploymentKey
);
key_filter_opt!(
    /// Matches a `FormKeyFilterProperty` against a possibly-absent key.
    match_form_key_opt, FormKeyFilterProperty, FormKey, AdvancedFormKeyFilter, FormKey
);
key_filter_opt!(
    /// Matches a `DecisionEvaluationKeyFilterProperty` against a possibly-absent key.
    match_decision_evaluation_key_opt, DecisionEvaluationKeyFilterProperty,
    DecisionEvaluationKey, AdvancedDecisionEvaluationKeyFilter, DecisionEvaluationKey
);
key_filter_opt!(
    /// Matches a `DecisionDefinitionKeyFilterProperty` against a possibly-absent key.
    match_decision_definition_key_opt, DecisionDefinitionKeyFilterProperty,
    DecisionDefinitionKey, AdvancedDecisionDefinitionKeyFilter, DecisionDefinitionKey
);
key_filter_opt!(
    /// Matches a `DecisionRequirementsKeyFilterProperty` against a possibly-absent key.
    match_decision_requirements_key_opt, DecisionRequirementsKeyFilterProperty,
    DecisionRequirementsKey, AdvancedDecisionRequirementsKeyFilter, DecisionRequirementsKey
);
key_filter_opt!(
    /// Matches a `ProcessDefinitionKeyFilterProperty` against a possibly-absent key.
    match_process_definition_key_opt, ProcessDefinitionKeyFilterProperty,
    ProcessDefinitionKey, AdvancedProcessDefinitionKeyFilter, ProcessDefinitionKey
);
key_filter_opt!(
    /// Matches a `ResourceKeyFilterProperty` against a possibly-absent key.
    match_resource_key_opt, ResourceKeyFilterProperty, ResourceKey, AdvancedResourceKeyFilter,
    ResourceKey
);
enum_filter!(
    /// Matches an audit-log `operationType` filter (#2705).
    match_audit_operation_type, OperationTypeFilterProperty, AuditLogOperationTypeEnum,
    AdvancedOperationTypeFilter, AuditLogOperationTypeEnum
);
enum_filter!(
    /// Matches an audit-log `entityType` filter (#2705).
    match_audit_entity_type, EntityTypeFilterProperty, AuditLogEntityTypeEnum,
    AdvancedEntityTypeFilter, AuditLogEntityTypeEnum
);
enum_filter!(
    /// Matches an audit-log `category` filter (#2705).
    match_audit_category, CategoryFilterProperty, AuditLogCategoryEnum, AdvancedCategoryFilter,
    AuditLogCategoryEnum
);
enum_filter!(
    /// Matches an audit-log `result` filter (#2705).
    match_audit_result, AuditLogResultFilterProperty, AuditLogResultEnum, AdvancedResultFilter,
    AuditLogResultEnum
);
enum_filter!(
    /// Matches an audit-log `actorType` filter (#2705).
    match_audit_actor_type, AuditLogActorTypeFilterProperty, AuditLogActorTypeEnum,
    AdvancedActorTypeFilter, AuditLogActorTypeEnum
);

/// Matches an `AuditLogEntityKeyFilterProperty` against a possibly-absent
/// entity key (#2705).
pub fn match_audit_entity_key(
    filter: &Option<models::AuditLogEntityKeyFilterProperty>,
    value: Option<&str>,
) -> bool {
    match filter {
        None => true,
        Some(models::AuditLogEntityKeyFilterProperty::String(k)) => value == Some(k.as_str()),
        Some(models::AuditLogEntityKeyFilterProperty::AdvancedAuditLogEntityKeyFilter(a)) => Ops {
            eq: a.dollar_eq.clone(),
            neq: a.dollar_neq.clone(),
            exists: a.dollar_exists,
            in_: a
                .dollar_in
                .as_ref()
                .map(|v| v.iter().map(|k| k.0.clone()).collect()),
            not_in: a
                .dollar_not_in
                .as_ref()
                .map(|v| v.iter().map(|k| k.0.clone()).collect()),
            like: None,
        }
        .matches(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #3277: `$neq` on a set-valued field excludes a listener carrying the
    /// value among others; positive operators remain existential.
    #[test]
    fn pinned_cursors_round_trip_and_stay_key_cursors() {
        let sort = |fields: &[&str]| -> Vec<SortKey> {
            fields
                .iter()
                .map(|f| SortKey {
                    field: (*f).into(),
                    descending: false,
                })
                .collect()
        };
        let after = |c: String| -> models::SearchQueryPageRequest {
            serde_json::from_value(serde_json::json!({ "after": c })).expect("page")
        };
        let vals = [
            SortVal::Null,
            SortVal::Num(0),
            SortVal::Num(i128::from(i64::MIN)),
            SortVal::Num(i128::from(u64::MAX)),
            SortVal::Str(String::new()),
            SortVal::Str("a".into()),
            SortVal::Str("ACTIVE".into()),
        ];
        for a in &vals {
            let one = PinnedCursor {
                key: u64::MAX - 3,
                pins: vec![("hasIncident".to_string(), a.clone())],
            };
            let c = one.encode();
            assert_eq!(c.len() % 4, 0, "{c}");
            assert!(!c.contains('='));
            assert_eq!(PinnedCursor::decode(&c), Some(one));
            assert_eq!(decode_cursor(&c), Some(u64::MAX - 3));
            // A value pinned for one sort is never applied to another.
            let page = after(c.clone());
            let at = |f: &[&str]| pinned_position::<u64, _>(Some(&page), &sort(f), |_| fitting(a));
            assert_eq!(at(&["hasIncident"]), Some(vec![a.clone()]));
            assert_eq!(at(&["startDate"]), None);
            assert_eq!(at(&["hasIncident", "startDate"]), None);
            assert_eq!(at(&[]), None);
            for b in &vals {
                let pins = vec![
                    ("state".to_string(), a.clone()),
                    ("startDate".to_string(), b.clone()),
                ];
                let two = PinnedCursor {
                    key: 7u64,
                    pins: pins.clone(),
                };
                let c = two.encode();
                assert_eq!(PinnedCursor::decode(&c), Some(two));
                assert_eq!(decode_cursor(&c), Some(7));
                let page = after(c.clone());
                let at = |f: &[&str]| {
                    pinned_position::<u64, _>(Some(&page), &sort(f), |f| {
                        fitting(if f == "state" { a } else { b })
                    })
                };
                assert_eq!(
                    at(&["state", "startDate"]),
                    Some(vec![a.clone(), b.clone()])
                );
                assert_eq!(at(&["startDate", "state"]), None);
                assert_eq!(at(&["state"]), None);
                // A composite key pins too, and neither width reads the other.
                let pair = PinnedCursor {
                    key: (1u64, 2u64),
                    pins,
                };
                let p = pair.encode();
                assert_eq!(PinnedCursor::decode(&p), Some(pair));
                assert_eq!(<(u64, u64)>::decode(&p), Some((1, 2)));
                assert_eq!(decode_cursor(&p), None);
                assert_eq!(<(u64, u64)>::decode(&c), None);
            }
        }
        // Key-only cursors still decode, with nothing pinned.
        let legacy = PinnedCursor::<u64>::decode(&encode_cursor(42)).expect("legacy");
        assert_eq!((legacy.key, legacy.pins), (42, vec![]));
        let pair = PinnedCursor::<(u64, u64)>::decode(&(4u64, 5u64).encode()).expect("pair");
        assert_eq!((pair.key, pair.pins), ((4, 5), vec![]));
        // Another shape (a seek cursor) is not a pinned cursor.
        let seek = SeekCursor {
            vals: vec![SortVal::Null],
            id: "x".into(),
        }
        .encode();
        assert_eq!(PinnedCursor::<u64>::decode(&seek), None);
        assert_eq!(decode_cursor(&seek), None);
    }

    /// A field that admits `v`.
    fn fitting(v: &SortVal) -> SortField<()> {
        match v {
            SortVal::Null => SortField::OptNum(|()| None),
            SortVal::Num(_) => SortField::Num(|()| 0),
            SortVal::Str(_) => SortField::Text(|()| String::new()),
            SortVal::Last => SortField::NumOrLast(|()| None),
        }
    }

    /// Every declared field admits each value it projects, and no value of
    /// another type (#4772).
    #[test]
    fn a_field_admits_only_what_it_projects() {
        type Row = (Option<i128>, Option<&'static str>);
        let (null, last) = (SortVal::Null, SortVal::Last);
        let (num, text) = (SortVal::Num(5), SortVal::Str("x".into()));
        let fields: [(SortField<Row>, &[&SortVal]); 6] = [
            (SortField::Num(|r| r.0.unwrap_or(0)), &[&num]),
            (SortField::OptNum(|r| r.0), &[&num, &null]),
            (SortField::NumOrLast(|r| r.0), &[&num, &last]),
            (SortField::Text(|r| r.1.unwrap_or("").into()), &[&text]),
            (SortField::OptText(|r| r.1), &[&text, &null]),
            (SortField::Key(|r| r.0.map_or("", |_| "5")), &[&num, &null]),
        ];
        for (i, (field, fits)) in fields.iter().enumerate() {
            for pin in [&null, &num, &text, &last] {
                assert_eq!(field.admits(pin), fits.contains(&pin), "field {i} {pin:?}");
            }
            for row in [(None, None), (Some(5), Some("x"))] {
                assert!(field.admits(&field.value(&row)), "field {i} {row:?}");
            }
        }
    }

    /// #4663 (review): `SortVal::Last` ends the list in both directions, and
    /// every cursor kind pages through it without a skip or a repeat.
    #[test]
    fn last_sorts_after_every_value_in_both_directions_and_pages() {
        let field = |_: &str| {
            SortField::<u64>::NumOrLast(|k| match k {
                1 | 4 => None,
                2 => Some(-5),
                _ => Some(5),
            })
        };
        let value = |k: &u64, f: &str| field(f).value(k);
        for (descending, want) in [(false, [2, 3, 1, 4]), (true, [3, 2, 1, 4])] {
            let keys = [SortKey {
                field: "priority".into(),
                descending,
            }];
            let mut rows = vec![4u64, 3, 2, 1];
            sort_items(&mut rows, &keys, value, |k| *k);
            assert_eq!(rows, want);

            let walk = |page: &dyn Fn(&models::SearchQueryPageRequest) -> Page<u64>| {
                let mut seen = Vec::new();
                let mut after = None::<String>;
                for _ in 0..want.len() {
                    let mut req = serde_json::json!({ "limit": 1 });
                    if let Some(c) = &after {
                        req["after"] = serde_json::json!(c);
                    }
                    let req = serde_json::from_value(req).expect("page request");
                    let out = page(&req);
                    seen.extend(out.items);
                    after = match out.response.end_cursor {
                        crate::types::Nullable::Present(c) => Some(c),
                        crate::types::Nullable::Null => None,
                    };
                }
                seen
            };
            let keyed = || rows.iter().map(|k| (*k, *k)).collect::<Vec<_>>();
            assert_eq!(walk(&|p| paginate(keyed(), Some(p)).expect("page")), want);
            assert_eq!(
                walk(&|p| paginate_pinned(keyed(), Some(p), &keys, "key", field).expect("page")),
                want
            );
            assert_eq!(
                walk(&|p| {
                    paginate_seek(rows.clone(), Some(p), &keys, value, |k| k.to_string())
                        .expect("page")
                }),
                want
            );
        }
    }

    /// A page that ended on an absent value sorted last resumes there after
    /// its boundary row gained a value or left, although no other row left
    /// has an absent value.
    #[test]
    fn a_pinned_last_resumes_after_its_boundary_row_changed() {
        for descending in [false, true] {
            let keys = ["priority", "name"].map(|f| SortKey {
                field: f.into(),
                descending,
            });
            for keys in [&keys[..1], &keys[..]] {
                let cursor = PinnedCursor::pinning(3u64, keys, |f| match f {
                    "priority" => SortVal::Last,
                    _ => SortVal::Null,
                });
                assert_eq!(PinnedCursor::decode(&cursor.encode()), Some(cursor.clone()));
                let req = |field: &str| -> models::SearchQueryPageRequest {
                    serde_json::from_value(
                        serde_json::json!({ "limit": 9, field: cursor.encode() }),
                    )
                    .expect("page request")
                };
                let sort_field = |f: &str| match f {
                    "priority" => SortField::<u64>::NumOrLast(|_| Some(5)),
                    _ => SortField::OptText(|_| None),
                };
                for left in [vec![1u64, 2, 3], vec![1, 2]] {
                    let page = |field: &str| {
                        let rows = left.iter().map(|k| (*k, *k)).collect();
                        paginate_pinned(rows, Some(&req(field)), keys, "key", sort_field)
                            .expect("page")
                            .items
                    };
                    assert_eq!(page("after"), Vec::<u64>::new());
                    assert_eq!(page("before"), left);
                }
            }
        }
    }

    /// The single-value bytes issued before #4718 stay readable and are
    /// still what a single-value sort issues.
    #[test]
    fn single_value_cursors_keep_the_released_encoding() {
        let mut v3 = vec![3u8];
        v3.extend_from_slice(&7u64.to_be_bytes());
        v3.extend_from_slice(&5u32.to_be_bytes());
        v3.extend_from_slice(b"state");
        v3.push(2);
        v3.extend_from_slice(&6u32.to_be_bytes());
        v3.extend_from_slice(b"ACTIVE");
        while !v3.len().is_multiple_of(3) {
            v3.push(0);
        }
        let c = PinnedCursor {
            key: 7u64,
            pins: vec![("state".to_string(), SortVal::Str("ACTIVE".into()))],
        };
        assert_eq!(c.encode(), base64_encode(&v3));
        assert_eq!(PinnedCursor::decode(&base64_encode(&v3)), Some(c));
    }

    /// Truncated, over-counted or non-canonically padded cursors are
    /// rejected, and an oversized value degrades to a key-only cursor.
    #[test]
    fn malformed_and_oversized_pinned_cursors() {
        let c = PinnedCursor {
            key: 7u64,
            pins: vec![
                ("a".to_string(), SortVal::Num(1)),
                ("b".to_string(), SortVal::Null),
            ],
        };
        let bytes = base64_decode(&c.encode()).expect("base64");
        // Shortened to exactly nine bytes it has a key-only cursor's shape.
        for n in (0..bytes.len()).step_by(3).filter(|n| *n != 9) {
            assert_eq!(decode_cursor(&base64_encode(&bytes[..n])), None, "{n}");
        }
        let mut counted = bytes.clone();
        counted[10..14].copy_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(decode_cursor(&base64_encode(&counted)), None);
        let mut padded = bytes;
        padded.extend_from_slice(&[0, 0, 0]);
        assert_eq!(decode_cursor(&base64_encode(&padded)), None);

        let big = PinnedCursor {
            key: 7u64,
            pins: vec![(
                "value".to_string(),
                SortVal::Str("x".repeat(MAX_PINNED_CURSOR_BYTES + 1)),
            )],
        };
        assert_eq!(big.encode(), encode_cursor(7));
    }

    /// The cap holds for the whole encoded cursor (headers, length prefixes,
    /// numbers and padding included), in both encodings, and the largest
    /// position that fits is still pinned.
    #[test]
    fn the_cursor_cap_counts_every_encoded_byte() {
        let text = |n: usize| ("value".to_string(), SortVal::Str("x".repeat(n)));
        let check = |encoded: String, key_only: String| {
            let len = base64_decode(&encoded).expect("base64").len();
            assert!(len <= MAX_PINNED_CURSOR_BYTES, "{len} bytes");
            encoded != key_only
        };
        let (mut pinned, mut dropped) = ([0usize; 3], [0usize; 3]);
        for n in MAX_PINNED_CURSOR_BYTES - 120..=MAX_PINNED_CURSOR_BYTES {
            let single = PinnedCursor {
                key: 7u64,
                pins: vec![text(n)],
            };
            let multi = PinnedCursor {
                key: 7u64,
                pins: vec![
                    ("a".to_string(), SortVal::Num(1)),
                    ("b".to_string(), SortVal::Null),
                    text(n),
                ],
            };
            let pair = PinnedCursor {
                key: (7u64, 8u64),
                pins: vec![text(n)],
            };
            let kept = [
                check(single.encode(), encode_cursor(7)),
                check(multi.encode(), encode_cursor(7)),
                check(pair.encode(), (7u64, 8u64).encode()),
            ];
            for (i, kept) in kept.into_iter().enumerate() {
                if kept {
                    assert_eq!(dropped[i], 0, "monotonic");
                    pinned[i] += 1;
                } else {
                    dropped[i] += 1;
                }
            }
        }
        assert!(pinned.iter().chain(&dropped).all(|n| *n > 0));
        // A position with many numeric keys has no text to count.
        let numbers = PinnedCursor {
            key: 7u64,
            pins: vec![(String::new(), SortVal::Num(1)); MAX_PINNED_CURSOR_BYTES / 16],
        };
        assert!(!check(numbers.encode(), encode_cursor(7)));
    }

    /// #4750: the cap bounds what issuing a cursor projects, not only what it
    /// encodes. A sort may have any number of criteria over an unbounded
    /// value, so collecting every pin first could exhaust memory.
    #[test]
    fn oversized_pins_stop_projecting_at_the_cap() {
        let keys = |n: usize| -> Vec<SortKey> {
            (0..n)
                .map(|i| SortKey {
                    field: format!("f{i}"),
                    descending: false,
                })
                .collect()
        };
        // (criteria, value length, most values projected per cursor)
        for (criteria, len, most) in [
            (10_000, MAX_PINNED_CURSOR_BYTES + 1, 1),
            (10_000, MAX_PINNED_CURSOR_BYTES / 4, 4),
            (100_000, 0, MAX_PINNED_CURSOR_BYTES / 5),
        ] {
            let projected = std::cell::Cell::new(0usize);
            let r = pinned_page_response(
                1,
                &keys(criteria),
                "key",
                &[7u64],
                |k| *k,
                |_, _| {
                    projected.set(projected.get() + 1);
                    SortVal::Str("x".repeat(len))
                },
            );
            let key_only = types::Nullable::Present(encode_cursor(7));
            assert_eq!(r.start_cursor, key_only);
            assert_eq!(r.end_cursor, key_only);
            // The first and the last row each get a cursor.
            assert!(projected.get() <= 2 * most, "{} values", projected.get());
        }
    }

    /// Key columns hold a `u64` as its `i64` bits, so a pinned key above
    /// `i64::MAX` converts to the stored value rather than to nothing.
    #[test]
    fn unsigned_key_pins_convert_to_their_stored_bits() {
        use nanobpmn_read_model::query::field::Value;
        let num = |n: i128| value_of_sort_val(&SortVal::Num(n));
        for k in [0, 7, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX] {
            assert_eq!(num(i128::from(k)), Some(Value::Int(k as i64)), "{k}");
        }
        assert_eq!(num(-5), Some(Value::Int(-5)));
        assert_eq!(num(i128::from(u64::MAX) + 1), None);
        assert_eq!(num(i128::from(i64::MIN) - 1), None);
    }

    /// #3756: a keyset window is a first page or a forward cursor page;
    /// an offset or a backward cursor falls back to `paginate`.
    #[test]
    fn keyset_window_classifies_page_requests() {
        let req = |v: serde_json::Value| -> models::SearchQueryPageRequest {
            serde_json::from_value(v).expect("page request")
        };
        let w = |p: Option<&models::SearchQueryPageRequest>| keyset_window::<(u64, u64)>(p);
        assert_eq!(w(None), Ok(Some((None, DEFAULT_PAGE_LIMIT))));
        assert_eq!(
            w(Some(&req(serde_json::json!({"limit": 7})))),
            Ok(Some((None, 7)))
        );
        assert_eq!(
            w(Some(&req(serde_json::json!({"from": 0, "limit": 7})))),
            Ok(Some((None, 7)))
        );
        assert_eq!(
            w(Some(&req(serde_json::json!({"from": 3, "limit": 7})))),
            Ok(None)
        );
        let after = (5u64, u64::MAX).encode();
        assert_eq!(
            w(Some(&req(serde_json::json!({"after": after, "limit": 2})))),
            Ok(Some((Some((5, u64::MAX)), 2)))
        );
        assert_eq!(
            w(Some(&req(serde_json::json!({"before": after, "limit": 2})))),
            Ok(None)
        );
        assert_eq!(
            w(Some(&req(serde_json::json!({"after": "bm90", "limit": 2})))),
            Err(InvalidCursor { field: "after" })
        );
    }

    #[test]
    fn event_type_neq_excludes_over_the_whole_set() {
        let f = |j: serde_json::Value| -> Option<Vec<models::GlobalTaskListenerEventTypeFilterProperty>> {
            Some(vec![serde_json::from_value(j).unwrap()])
        };
        let mixed = ["creating", "completing"];
        assert!(!match_global_task_listener_event_types(
            &f(serde_json::json!({"$neq": "creating"})),
            &mixed
        ));
        assert!(match_global_task_listener_event_types(
            &f(serde_json::json!({"$neq": "assigning"})),
            &mixed
        ));
        assert!(match_global_task_listener_event_types(
            &f(serde_json::json!({"$eq": "completing"})),
            &mixed
        ));
        assert!(!match_global_task_listener_event_types(
            &f(serde_json::json!({"$eq": "completing", "$neq": "creating"})),
            &mixed
        ));
        assert!(match_global_task_listener_event_types(
            &f(serde_json::json!({"$in": ["creating"]})),
            &mixed
        ));
    }

    /// #2705 defect-class guard: an absent value is matched by every
    /// operator conjunctively, exactly as [`Ops::matches`] does.
    #[test]
    fn absent_value_applies_every_operator_conjunctively() {
        let cases = [
            (serde_json::json!({}), true),
            (serde_json::json!({"$exists": false}), true),
            (serde_json::json!({"$exists": true}), false),
            (serde_json::json!({"$exists": false, "$eq": "42"}), false),
            (serde_json::json!({"$eq": "42"}), false),
        ];
        for (json, want) in cases {
            let f: Option<models::BasicStringFilterProperty> =
                Some(serde_json::from_value(json.clone()).unwrap());
            assert_eq!(match_basic_string_opt(&f, None), want, "basic {json}");
        }
        let cases = [
            (serde_json::json!({}), true),
            (serde_json::json!({"$exists": false}), true),
            (
                serde_json::json!({"$exists": false, "$eq": "RESOLVE_INCIDENT"}),
                false,
            ),
            (serde_json::json!("RESOLVE_INCIDENT"), false),
        ];
        for (json, want) in cases {
            let f: Option<models::BatchOperationTypeFilterProperty> =
                Some(serde_json::from_value(json.clone()).unwrap());
            assert_eq!(
                match_batch_operation_type_opt(&f, None),
                want,
                "batch {json}"
            );
        }
    }

    /// #1886 defect-class guard: the equality pushdown must never narrow a
    /// search below its true result. For every filter shape, any value the
    /// spec-derived matcher accepts must be among the pushdown's candidates.
    #[test]
    fn equality_candidates_are_a_superset_of_matcher_results() {
        let filters = [
            serde_json::json!("7"),
            serde_json::json!({"$eq": "7"}),
            serde_json::json!({"$in": ["7", "8", "x"]}),
            serde_json::json!({"$eq": "7", "$in": ["7", "8"]}),
            serde_json::json!({"$neq": "7"}),
            serde_json::json!({"$exists": true}),
            serde_json::json!({"$notIn": ["7"]}),
            serde_json::json!({"$like": "7*"}),
            serde_json::json!({"$in": []}),
        ];
        let values = ["7", "8", "9", "70", "x", ""];
        for f in &filters {
            let s: Option<models::StringFilterProperty> =
                Some(serde_json::from_value(f.clone()).unwrap());
            let pik: Option<models::ProcessInstanceKeyFilterProperty> =
                serde_json::from_value(f.clone()).ok();
            let cs = string_candidates(&s);
            let cp = pik.as_ref().map(|_| process_instance_key_candidates(&pik));
            for v in values {
                if match_string(&s, v) {
                    assert!(
                        cs.as_ref().is_none_or(|c| c.iter().any(|x| x == v)),
                        "{f} {v}"
                    );
                }
                if let Some(cp) = &cp
                    && match_process_instance_key(&pik, v)
                {
                    assert!(
                        cp.as_ref().is_none_or(|c| c.iter().any(|x| x == v)),
                        "{f} {v}"
                    );
                    // Numeric conversion keeps every matchable (decimal) key.
                    let keys = key_candidates(cp.clone());
                    if let Ok(n) = v.parse::<u64>() {
                        assert!(keys.is_none_or(|k| k.contains(&n)), "{f} {v}");
                    }
                }
            }
        }
        // Selective shapes do pin the field.
        let eq: Option<models::StringFilterProperty> =
            Some(serde_json::from_value(serde_json::json!("summary")).unwrap());
        assert_eq!(string_candidates(&eq), Some(vec!["summary".to_string()]));
        assert_eq!(string_candidates(&None), None);
        assert_eq!(
            key_candidates(Some(vec!["664527".into(), "nope".into()])),
            Some(vec![664_527])
        );
    }

    #[test]
    fn string_keys_sort_numerically_and_absent_values_first() {
        // "9" < "10" numerically, though not lexicographically (#1298).
        assert!(key_sort_val("9") < key_sort_val("10"));
        assert!(key_sort_val("10") < key_sort_val("not-a-key"));
        assert!(opt_num_sort_val::<i64>(None) < opt_num_sort_val(Some(0)));
        // Full u64 key space: across the i64 signed boundary and with unequal
        // lengths in the upper half, keys still order numerically (#1298).
        let max_i64 = i64::MAX.to_string();
        assert!(key_sort_val(&max_i64) < key_sort_val("9223372036854775808"));
        assert!(key_sort_val("9223372036854775809") < key_sort_val("10000000000000000000"));
        assert!(key_sort_val("10000000000000000000") < key_sort_val(&u64::MAX.to_string()));
        assert!(key_sort_val(&u64::MAX.to_string()) < key_sort_val("not-a-key"));
        // Absence is distinct from every value: an empty key sorts before any
        // numeric key, and a missing date sorts before a pre-epoch date.
        assert_eq!(key_sort_val(""), SortVal::Null);
        assert!(key_sort_val("") < key_sort_val("0"));
        assert!(opt_num_sort_val::<i64>(None) < opt_num_sort_val(Some(-1)));
        assert!(opt_num_sort_val::<i64>(None) < opt_num_sort_val(Some(i64::MIN)));
        assert!(opt_num_sort_val(Some(-86_400_000)) < opt_num_sort_val(Some(0)));
        assert!(opt_str_sort_val(None) < opt_str_sort_val(Some("")));
        assert!(opt_str_sort_val(None) < key_sort_val("0"));
    }

    #[test]
    fn cursor_round_trips_and_is_padding_free() {
        for key in [0u64, 1, 42, 9, u64::MAX, 1_700_000_000_000] {
            let c = encode_cursor(key);
            assert_eq!(c.len(), 12, "cursor must be 12 chars: {c}");
            assert!(!c.contains('='), "cursor must be padding-free: {c}");
            assert!(
                c.chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '+' || ch == '/'),
                "cursor charset: {c}"
            );
            assert_eq!(decode_cursor(&c), Some(key));
        }
        assert_eq!(decode_cursor("not base64!!"), None);
    }

    #[test]
    fn paginate_defaults_to_100_and_clamps_limit() {
        let rows: Vec<(u64, u64)> = (0..500).map(|k| (k, k)).collect();

        // No page request -> spec default of 100, full total reported.
        let p = paginate(rows.clone(), None).unwrap();
        assert_eq!(p.items.len(), 100);
        assert_eq!(p.response.total_items, 500);

        // Explicit small limit is honored.
        let req = models::SearchQueryPageRequest::LimitPagination(models::LimitPagination {
            limit: Some(10),
        });
        let p = paginate(rows.clone(), Some(&req)).unwrap();
        assert_eq!(p.items.len(), 10);
        assert_eq!(p.response.total_items, 500);

        // Oversized limit clamps to MAX_LIMIT (10000); only 500 rows exist.
        let big: Vec<(u64, u64)> = (0..20_000).map(|k| (k, k)).collect();
        let req = models::SearchQueryPageRequest::LimitPagination(models::LimitPagination {
            limit: Some(u16::MAX),
        });
        let p = paginate(big, Some(&req)).unwrap();
        assert_eq!(p.items.len(), 10_000);
        assert_eq!(p.response.total_items, 20_000);
    }

    #[test]
    fn paginate_honours_an_explicit_zero_limit_in_every_variant() {
        // The 8.10 spec lowered every `limit` minimum to 0: an explicit zero is
        // a count-only query (empty page, `totalItems` retained), not a request
        // for the default or a single item. Only an absent limit defaults.
        let rows: Vec<(u64, u64)> = (0..5).map(|k| (k, k)).collect();
        let variants = [
            models::SearchQueryPageRequest::LimitPagination(models::LimitPagination {
                limit: Some(0),
            }),
            models::SearchQueryPageRequest::OffsetPagination(models::OffsetPagination {
                from: Some(1),
                limit: Some(0),
            }),
            models::SearchQueryPageRequest::CursorForwardPagination(
                models::CursorForwardPagination {
                    after: Some(encode_cursor(1)),
                    limit: Some(0),
                },
            ),
            models::SearchQueryPageRequest::CursorBackwardPagination(
                models::CursorBackwardPagination {
                    before: Some(encode_cursor(4)),
                    limit: Some(0),
                },
            ),
        ];
        for req in &variants {
            let p = paginate(rows.clone(), Some(req)).unwrap();
            assert!(p.items.is_empty(), "limit 0 yields no items: {req:?}");
            assert_eq!(p.response.total_items, 5, "total retained: {req:?}");
            assert_eq!(p.response.start_cursor, types::Nullable::Null);
            assert_eq!(p.response.end_cursor, types::Nullable::Null);
        }
    }

    #[test]
    fn seek_cursor_round_trips_and_rejects_malformed() {
        for id in ["", "a", "ab", "abc", "listener-ünïcode"] {
            for vals in [
                vec![],
                vec![SortVal::Null],
                vec![SortVal::Num(i128::MIN), SortVal::Str("x y".into())],
            ] {
                let c = SeekCursor {
                    vals: vals.clone(),
                    id: id.to_string(),
                };
                let s = c.encode();
                assert_eq!(s.len() % 4, 0, "{s}");
                assert!(!s.contains('='));
                assert_eq!(SeekCursor::decode(&s), Some(c));
            }
        }
        assert_eq!(SeekCursor::decode("short"), None);
        // Count boundary: 255/256/300 values round-trip losslessly.
        for n in [255usize, 256, 300] {
            let c = SeekCursor {
                vals: vec![SortVal::Num(3); n],
                id: "x".into(),
            };
            assert_eq!(SeekCursor::decode(&c.encode()), Some(c), "n={n}");
        }
        // A count larger than the payload is rejected without allocating.
        let mut forged = vec![SEEK_CURSOR_VERSION];
        forged.extend_from_slice(&u32::MAX.to_be_bytes());
        forged.push(0);
        assert_eq!(SeekCursor::decode(&base64_encode(&forged)), None);
        assert_eq!(SeekCursor::decode(&encode_cursor(7)), None);
    }

    #[test]
    fn seek_pagination_resumes_after_a_vanished_cursor_row() {
        let keys = [SortKey {
            field: "n".into(),
            descending: true,
        }];
        let rows = |ids: &[(&str, i128)]| -> Vec<(String, i128)> {
            ids.iter().map(|(i, n)| (i.to_string(), *n)).collect()
        };
        let project = |r: &(String, i128), _: &str| SortVal::Num(r.1);
        let id = |r: &(String, i128)| r.0.clone();
        let fwd = |after: Option<String>| {
            models::SearchQueryPageRequest::CursorForwardPagination(
                models::CursorForwardPagination {
                    after,
                    limit: Some(2),
                },
            )
        };
        let p1 = paginate_seek(
            rows(&[("a", 4), ("b", 3), ("c", 2), ("d", 1)]),
            Some(&fwd(None)),
            &keys,
            project,
            id,
        )
        .unwrap();
        let end = match p1.response.end_cursor {
            types::Nullable::Present(c) => c,
            types::Nullable::Null => panic!("end cursor"),
        };
        // `b` (the cursor row) is gone and `e` (sorting first) was added.
        let p2 = paginate_seek(
            rows(&[("e", 9), ("a", 4), ("c", 2), ("d", 1)]),
            Some(&fwd(Some(end))),
            &keys,
            project,
            id,
        )
        .unwrap();
        assert_eq!(
            p2.items.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
            vec!["c", "d"]
        );
        assert_eq!(p2.response.total_items, 4);
    }

    #[test]
    fn composite_cursor_round_trips_and_pages_unambiguously() {
        // A composite (u64, u64) cursor encodes to a spec-conformant 24-char,
        // padding-free base64 string and round-trips.
        for key in [(0u64, 0u64), (1, 2), (u64::MAX, 0), (7, u64::MAX), (42, 99)] {
            let c = <(u64, u64) as CursorKey>::encode(key);
            assert_eq!(c.len(), 24, "composite cursor must be 24 chars: {c}");
            assert!(!c.contains('='), "cursor must be padding-free: {c}");
            assert!(
                c.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/'),
                "cursor charset: {c}"
            );
            assert_eq!(<(u64, u64) as CursorKey>::decode(&c), Some(key));
        }
        assert_eq!(<(u64, u64) as CursorKey>::decode("short"), None);
        // A well-formed 18-byte cursor whose fixed leading bytes aren't zero is
        // rejected, so there is exactly one canonical encoding per key.
        let mut noncanonical = [0u8; 18];
        noncanonical[0] = 1;
        assert_eq!(
            <(u64, u64) as CursorKey>::decode(&base64_encode(&noncanonical)),
            None
        );

        // Rows that share a first key component must page without skip/dup: three
        // rows share message_key 5, distinguished only by the second component.
        let rows: Vec<((u64, u64), u64)> =
            vec![((5, 1), 10), ((5, 2), 20), ((5, 3), 30), ((6, 1), 40)];
        // Resume after the middle duplicate (5, 2): must yield exactly (5,3),(6,1).
        let after = <(u64, u64) as CursorKey>::encode((5, 2));
        let req = models::SearchQueryPageRequest::CursorForwardPagination(
            models::CursorForwardPagination {
                after: Some(after),
                limit: Some(10),
            },
        );
        let p = paginate(rows, Some(&req)).unwrap();
        assert_eq!(p.items, vec![30, 40], "resume must not skip or duplicate");
    }

    #[test]
    fn like_matches_wildcards() {
        assert!(like_matches("order*", "order-123"));
        assert!(like_matches("*123", "order-123"));
        assert!(like_matches("order-???", "order-123"));
        assert!(like_matches("*", "anything"));
        assert!(!like_matches("order-?", "order-12"));
        assert!(!like_matches("paid", "unpaid"));
        // Escaped metacharacters match literally.
        assert!(like_matches(r"a\*b", "a*b"));
        assert!(!like_matches(r"a\*b", "axb"));
    }

    #[test]
    fn ops_eq_in_and_exists() {
        let o = Ops {
            in_: Some(vec!["A".into(), "B".into()]),
            ..Default::default()
        };
        assert!(o.matches(Some("A")));
        assert!(!o.matches(Some("C")));

        let exists_false = Ops {
            exists: Some(false),
            ..Default::default()
        };
        assert!(exists_false.matches(None));
        assert!(!exists_false.matches(Some("x")));
    }

    #[test]
    fn match_job_key_opt_respects_absence() {
        // `$exists: false` must match a record with no job key (passed as None),
        // and reject one that has a key.
        let exists_false = Some(models::JobKeyFilterProperty::AdvancedJobKeyFilter(
            models::AdvancedJobKeyFilter {
                dollar_exists: Some(false),
                ..models::AdvancedJobKeyFilter::new()
            },
        ));
        assert!(match_job_key_opt(&exists_false, None));
        assert!(!match_job_key_opt(&exists_false, Some("42")));

        // `$exists: true` is the mirror image.
        let exists_true = Some(models::JobKeyFilterProperty::AdvancedJobKeyFilter(
            models::AdvancedJobKeyFilter {
                dollar_exists: Some(true),
                ..models::AdvancedJobKeyFilter::new()
            },
        ));
        assert!(match_job_key_opt(&exists_true, Some("42")));
        assert!(!match_job_key_opt(&exists_true, None));

        // A bare key filter never matches an absent job key.
        let bare = Some(models::JobKeyFilterProperty::JobKey(models::JobKey(
            "42".to_string(),
        )));
        assert!(match_job_key_opt(&bare, Some("42")));
        assert!(!match_job_key_opt(&bare, None));
        // No filter matches anything, present or absent.
        assert!(match_job_key_opt(&None, None));
    }
}

#[cfg(test)]
mod paginate_key_ordered_tests {
    use super::*;

    fn forward(after: Option<String>, limit: u16) -> models::SearchQueryPageRequest {
        models::SearchQueryPageRequest::CursorForwardPagination(models::CursorForwardPagination {
            after,
            limit: Some(limit),
        })
    }

    /// #2925 review: a cursor whose row vanished between pages resumes after
    /// it instead of restarting at the first row.
    #[test]
    fn resumes_after_a_removed_cursor_key() {
        let page1 = paginate_key_ordered(
            vec![(10u64, 10), (20, 20), (30, 30)],
            Some(&forward(None, 2)),
        )
        .unwrap();
        assert_eq!(page1.items, vec![10, 20]);
        let types::Nullable::Present(cursor) = page1.response.end_cursor else {
            panic!("end cursor");
        };
        // Definition 20 disappears before the next page.
        let page2 =
            paginate_key_ordered(vec![(10u64, 10), (30, 30)], Some(&forward(Some(cursor), 2)))
                .unwrap();
        assert_eq!(page2.items, vec![30]);
        assert_eq!(page2.response.total_items, 2);
    }

    #[test]
    fn present_cursor_and_no_cursor_match_paginate() {
        let rows = || vec![(1u64, 1), (2, 2), (3, 3)];
        let c = Some(encode_cursor(1));
        assert_eq!(
            paginate_key_ordered(rows(), Some(&forward(c.clone(), 5)))
                .unwrap()
                .items,
            paginate(rows(), Some(&forward(c, 5))).unwrap().items
        );
        assert_eq!(
            paginate_key_ordered(rows(), None).unwrap().items,
            vec![1, 2, 3]
        );
    }

    /// An `after` / `before` cursor this search did not issue is a 400, never
    /// the first page or an empty page — for every paginator (offset/key,
    /// key-ordered and seek) and both directions.
    #[test]
    fn every_paginator_rejects_an_invalid_cursor() {
        let fwd = |c: &str| {
            models::SearchQueryPageRequest::CursorForwardPagination(
                models::CursorForwardPagination {
                    after: Some(c.to_string()),
                    limit: Some(2),
                },
            )
        };
        let back = |c: &str| {
            models::SearchQueryPageRequest::CursorBackwardPagination(
                models::CursorBackwardPagination {
                    before: Some(c.to_string()),
                    limit: Some(2),
                },
            )
        };
        let rows = || -> Vec<(u64, u64)> { (1..=5).map(|k| (k, k)).collect() };
        let keys = [SortKey {
            field: "n".into(),
            descending: false,
        }];
        let project = |r: &(u64, u64), _: &str| SortVal::Num(i128::from(r.1));
        let id = |r: &(u64, u64)| r.0.to_string();
        // Undecodable text, and another paginator's (well-formed) cursor shape.
        let seek_cursor = SeekCursor {
            id: "1".into(),
            vals: vec![SortVal::Num(1)],
        }
        .encode();
        for bad in ["not base64!!", "", "AAAA"] {
            for (req, field) in [(fwd(bad), "after"), (back(bad), "before")] {
                let want = Err(InvalidCursor { field });
                assert_eq!(paginate(rows(), Some(&req)).map(|p| p.items), want, "{bad}");
                assert_eq!(
                    paginate_key_ordered(rows(), Some(&req)).map(|p| p.items),
                    want,
                    "{bad}"
                );
                assert_eq!(
                    paginate_seek(rows(), Some(&req), &keys, project, id).map(|p| p
                        .items
                        .into_iter()
                        .map(|r| r.1)
                        .collect::<Vec<_>>()),
                    want,
                    "{bad}"
                );
            }
        }
        for (req, field) in [(fwd(&seek_cursor), "after"), (back(&seek_cursor), "before")] {
            assert_eq!(
                paginate(rows(), Some(&req)).map(|p| p.items),
                Err(InvalidCursor { field })
            );
        }
        let key_cursor = encode_cursor(2);
        for (req, field) in [(fwd(&key_cursor), "after"), (back(&key_cursor), "before")] {
            assert_eq!(
                paginate_seek(rows(), Some(&req), &keys, project, id).map(|p| p.items.len()),
                Err(InvalidCursor { field })
            );
        }
        // A seek cursor issued for another sort (0 or 2 sort values against a
        // 1-key sort) cannot be positioned: rejected, never a restart.
        for vals in [vec![], vec![SortVal::Num(1), SortVal::Num(1)]] {
            let other = SeekCursor {
                id: "1".into(),
                vals,
            }
            .encode();
            for (req, field) in [(fwd(&other), "after"), (back(&other), "before")] {
                assert_eq!(
                    paginate_seek(rows(), Some(&req), &keys, project, id).map(|p| p.items.len()),
                    Err(InvalidCursor { field })
                );
            }
        }
        // A well-formed key cursor whose row is gone is rejected too, never a
        // restart at the first page or an empty page.
        let gone = encode_cursor(99);
        for (req, field) in [(fwd(&gone), "after"), (back(&gone), "before")] {
            assert_eq!(
                paginate(rows(), Some(&req)).map(|p| p.items),
                Err(InvalidCursor { field })
            );
        }
        // A valid cursor still pages.
        assert_eq!(
            paginate(rows(), Some(&fwd(&key_cursor))).unwrap().items,
            vec![3, 4]
        );
    }
}

#[cfg(test)]
mod pinned_reference_walk_tests {
    use super::*;

    /// Rows `(key, hasIncident)` sorted as the reference sorts them.
    fn sorted(rows: &[(u64, i64)], keys: &[SortKey]) -> Vec<(u64, (u64, i64))> {
        let mut v: Vec<(u64, i64)> = rows.to_vec();
        sort_items(&mut v, keys, |r, _| SortVal::Num(i128::from(r.1)), |r| r.0);
        v.into_iter().map(|r| (r.0, r)).collect()
    }

    fn fwd(after: Option<String>, limit: u16) -> models::SearchQueryPageRequest {
        models::SearchQueryPageRequest::CursorForwardPagination(models::CursorForwardPagination {
            after,
            limit: Some(limit),
        })
    }

    fn page(
        rows: &[(u64, i64)],
        keys: &[SortKey],
        req: &models::SearchQueryPageRequest,
    ) -> (Vec<u64>, models::SearchQueryPageResponse) {
        let p = paginate_pinned(sorted(rows, keys), Some(req), keys, "key", |_| {
            SortField::<(u64, i64)>::Num(|r| i128::from(r.1))
        })
        .expect("valid cursor");
        (p.items.iter().map(|r| r.0).collect(), p.response)
    }

    fn cursor(c: &types::Nullable<String>) -> String {
        match c {
            types::Nullable::Present(s) => s.clone(),
            types::Nullable::Null => panic!("no cursor"),
        }
    }

    /// A walk whose boundary row toggles its sort value between pages
    /// neither skips nor repeats the unchanged rows (#4638).
    #[test]
    fn a_boundary_row_toggling_between_pages_does_not_move_the_walk() {
        for descending in [false, true] {
            let keys = [SortKey {
                field: "hasIncident".into(),
                descending,
            }];
            let flag = i64::from(descending);
            let mut rows: Vec<(u64, i64)> = (1..=6)
                .map(|k| (k, if k <= 3 { flag } else { 1 - flag }))
                .collect();
            let (p1, r1) = page(&rows, &keys, &fwd(None, 2));
            assert_eq!(p1, vec![1, 2]);
            // The boundary row moves to the other end of the order.
            rows[1].1 = 1 - flag;
            let (p2, r2) = page(&rows, &keys, &fwd(Some(cursor(&r1.end_cursor)), 2));
            assert_eq!(
                p2,
                vec![3, 2],
                "row 3 is not skipped (descending={descending})"
            );
            // The key-only cursor would have resumed at row 2's new position
            // and skipped row 3: the defect this guards.
            let legacy = page(&rows, &keys, &fwd(Some(encode_cursor(2)), 2)).0;
            assert_eq!(legacy, vec![4, 5]);
            // Back again: a backward cursor naming row 2 seeks from its
            // pinned (moved) value, so rows 1..=3 all precede it.
            rows[1].1 = flag;
            let back = models::SearchQueryPageRequest::CursorBackwardPagination(
                models::CursorBackwardPagination {
                    before: Some(cursor(&r2.end_cursor)),
                    limit: Some(5),
                },
            );
            assert_eq!(page(&rows, &keys, &back).0, vec![1, 2, 3]);
            // A boundary row that is gone still resumes (no rejection).
            let (_, r3) = page(&rows, &keys, &fwd(Some(cursor(&r2.end_cursor)), 2));
            rows.retain(|r| r.0 != 4);
            // r3 starts at row 4: resume from the deleted row's cursor.
            let next = page(&rows, &keys, &fwd(Some(cursor(&r3.start_cursor)), 10)).0;
            assert_eq!(next, vec![5, 6]);
        }
    }

    /// A pin whose type its field never has cannot place the walk: the
    /// cursor is then only good for its key.
    #[test]
    fn a_mistyped_pin_resumes_at_the_row() {
        let rows: Vec<(u64, i64)> = (1..=4).map(|k| (k, k as i64)).collect();
        for descending in [false, true] {
            let keys = [SortKey {
                field: "n".into(),
                descending,
            }];
            let bad = |key: u64| {
                PinnedCursor {
                    key,
                    pins: vec![("n".to_string(), SortVal::Str("x".into()))],
                }
                .encode()
            };
            let back = models::SearchQueryPageRequest::CursorBackwardPagination(
                models::CursorBackwardPagination {
                    before: Some(bad(2)),
                    limit: Some(9),
                },
            );
            let (after, before) = if descending {
                (vec![1], vec![4, 3])
            } else {
                (vec![3, 4], vec![1])
            };
            assert_eq!(page(&rows, &keys, &fwd(Some(bad(2)), 9)).0, after);
            assert_eq!(page(&rows, &keys, &back).0, before);
            // The row a key-only cursor names must exist.
            let gone = fwd(Some(bad(9)), 9);
            let missing = paginate_pinned(sorted(&rows, &keys), Some(&gone), &keys, "key", |_| {
                SortField::<(u64, i64)>::Num(|r| i128::from(r.1))
            });
            assert!(missing.is_err());
            // The field's type is declared, not read off the rows (#4772):
            // no row has a value here, or there is no row at all.
            let absent = |rows: &[u64], req: &models::SearchQueryPageRequest| {
                let rows = rows.iter().map(|k| (*k, *k)).collect();
                paginate_pinned(rows, Some(req), &keys, "key", |_| {
                    SortField::<u64>::OptNum(|_| None)
                })
                .map(|p| p.items)
                .ok()
            };
            let next = fwd(Some(bad(2)), 9);
            assert_eq!(absent(&[1, 2, 3], &next), Some(vec![3]));
            assert_eq!(absent(&[1, 2, 3], &back), Some(vec![1]));
            assert_eq!(absent(&[], &next), None);
        }
    }

    /// Key order never moves, so it keeps plain key cursors.
    #[test]
    fn key_sorts_keep_key_cursors() {
        let rows: Vec<(u64, i64)> = (1..=3).map(|k| (k, 0)).collect();
        let key = |f: &str| SortKey {
            field: f.into(),
            descending: false,
        };
        for keys in [vec![], vec![key("key")], vec![key("key"), key("b")]] {
            let (_, r) = page(&rows, &keys, &fwd(None, 2));
            assert_eq!(cursor(&r.end_cursor), encode_cursor(2));
        }
    }

    /// Every page of a multi-key sort over a composite entity key resumes
    /// at its pinned position, forward and backward, for every direction mix
    /// (#4718): the boundary row's second value changes between the pages.
    #[test]
    fn multi_key_and_composite_walks_do_not_move() {
        type Row = ((u64, u64), i64, i64);
        let run = |rows: &[Row], keys: &[SortKey], req: &models::SearchQueryPageRequest| {
            let field = |f: &str| {
                SortField::<Row>::Num(if f == "a" {
                    |r| i128::from(r.1)
                } else {
                    |r| i128::from(r.2)
                })
            };
            let project = |r: &Row, f: &str| field(f).value(r);
            let mut v = rows.to_vec();
            sort_items(&mut v, keys, project, |r| r.0);
            let sorted = v.into_iter().map(|r| (r.0, r)).collect();
            let p = paginate_pinned(sorted, Some(req), keys, "", field).expect("valid cursor");
            let ids: Vec<(u64, u64)> = p.items.iter().map(|r| r.0).collect();
            (ids, p.response)
        };
        for (da, db) in [(false, false), (false, true), (true, false), (true, true)] {
            let keys = [
                SortKey {
                    field: "a".into(),
                    descending: da,
                },
                SortKey {
                    field: "b".into(),
                    descending: db,
                },
            ];
            let mut rows: Vec<Row> = (1..=8u64)
                .map(|i| ((i % 2, i), i64::from(i > 4), i as i64 / 3))
                .collect();
            let all = run(&rows, &keys, &fwd(None, 100)).0;
            for cut in 1..all.len() {
                for far in [-100, 100] {
                    let limit = u16::try_from(cut).expect("small");
                    let (_, r1) = run(&rows, &keys, &fwd(None, limit));
                    let at = rows
                        .iter()
                        .position(|r| r.0 == all[cut - 1])
                        .expect("boundary");
                    let was = rows[at];
                    rows[at].2 = far;
                    let not_moved = |ids: Vec<(u64, u64)>| -> Vec<(u64, u64)> {
                        ids.into_iter().filter(|k| *k != was.0).collect()
                    };
                    let after = fwd(Some(cursor(&r1.end_cursor)), 100);
                    assert_eq!(not_moved(run(&rows, &keys, &after).0), all[cut..]);
                    let before = models::SearchQueryPageRequest::CursorBackwardPagination(
                        models::CursorBackwardPagination {
                            before: Some(cursor(&r1.end_cursor)),
                            limit: Some(100),
                        },
                    );
                    assert_eq!(not_moved(run(&rows, &keys, &before).0), all[..cut - 1]);
                    rows[at] = was;
                }
            }
        }
    }
}
