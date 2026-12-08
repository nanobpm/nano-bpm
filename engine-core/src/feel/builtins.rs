//! The FEEL builtin function library (feel-scala standard library plus the
//! Camunda extensions used by Zeebe), implemented dependency-free.

use std::collections::BTreeMap;

use super::error::FeelError;
use super::eval::compare;
use super::regex::{Regex, RegexError, STEP_BUDGET};
use super::temporal::{civil_from_days, Date, DateTime, DtDuration, Time, YmDuration};
use super::value::{FeelVal, Range};

/// The canonical names of every builtin we recognise.
const BUILTINS: &[&str] = &[
    // conversion
    "string",
    "number",
    "context",
    "get value",
    "get entries",
    "date",
    "time",
    "date and time",
    "duration",
    "years and months duration",
    "from json",
    "to json",
    // boolean
    "not",
    // string
    "substring",
    "string length",
    "upper case",
    "lower case",
    "substring before",
    "substring after",
    "contains",
    "starts with",
    "ends with",
    "matches",
    "replace",
    "split",
    "string join",
    "trim",
    "extract",
    "uuid",
    "to base64",
    "from base64",
    // list
    "list contains",
    "count",
    "min",
    "max",
    "sum",
    "product",
    "mean",
    "median",
    "stddev",
    "mode",
    "all",
    "any",
    "sublist",
    "append",
    "concatenate",
    "insert before",
    "remove",
    "reverse",
    "index of",
    "union",
    "distinct values",
    "duplicate values",
    "flatten",
    "sort",
    "is empty",
    "partition",
    "and",
    "or",
    // numeric
    "decimal",
    "floor",
    "ceiling",
    "abs",
    "modulo",
    "sqrt",
    "log",
    "exp",
    "even",
    "odd",
    "round up",
    "round down",
    "round half up",
    "round half down",
    "random number",
    // context
    "context put",
    "context merge",
    "put",
    "put all",
    "get or else",
    "is defined",
    // boolean
    "assert",
    // temporal
    "now",
    "today",
    "day of week",
    "day of year",
    "week of year",
    "month of year",
    "last day of month",
    // range / interval (Allen's algebra)
    "before",
    "after",
    "meets",
    "met by",
    "overlaps",
    "overlaps before",
    "overlaps after",
    "finishes",
    "finished by",
    "includes",
    "during",
    "starts",
    "started by",
    "coincides",
    // misc extensions
    "is blank",
    // Camunda agentic extension — tags a value as AI-generated; the FEEL engine
    // simply returns the value unchanged (the description/type/schema/options
    // metadata is consumed by the connector/job worker, not here).
    "fromAi",
    // Zeebe extension (`FeelFunctionProvider`): builds a `timeCycle` string.
    "cycle",
];

pub fn is_builtin(name: &str) -> bool {
    BUILTINS.contains(&name)
}

/// Whether `prefix` is a builtin name or a word-prefix of one (used by the
/// parser to decide whether to keep joining multi-word names across the `and`
/// keyword, e.g. `date and time`).
pub fn name_prefix(prefix: &str) -> bool {
    let with_space = format!("{prefix} ");
    BUILTINS
        .iter()
        .any(|b| **b == *prefix || b.starts_with(&with_space))
}

pub fn canonical(name: &str) -> &'static str {
    BUILTINS.iter().find(|b| **b == name).copied().unwrap_or("")
}

/// Ordered parameter names for the builtins that are commonly invoked with
/// named arguments. Returning `None` means named arguments are unsupported.
pub fn params(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "substring" => &["string", "start position", "length"],
        "contains" => &["string", "match"],
        "starts with" => &["string", "match"],
        "ends with" => &["string", "match"],
        "matches" => &["input", "pattern", "flags"],
        "replace" => &["input", "pattern", "replacement", "flags"],
        "split" => &["string", "delimiter"],
        "list contains" => &["list", "element"],
        "sublist" => &["list", "start position", "length"],
        "string length" => &["string"],
        "upper case" => &["string"],
        "lower case" => &["string"],
        "string join" => &["list", "delimiter"],
        "get value" => &["context", "key"],
        "get or else" => &["value", "default"],
        "round up" | "round down" | "round half up" | "round half down" => &["n", "scale"],
        "fromAi" => &["value", "description", "type", "schema", "options"],
        "cycle" => &["repetitions", "interval"],
        _ => return None,
    })
}

/// Zeebe's `cycle` FEEL function (`FeelFunctionProvider`, #1878):
/// `cycle(interval)` → `"R/<interval>"`, `cycle(repetitions, interval)` →
/// `"R<n>/<interval>"` (a `null` count is unbounded, a fractional count is
/// truncated as Java's `intValue`). `interval` is a days-time or
/// years-months duration; any other argument yields `null` (Zeebe returns a
/// `ValError`, which FEEL surfaces as `null`).
fn cycle_builtin(args: &[FeelVal]) -> FeelVal {
    let interval = |v: &FeelVal| match v {
        FeelVal::DtDur(d) => Some(d.format()),
        FeelVal::YmDur(d) => Some(d.format()),
        _ => None,
    };
    let text = match args {
        [d] => interval(d).map(|d| format!("R/{d}")),
        [FeelVal::Null, d] => interval(d).map(|d| format!("R/{d}")),
        // Java `intValue()`: truncate, then narrow to signed 32 bits.
        [FeelVal::Int(n), d] => interval(d).map(|d| format!("R{}/{d}", *n as i32)),
        [FeelVal::Double(n), d] if n.is_finite() => {
            interval(d).map(|d| format!("R{}/{d}", (n.trunc() as i128) as i32))
        }
        _ => None,
    };
    text.map(FeelVal::Str).unwrap_or(FeelVal::Null)
}

fn arg(args: &[FeelVal], i: usize) -> FeelVal {
    args.get(i).cloned().unwrap_or(FeelVal::Null)
}

fn want_num(v: &FeelVal, ctx: &str) -> Result<f64, FeelError> {
    v.as_f64()
        .ok_or_else(|| FeelError(format!("{ctx}: expected a number, got {}", v.type_name())))
}

fn want_str(v: &FeelVal, ctx: &str) -> Result<String, FeelError> {
    match v {
        FeelVal::Str(s) => Ok(s.clone()),
        _ => Err(FeelError(format!(
            "{ctx}: expected a string, got {}",
            v.type_name()
        ))),
    }
}

/// A list argument. DMN treats a scalar as a singleton list in a list context
/// (the same coercion `eval_index` applies to its target, eval.rs), so a
/// non-list value is wrapped rather than rejected — `list contains("f8",
/// "f8")` is `true`, never "expected a list, got string" (#1755: a route
/// variable dereferenced to its single-entry head choice is a bare scalar).
/// `null` alone stays an error: an absent value is not an empty list.
fn want_list(v: &FeelVal, ctx: &str) -> Result<Vec<FeelVal>, FeelError> {
    match v {
        FeelVal::List(items) => Ok(items.clone()),
        FeelVal::Null => Err(FeelError(format!(
            "{ctx}: expected a list, got {}",
            v.type_name()
        ))),
        scalar => Ok(vec![scalar.clone()]),
    }
}

/// A list argument that also accepts variadic scalar arguments (FEEL allows
/// `sum(1,2,3)` as well as `sum([1,2,3])`). Borrowed, never copied: the
/// aggregates only read their items, so an uncharged deep copy of a large
/// list here would bypass the #2390 scratch budget.
fn list_or_varargs(args: &[FeelVal]) -> &[FeelVal] {
    if args.len() == 1 {
        if let Some(FeelVal::List(items)) = args.first() {
            return items;
        }
    }
    args
}

pub fn call(
    name: &str,
    args: Vec<FeelVal>,
    ctx: &mut super::eval::Ctx,
) -> Result<FeelVal, FeelError> {
    use FeelVal::*;
    match name {
        // --- conversion ---
        "string" => Ok(arg(&args, 0).to_feel_string().map(Str).unwrap_or(Null)),
        "number" => number_from(&args, ctx),
        "context" => context_from(&arg(&args, 0)),
        "get value" => Ok(match (arg(&args, 0), arg(&args, 1)) {
            (Context(m), Str(k)) => m.get(&k).cloned().unwrap_or(Null),
            _ => Null,
        }),
        "get entries" => Ok(match arg(&args, 0) {
            Context(m) => List(
                m.into_iter()
                    .map(|(k, v)| {
                        let mut e = BTreeMap::new();
                        e.insert("key".to_string(), Str(k));
                        e.insert("value".to_string(), v);
                        Context(e)
                    })
                    .collect(),
            ),
            _ => Null,
        }),
        "date" => date_builtin(&args),
        "time" => time_builtin(&args),
        "date and time" => datetime_builtin(&args),
        "duration" => Ok(parse_duration(&want_str(&arg(&args, 0), "duration")?).unwrap_or(Null)),
        "years and months duration" => years_months_between(&arg(&args, 0), &arg(&args, 1)),
        "cycle" => Ok(cycle_builtin(&args)),
        "from json" => {
            let s = want_str(&arg(&args, 0), "from json")?;
            if super::env::bounded() {
                // The decoder copies the text into a char buffer (at most one
                // char per byte) before scanning it: charge both (#2604).
                ctx.budget.charge(s.len())?;
            }
            charge_scan(ctx, &s)?;
            Ok(from_json(&s).unwrap_or(Null))
        }
        "to json" => Ok(Str(to_json(&arg(&args, 0)))),

        // --- boolean ---
        "not" => Ok(match arg(&args, 0) {
            Bool(b) => Bool(!b),
            _ => Null,
        }),

        // --- string ---
        "substring" => substring(&args),
        "string length" => Ok(Int(
            want_str(&arg(&args, 0), "string length")?.chars().count() as i64,
        )),
        "upper case" => Ok(Str(want_str(&arg(&args, 0), "upper case")?.to_uppercase())),
        "lower case" => Ok(Str(want_str(&arg(&args, 0), "lower case")?.to_lowercase())),
        "substring before" => {
            let s = want_str(&arg(&args, 0), "substring before")?;
            let m = want_str(&arg(&args, 1), "substring before")?;
            Ok(Str(match s.find(&m) {
                Some(i) => s[..i].to_string(),
                None => String::new(),
            }))
        }
        "substring after" => {
            let s = want_str(&arg(&args, 0), "substring after")?;
            let m = want_str(&arg(&args, 1), "substring after")?;
            Ok(Str(match s.find(&m) {
                Some(i) => s
                    .get(i.saturating_add(m.len())..)
                    .unwrap_or_default()
                    .to_string(),
                None => String::new(),
            }))
        }
        "contains" => Ok(Bool(
            want_str(&arg(&args, 0), "contains")?.contains(&want_str(&arg(&args, 1), "contains")?),
        )),
        "starts with" => Ok(Bool(
            want_str(&arg(&args, 0), "starts with")?
                .starts_with(&want_str(&arg(&args, 1), "starts with")?),
        )),
        "ends with" => Ok(Bool(
            want_str(&arg(&args, 0), "ends with")?
                .ends_with(&want_str(&arg(&args, 1), "ends with")?),
        )),
        "matches" => {
            let input = want_str(&arg(&args, 0), "matches")?;
            let pattern = want_str(&arg(&args, 1), "matches")?;
            let flags = match arg(&args, 2) {
                Str(f) => f,
                _ => String::new(),
            };
            let re = compile_regex(ctx, &pattern, &flags)?;
            let found = regex_run(ctx, &pattern, |steps| re.is_match(&input, steps))?;
            Ok(Bool(found))
        }
        "replace" => {
            let input = want_str(&arg(&args, 0), "replace")?;
            let pattern = want_str(&arg(&args, 1), "replace")?;
            let replacement = want_str(&arg(&args, 2), "replace")?;
            let flags = match arg(&args, 3) {
                Str(f) => f,
                _ => String::new(),
            };
            let re = compile_regex(ctx, &pattern, &flags)?;
            Ok(Str(regex_run(ctx, &pattern, |steps| {
                re.replace_all(&input, &replacement, steps)
            })?))
        }
        "split" => {
            let input = want_str(&arg(&args, 0), "split")?;
            let pattern = want_str(&arg(&args, 1), "split")?;
            let re = compile_regex(ctx, &pattern, "")?;
            Ok(List(
                regex_run(ctx, &pattern, |steps| re.split(&input, steps))?
                    .into_iter()
                    .map(Str)
                    .collect(),
            ))
        }
        "string join" => string_join(&args, ctx),
        "trim" => {
            let s = want_str(&arg(&args, 0), "trim")?;
            charge_scan(ctx, &s)?;
            Ok(Str(s.trim().to_string()))
        }
        "extract" => {
            let input = want_str(&arg(&args, 0), "extract")?;
            let pattern = want_str(&arg(&args, 1), "extract")?;
            let re = compile_regex(ctx, &pattern, "")?;
            Ok(List(
                regex_run(ctx, &pattern, |steps| re.find_all(&input, steps))?
                    .into_iter()
                    .map(Str)
                    .collect(),
            ))
        }
        "uuid" => Ok(Str(uuid_v4()?)),
        "to base64" => Ok(Str(base64_encode(
            want_str(&arg(&args, 0), "to base64")?.as_bytes(),
        ))),
        "from base64" => Ok(base64_decode(&want_str(&arg(&args, 0), "from base64")?)
            .and_then(|b| String::from_utf8(b).ok())
            .map(Str)
            .unwrap_or(Null)),

        // --- list ---
        "list contains" => {
            let list = want_list(&arg(&args, 0), "list contains")?;
            let e = arg(&args, 1);
            let mut found = false;
            for x in &list {
                if super::eval::feel_eq(x, &e, &mut ctx.budget)? {
                    found = true;
                    break;
                }
            }
            Ok(Bool(found))
        }
        "count" => Ok(Int(want_list(&arg(&args, 0), "count")?.len() as i64)),
        "min" => reduce_num(list_or_varargs(&args), "min", |a, b| a.min(b)),
        "max" => reduce_num(list_or_varargs(&args), "max", |a, b| a.max(b)),
        "sum" => {
            let items = list_or_varargs(&args);
            let mut total = 0.0;
            for it in items {
                total += want_num(it, "sum")?;
            }
            Ok(FeelVal::num(total))
        }
        "product" => {
            let items = list_or_varargs(&args);
            if items.is_empty() {
                return Ok(Null);
            }
            let mut total = 1.0;
            for it in items {
                total *= want_num(it, "product")?;
            }
            Ok(FeelVal::num(total))
        }
        "mean" => {
            let items = list_or_varargs(&args);
            if items.is_empty() {
                return Ok(Null);
            }
            let mut total = 0.0;
            for it in items {
                total += want_num(it, "mean")?;
            }
            Ok(FeelVal::num(total / items.len() as f64))
        }
        "median" => median(list_or_varargs(&args), ctx),
        "stddev" => stddev(list_or_varargs(&args), ctx),
        "mode" => mode(list_or_varargs(&args), ctx),
        "all" | "and" => bool_reduce(list_or_varargs(&args), true),
        "any" | "or" => bool_reduce(list_or_varargs(&args), false),
        "sublist" => sublist(&args),
        "append" => {
            let mut list = want_list(&arg(&args, 0), "append")?;
            list.extend(args.into_iter().skip(1));
            Ok(List(list))
        }
        "concatenate" => {
            let mut out = Vec::new();
            for a in &args {
                out.extend(want_list(a, "concatenate")?);
            }
            Ok(List(out))
        }
        "insert before" => {
            let mut list = want_list(&arg(&args, 0), "insert before")?;
            let pos = want_num(&arg(&args, 1), "insert before")? as i64;
            let item = arg(&args, 2);
            let idx = usize::try_from(pos.saturating_sub(1).max(0))
                .unwrap_or(usize::MAX)
                .min(list.len());
            list.insert(idx, item);
            Ok(List(list))
        }
        "remove" => {
            let mut list = want_list(&arg(&args, 0), "remove")?;
            let pos = (want_num(&arg(&args, 1), "remove")? as i64).saturating_sub(1);
            if let Ok(pos) = usize::try_from(pos) {
                if pos < list.len() {
                    list.remove(pos);
                }
            }
            Ok(List(list))
        }
        "reverse" => {
            let mut list = want_list(&arg(&args, 0), "reverse")?;
            list.reverse();
            Ok(List(list))
        }
        "index of" => {
            let list = want_list(&arg(&args, 0), "index of")?;
            let m = arg(&args, 1);
            let mut out: Vec<FeelVal> = Vec::new();
            for (i, x) in list.iter().enumerate() {
                if super::eval::feel_eq(x, &m, &mut ctx.budget)? {
                    out.push(Int((i as i64).saturating_add(1)));
                }
            }
            Ok(List(out))
        }
        "union" => {
            let mut out: Vec<FeelVal> = Vec::new();
            for a in &args {
                for x in want_list(a, "union")? {
                    // The membership scan is quadratic: charge it (#2301).
                    ctx.budget.work(out.len())?;
                    if !contains_eq(&out, &x, ctx)? {
                        out.push(x);
                    }
                }
            }
            Ok(List(out))
        }
        "distinct values" => {
            let list = want_list(&arg(&args, 0), "distinct values")?;
            let mut out: Vec<FeelVal> = Vec::new();
            for x in list {
                ctx.budget.work(out.len())?;
                if !contains_eq(&out, &x, ctx)? {
                    out.push(x);
                }
            }
            Ok(List(out))
        }
        "duplicate values" => {
            let list = want_list(&arg(&args, 0), "duplicate values")?;
            let mut out: Vec<FeelVal> = Vec::new();
            for x in &list {
                ctx.budget.work(list.len().saturating_add(out.len()))?;
                let mut n = 0usize;
                for y in &list {
                    if super::eval::feel_eq(x, y, &mut ctx.budget)? {
                        n = n.saturating_add(1);
                    }
                }
                if n > 1 && !contains_eq(&out, x, ctx)? {
                    out.push(x.clone());
                }
            }
            Ok(List(out))
        }
        "flatten" => {
            let mut out = Vec::new();
            flatten(&arg(&args, 0), &mut out);
            Ok(List(out))
        }
        "sort" => sort(&args, ctx),
        "is empty" => Ok(Bool(want_list(&arg(&args, 0), "is empty")?.is_empty())),
        "partition" => partition(&args),

        // --- numeric ---
        "decimal" => {
            let n = want_num(&arg(&args, 0), "decimal")?;
            let scale = want_num(&arg(&args, 1), "decimal")? as i32;
            let mode = match args.get(2) {
                Some(v) => rounding_mode(&want_str(v, "decimal")?)?,
                None => RoundMode::HalfEven,
            };
            Ok(FeelVal::num(round_scale(n, scale, mode)))
        }
        "floor" => {
            let n = want_num(&arg(&args, 0), "floor")?;
            match args.get(1) {
                Some(v) => {
                    let scale = want_num(v, "floor")? as i32;
                    let f = pow10(scale);
                    Ok(FeelVal::num((n * f).floor() / f))
                }
                None => Ok(FeelVal::num(n.floor())),
            }
        }
        "ceiling" => {
            let n = want_num(&arg(&args, 0), "ceiling")?;
            match args.get(1) {
                Some(v) => {
                    let scale = want_num(v, "ceiling")? as i32;
                    let f = pow10(scale);
                    Ok(FeelVal::num((n * f).ceil() / f))
                }
                None => Ok(FeelVal::num(n.ceil())),
            }
        }
        "abs" => match arg(&args, 0) {
            // The most negative duration has no positive twin: `null`.
            YmDur(d) => Ok(d
                .months
                .checked_abs()
                .map_or(Null, |m| YmDur(YmDuration::new(m)))),
            DtDur(d) => Ok(d
                .nanos
                .checked_abs()
                .map_or(Null, |n| DtDur(DtDuration::from_nanos(n)))),
            v => Ok(FeelVal::num(want_num(&v, "abs")?.abs())),
        },
        "modulo" => {
            let a = want_num(&arg(&args, 0), "modulo")?;
            let b = want_num(&arg(&args, 1), "modulo")?;
            if b == 0.0 {
                Ok(Null)
            } else {
                Ok(FeelVal::num(a - b * (a / b).floor()))
            }
        }
        "sqrt" => {
            let n = want_num(&arg(&args, 0), "sqrt")?;
            Ok(if n < 0.0 {
                Null
            } else {
                FeelVal::num(n.sqrt())
            })
        }
        "log" => Ok(FeelVal::num(libm::log(want_num(&arg(&args, 0), "log")?))),
        "exp" => Ok(FeelVal::num(libm::exp(want_num(&arg(&args, 0), "exp")?))),
        "even" => Ok(Bool(want_num(&arg(&args, 0), "even")? as i64 % 2 == 0)),
        "odd" => Ok(Bool(want_num(&arg(&args, 0), "odd")? as i64 % 2 != 0)),
        "round up" => round_builtin(&args, RoundMode::Up),
        "round down" => round_builtin(&args, RoundMode::Down),
        "round half up" => round_builtin(&args, RoundMode::HalfUp),
        "round half down" => round_builtin(&args, RoundMode::HalfDown),
        "random number" => Ok(Double(rand_unit()?)),

        // --- context ---
        "context put" | "put" => context_put(&args),
        "context merge" | "put all" => {
            let mut out = BTreeMap::new();
            for a in list_or_varargs(&args) {
                if let Context(m) = a {
                    // Every entry (key bytes and deep value) is copied: charge
                    // it before cloning (#2390).
                    if super::env::bounded() {
                        ctx.budget.charge_frame(m)?;
                    }
                    out.extend(m.iter().map(|(k, v)| (k.clone(), v.clone())));
                }
            }
            Ok(Context(out))
        }
        "get or else" => Ok(match arg(&args, 0) {
            Null => arg(&args, 1),
            v => v,
        }),
        "is defined" => Ok(Bool(!matches!(arg(&args, 0), Null))),
        "assert" => assert_builtin(&args),

        // --- temporal ---
        "now" => Ok(DateTime(now_datetime("now")?)),
        "today" => Ok(Date(now_datetime("today")?.date)),
        "day of week" => Ok(with_date(&arg(&args, 0), |d| {
            name_at(&WEEKDAYS, d.weekday())
        })),
        "day of year" => Ok(with_date(&arg(&args, 0), |d| Int(d.day_of_year() as i64))),
        "week of year" => Ok(with_date(&arg(&args, 0), |d| Int(d.week_of_year() as i64))),
        "month of year" => Ok(with_date(&arg(&args, 0), |d| name_at(&MONTHS, d.month))),
        "last day of month" => Ok(with_date(&arg(&args, 0), |d| {
            let last = days_in(d.year, d.month);
            match super::temporal::Date::new(d.year, d.month, last) {
                Some(date) => Date(date),
                None => Null,
            }
        })),

        // --- misc ---
        "is blank" => Ok(Bool(match arg(&args, 0) {
            Str(s) => {
                charge_scan(ctx, &s)?;
                s.trim().is_empty()
            }
            Null => true,
            _ => false,
        })),

        // --- range / interval (Allen's algebra) ---
        "before" | "after" | "meets" | "met by" | "overlaps" | "overlaps before"
        | "overlaps after" | "finishes" | "finished by" | "includes" | "during" | "starts"
        | "started by" | "coincides" => Ok(interval(name, &arg(&args, 0), &arg(&args, 1))),

        // --- Camunda agentic extension ---
        // `fromAi(value, description?, type?, schema?, options?)` tags a value as
        // AI-generated. The FEEL engine returns the value unchanged; the remaining
        // arguments are metadata the connector/job worker uses to build the tool
        // schema advertised to the model.
        "fromAi" => Ok(arg(&args, 0)),

        other => Err(FeelError(format!("unknown function '{other}'"))),
    }
}

// --- helpers ----------------------------------------------------------------

const WEEKDAYS: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];
const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

fn days_in(y: i32, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29,
        2 => 28,
        _ => 30,
    }
}

fn with_date(v: &FeelVal, f: impl Fn(&Date) -> FeelVal) -> FeelVal {
    match v {
        FeelVal::Date(d) => f(d),
        FeelVal::DateTime(dt) => f(&dt.date),
        _ => FeelVal::Null,
    }
}

fn reduce_num(
    items: &[FeelVal],
    ctx: &str,
    f: impl Fn(f64, f64) -> f64,
) -> Result<FeelVal, FeelError> {
    if items.is_empty() {
        return Ok(FeelVal::Null);
    }
    let Some((first, rest)) = items.split_first() else {
        return Ok(FeelVal::Null);
    };
    let mut acc = want_num(first, ctx)?;
    for it in rest {
        acc = f(acc, want_num(it, ctx)?);
    }
    Ok(FeelVal::num(acc))
}

fn bool_reduce(items: &[FeelVal], all: bool) -> Result<FeelVal, FeelError> {
    let mut result = all;
    for it in items {
        match it {
            FeelVal::Bool(b) => {
                if all {
                    result &= b;
                } else {
                    result |= b;
                }
            }
            FeelVal::Null => {}
            other => {
                return Err(FeelError(format!(
                    "{}: expected booleans, got {}",
                    if all { "all" } else { "any" },
                    other.type_name()
                )))
            }
        }
    }
    Ok(FeelVal::Bool(result))
}

/// Charges a linear scan of `s` (a whitespace strip or a parse) to the step
/// budget under the #2390 bounds, so a large whitespace-padded string cannot
/// be rescanned for free by a builtin whose result is a scalar or a short
/// string (#2604).
fn charge_scan(ctx: &mut super::eval::Ctx, s: &str) -> Result<(), FeelError> {
    if super::env::bounded() {
        ctx.budget.work(s.len())?;
    }
    Ok(())
}

fn median(items: &[FeelVal], ctx: &mut super::eval::Ctx) -> Result<FeelVal, FeelError> {
    if items.is_empty() {
        return Ok(FeelVal::Null);
    }
    if super::env::bounded() {
        // Charge the numeric buffer and the sort scratch before allocating
        // either, so a near-budget input fails without the allocation (#2390).
        ctx.budget
            .charge(items.len().saturating_add(sort_scratch(items.len())))?;
    }
    let nums: Vec<f64> = items
        .iter()
        .map(|v| want_num(v, "median"))
        .collect::<Result<_, _>>()?;
    let nums = if super::env::bounded() {
        median_sort_bounded(nums, ctx)?
    } else {
        legacy_median_sort(nums)
    };
    let mid = nums.len() / 2;
    Ok(match (nums.len() % 2 == 1, mid.checked_sub(1)) {
        (true, _) => nums.get(mid).copied().map_or(FeelVal::Null, FeelVal::num),
        (false, Some(lo)) => match (nums.get(lo), nums.get(mid)) {
            (Some(a), Some(b)) => FeelVal::num((a + b) / 2.0),
            _ => FeelVal::Null,
        },
        (false, None) => FeelVal::Null,
    })
}

fn stddev(items: &[FeelVal], ctx: &mut super::eval::Ctx) -> Result<FeelVal, FeelError> {
    let n = items.len();
    if n < 2 {
        return Ok(FeelVal::Null);
    }
    if super::env::bounded() {
        // Charge the numeric buffer before allocating it (#2390).
        ctx.budget.charge(n)?;
    }
    let nums: Vec<f64> = items
        .iter()
        .map(|v| want_num(v, "stddev"))
        .collect::<Result<_, _>>()?;
    let mean = nums.iter().sum::<f64>() / n as f64;
    let var = nums.iter().map(|x| (x - mean) * (x - mean)).sum::<f64>() / (n as f64 - 1.0);
    Ok(FeelVal::num(var.sqrt()))
}

fn mode(items: &[FeelVal], ctx: &mut super::eval::Ctx) -> Result<FeelVal, FeelError> {
    if items.is_empty() {
        return Ok(FeelVal::List(Vec::new()));
    }
    if super::env::bounded() {
        // Charge the numeric buffer and the counts table (up to one entry
        // per item) before allocating either (#2390).
        ctx.budget.charge(items.len().saturating_mul(2))?;
    }
    let nums: Vec<f64> = items
        .iter()
        .map(|v| want_num(v, "mode"))
        .collect::<Result<_, _>>()?;
    let mut counts: Vec<(f64, usize)> = Vec::new();
    for &x in &nums {
        // The count scan is quadratic: charge it (#2301).
        ctx.budget.work(counts.len())?;
        if let Some(entry) = counts.iter_mut().find(|(v, _)| *v == x) {
            entry.1 = entry.1.saturating_add(1);
        } else {
            counts.push((x, 1));
        }
    }
    let max = counts.iter().map(|(_, c)| *c).max().unwrap_or(0);
    if super::env::bounded() {
        // The modes buffer (up to one per distinct value) and its sort
        // scratch are charged before allocating either (#2604); the result
        // list itself is charged by the caller.
        let distinct = counts.iter().filter(|(_, c)| *c == max).count();
        ctx.budget
            .charge(distinct.saturating_add(sort_scratch(distinct)))?;
        let modes: Vec<f64> = counts
            .into_iter()
            .filter(|(_, c)| *c == max)
            .map(|(v, _)| v)
            .collect();
        let modes = merge_sort(modes, |a, b| {
            ctx.budget.work(1)?;
            Ok(a.partial_cmp(b) == Some(std::cmp::Ordering::Less))
        })?;
        return Ok(FeelVal::List(modes.into_iter().map(FeelVal::num).collect()));
    }
    let mut modes: Vec<f64> = counts
        .into_iter()
        .filter(|(_, c)| *c == max)
        .map(|(v, _)| v)
        .collect();
    modes.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    Ok(FeelVal::List(modes.into_iter().map(FeelVal::num).collect()))
}

fn sublist(args: &[FeelVal]) -> Result<FeelVal, FeelError> {
    let list = want_list(&arg(args, 0), "sublist")?;
    let start = want_num(&arg(args, 1), "sublist")? as i64;
    let len = i64::try_from(list.len()).unwrap_or(i64::MAX);
    let from = if start > 0 {
        start.saturating_sub(1)
    } else if start < 0 {
        len.saturating_add(start)
    } else {
        return Ok(FeelVal::List(Vec::new()));
    };
    if from < 0 || from >= len {
        return Ok(FeelVal::List(Vec::new()));
    }
    let count = match args.get(2) {
        Some(v) => want_num(v, "sublist")? as i64,
        None => len.saturating_sub(from),
    };
    let to = from.saturating_add(count).min(len).max(from);
    let (from, to) = (
        usize::try_from(from).unwrap_or(0),
        usize::try_from(to).unwrap_or(0),
    );
    Ok(FeelVal::List(
        list.get(from..to).unwrap_or_default().to_vec(),
    ))
}

fn flatten(v: &FeelVal, out: &mut Vec<FeelVal>) {
    match v {
        FeelVal::List(items) => {
            for it in items {
                flatten(it, out);
            }
        }
        other => out.push(other.clone()),
    }
}

fn string_join(args: &[FeelVal], ctx: &mut super::eval::Ctx) -> Result<FeelVal, FeelError> {
    let list = want_list(&arg(args, 0), "string join")?;
    let sep = match args.get(1) {
        Some(FeelVal::Str(s)) => s.clone(),
        _ => String::new(),
    };
    let mut parts = Vec::new();
    for it in list {
        match it {
            FeelVal::Str(s) => parts.push(s),
            FeelVal::Null => {}
            other => {
                return Err(FeelError(format!(
                    "string join: expected strings, got {}",
                    other.type_name()
                )))
            }
        }
    }
    // Preflight the joined size against the allocation budget before `join`
    // allocates it: a long separator amplifies by the part count (#2301).
    let seps = parts.len().saturating_sub(1).saturating_mul(sep.len());
    let total = parts
        .iter()
        .fold(seps, |acc, p| acc.saturating_add(p.len()));
    ctx.budget.charge(total)?;
    Ok(FeelVal::Str(parts.join(&sep)))
}

/// `median`'s sort under the #2390 bounds: charged per comparison like
/// `sort`, and total (`f64::total_cmp`, merge sort).
/// The buffer and scratch are charged by the caller, [`median`].
fn median_sort_bounded(nums: Vec<f64>, ctx: &mut super::eval::Ctx) -> Result<Vec<f64>, FeelError> {
    merge_sort(nums, |a, b| {
        ctx.budget.work(1)?;
        Ok(a.total_cmp(b) == std::cmp::Ordering::Less)
    })
}

/// `median`'s sort before #2390, kept verbatim for legacy entries so a
/// mixed-version cluster reaches identical results (see
/// [`crate::model::InputBounds::Legacy`]).
fn legacy_median_sort(mut nums: Vec<f64>) -> Vec<f64> {
    nums.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    nums
}

/// `sort` before #2390, kept verbatim for legacy entries (see
/// [`crate::model::InputBounds::Legacy`]): uncharged comparisons and
/// `slice::sort_by`, whose order on a non-total comparator differs from the
/// bounded merge sort.
fn legacy_sort(args: &[FeelVal], ctx: &mut super::eval::Ctx) -> Result<FeelVal, FeelError> {
    let mut list = want_list(&arg(args, 0), "sort")?;
    match args.get(1) {
        Some(FeelVal::Function(f)) => {
            let f = f.clone();
            let mut cmp_err = None;
            list.sort_by(|a, b| {
                if cmp_err.is_some() {
                    return std::cmp::Ordering::Equal;
                }
                match super::eval::apply(&f, vec![a.clone(), b.clone()], ctx) {
                    Ok(FeelVal::Bool(true)) => std::cmp::Ordering::Less,
                    Ok(FeelVal::Bool(false)) => std::cmp::Ordering::Greater,
                    Ok(_) => std::cmp::Ordering::Equal,
                    Err(e) => {
                        cmp_err = Some(e);
                        std::cmp::Ordering::Equal
                    }
                }
            });
            if let Some(e) = cmp_err {
                return Err(e);
            }
        }
        _ => {
            list.sort_by(|a, b| super::eval::compare(a, b).unwrap_or(std::cmp::Ordering::Equal));
        }
    }
    Ok(FeelVal::List(list))
}

fn sort(args: &[FeelVal], ctx: &mut super::eval::Ctx) -> Result<FeelVal, FeelError> {
    if !super::env::bounded() {
        return legacy_sort(args, ctx);
    }
    // The input is deep-copied into the result whether or not any comparison
    // runs (a singleton or empty sort makes none): borrow the argument, charge
    // that copy before allocating it, and copy it exactly once (#2390).
    let list = match args.first() {
        Some(FeelVal::List(items)) => {
            ctx.budget.charge_copies(items.iter())?;
            items.clone()
        }
        None | Some(FeelVal::Null) => return want_list(&FeelVal::Null, "sort").map(FeelVal::List),
        Some(scalar) => {
            ctx.budget.charge_copy(scalar)?;
            vec![scalar.clone()]
        }
    };
    ctx.budget.charge(sort_scratch(list.len()))?;
    let sorted = match args.get(1) {
        Some(FeelVal::Function(f)) => {
            let f = f.clone();
            merge_sort(list, |a, b| {
                // The comparator receives deep copies of both items: charge
                // them, whether or not the body reads them (#2390).
                ctx.budget.charge_copy(a)?;
                ctx.budget.charge_copy(b)?;
                let r = super::eval::apply(&f, vec![a.clone(), b.clone()], ctx)?;
                Ok(matches!(r, FeelVal::Bool(true)))
            })?
        }
        _ => merge_sort(list, |a, b| {
            // A comparison costs a step plus the bytes a string compare may
            // scan (#2390).
            let scan = match (a, b) {
                (FeelVal::Str(x), FeelVal::Str(y)) => x.len().min(y.len()),
                _ => 0,
            };
            ctx.budget.work(scan.saturating_add(1))?;
            Ok(super::eval::compare(a, b) == Some(std::cmp::Ordering::Less))
        })?,
    };
    Ok(FeelVal::List(sorted))
}

/// A stable, bottom-up merge sort driven by a fallible "`a` sorts before `b`"
/// predicate. Unlike `slice::sort_by` it is total for any predicate (a FEEL
/// comparator need not be a total order, and `sort_by` may panic on one), and
/// it stops at the first error, so a budget error aborts the sort at once
/// (#2390). It merges two contiguous index buffers, so its scratch is two
/// `usize` vectors whatever the element type; callers charge that scratch
/// before calling.
fn merge_sort<T, F>(items: Vec<T>, mut before: F) -> Result<Vec<T>, FeelError>
where
    F: FnMut(&T, &T) -> Result<bool, FeelError>,
{
    let n = items.len();
    let mut src: Vec<usize> = (0..n).collect();
    let mut dst: Vec<usize> = vec![0; n];
    let mut width: usize = 1;
    while width < n {
        let mut start = 0;
        while start < n {
            let mid = start.saturating_add(width).min(n);
            let end = mid.saturating_add(width).min(n);
            let (mut i, mut j) = (start, mid);
            let mut k = start;
            while k < end {
                let take_right = match (
                    src.get(i).filter(|_| i < mid),
                    src.get(j).filter(|_| j < end),
                ) {
                    (Some(&a), Some(&b)) => match (items.get(b), items.get(a)) {
                        (Some(x), Some(y)) => before(x, y)?,
                        _ => false,
                    },
                    (Some(_), None) => false,
                    _ => true,
                };
                let pick = if take_right {
                    j = j.saturating_add(1);
                    src.get(j.saturating_sub(1))
                } else {
                    i = i.saturating_add(1);
                    src.get(i.saturating_sub(1))
                };
                if let (Some(&p), Some(slot)) = (pick, dst.get_mut(k)) {
                    *slot = p;
                }
                k = k.saturating_add(1);
            }
            start = end;
        }
        std::mem::swap(&mut src, &mut dst);
        width = width.saturating_mul(2);
    }
    let mut items = items;
    apply_permutation(&mut items, &mut src);
    Ok(items)
}

/// Rearranges `items` so position `k` holds the item that was at `perm[k]`,
/// in place by following the permutation's cycles with swaps. It reuses the
/// index scratch as its visited marks (overwriting `perm`), so the final
/// phase of [`merge_sort`] allocates nothing beyond the charged
/// [`sort_scratch`] (#2390). An out-of-range or repeated index is skipped,
/// never a panic.
pub(super) fn apply_permutation<T>(items: &mut [T], perm: &mut [usize]) {
    let n = items.len().min(perm.len());
    let mut k = 0;
    while k < n {
        let mut j = k;
        while let Some(slot) = perm.get_mut(j) {
            let s = std::mem::replace(slot, usize::MAX);
            if s == k || s >= n {
                break;
            }
            items.swap(j, s);
            j = s;
        }
        k = k.saturating_add(1);
    }
}

/// Index slots of scratch [`merge_sort`] allocates for `n` items, charged to
/// the element budget before sorting (#2390).
fn sort_scratch(n: usize) -> usize {
    n.saturating_mul(2)
}

fn partition(args: &[FeelVal]) -> Result<FeelVal, FeelError> {
    let list = want_list(&arg(args, 0), "partition")?;
    let size = want_num(&arg(args, 1), "partition")? as usize;
    if size == 0 {
        return Ok(FeelVal::Null);
    }
    Ok(FeelVal::List(
        list.chunks(size)
            .map(|c| FeelVal::List(c.to_vec()))
            .collect(),
    ))
}

fn context_put(args: &[FeelVal]) -> Result<FeelVal, FeelError> {
    let mut map = match arg(args, 0) {
        FeelVal::Context(m) => m,
        other => {
            return Err(FeelError(format!(
                "context put: expected a context, got {}",
                other.type_name()
            )))
        }
    };
    // context put(ctx, key, value) or context put(ctx, [keys], value) nested.
    match (arg(args, 1), args.get(2)) {
        (FeelVal::Str(k), Some(v)) => {
            check_put_depth(1, v)?;
            map.insert(k, v.clone());
        }
        (FeelVal::List(keys), Some(v)) => {
            // The key path drives `put_nested`'s recursion and the nesting of
            // the result: bound it like any other evaluation depth (#2301).
            if keys.len() > super::eval::MAX_EVAL_DEPTH {
                return Err(resource_limit(FeelError(format!(
                    "context put: key path longer than {} entries",
                    super::eval::MAX_EVAL_DEPTH
                ))));
            }
            check_put_depth(keys.len(), v)?;
            put_nested(&mut map, &keys, v.clone());
        }
        _ => {}
    }
    Ok(FeelVal::Context(map))
}

/// Rejects a `context put` whose result would nest deeper than
/// [`super::eval::MAX_VALUE_DEPTH`]: the key path plus the inserted value's
/// own depth, so chaining puts of deep paths cannot compose an unbounded
/// tree (#2301).
fn check_put_depth(path_len: usize, v: &FeelVal) -> Result<(), FeelError> {
    let limit = super::eval::MAX_VALUE_DEPTH.saturating_sub(path_len);
    match super::eval::value_depth_within(v, limit) {
        Some(_) => Ok(()),
        None => Err(resource_limit(super::eval::value_too_deep())),
    }
}

/// A builtin's resource-limit error (a depth limit, or a regex step or
/// replacement-output limit). Under the #2608 stamp it is a budget failure —
/// terminal, never folded into a caller's Null fallback (#2650 review) — so
/// it marks the shared budget spent. Older stamps keep it an ordinary
/// (suppressible) error for replica parity.
fn resource_limit(e: FeelError) -> FeelError {
    if super::env::shared_eval_budget() {
        super::eval::mark_shared_exhausted();
    }
    e
}

fn put_nested(map: &mut BTreeMap<String, FeelVal>, keys: &[FeelVal], value: FeelVal) {
    let Some(FeelVal::Str(k)) = keys.first() else {
        return;
    };
    if keys.len() == 1 {
        map.insert(k.clone(), value);
    } else {
        let entry = map
            .entry(k.clone())
            .or_insert_with(|| FeelVal::Context(BTreeMap::new()));
        if let FeelVal::Context(inner) = entry {
            put_nested(inner, keys.get(1..).unwrap_or_default(), value);
        }
    }
}

#[derive(Clone, Copy)]
enum RoundMode {
    Up,
    Down,
    HalfUp,
    HalfDown,
    HalfEven,
    Ceiling,
    Floor,
}

fn round_builtin(args: &[FeelVal], mode: RoundMode) -> Result<FeelVal, FeelError> {
    let n = want_num(&arg(args, 0), "round")?;
    let scale = match args.get(1) {
        Some(v) => want_num(v, "round")? as i32,
        None => 0,
    };
    Ok(FeelVal::num(round_scale(n, scale, mode)))
}

fn round_scale(n: f64, scale: i32, mode: RoundMode) -> f64 {
    let factor = pow10(scale);
    let x = n * factor;
    let rounded = match mode {
        RoundMode::Up => {
            if x >= 0.0 {
                x.ceil()
            } else {
                x.floor()
            }
        }
        RoundMode::Down => x.trunc(),
        RoundMode::HalfUp => x.abs().round() * x.signum(),
        RoundMode::HalfDown => {
            let frac = x.abs().fract();
            if frac > 0.5 {
                x.abs().ceil() * x.signum()
            } else {
                x.abs().floor() * x.signum()
            }
        }
        RoundMode::HalfEven => {
            let r = x.round();
            if (x - x.trunc()).abs() == 0.5 && (r as i64) % 2 != 0 {
                r - x.signum()
            } else {
                r
            }
        }
        RoundMode::Ceiling => x.ceil(),
        RoundMode::Floor => x.floor(),
    };
    rounded / factor
}

fn number_from(args: &[FeelVal], ctx: &mut super::eval::Ctx) -> Result<FeelVal, FeelError> {
    let raw = match arg(args, 0) {
        FeelVal::Str(s) => s,
        FeelVal::Int(i) => return Ok(FeelVal::Int(i)),
        FeelVal::Double(d) => return Ok(FeelVal::Double(d)),
        _ => return Ok(FeelVal::Null),
    };
    let grouping = match args.get(1) {
        Some(FeelVal::Str(s)) => s.clone(),
        _ => String::new(),
    };
    let decimal = match args.get(2) {
        Some(FeelVal::Str(s)) => s.clone(),
        _ => ".".to_string(),
    };
    // An empty decimal separator would make `replace("", ".")` interleave a
    // '.' between every char (2n + 1 bytes — an expansion the shrink-only
    // charge below would undercount), and the result can never parse as a
    // number anyway: answer null without allocating (#2604).
    if decimal.is_empty() {
        return Ok(FeelVal::Null);
    }
    let bounded = super::env::bounded();
    let mut s = raw;
    // Each replace allocates a fresh copy of `s` (at most `s.len()` bytes,
    // as both replacements shrink or keep the length): charge it before the
    // copy, plus the scan, so a large string cannot be re-copied for free
    // (#2604).
    if !grouping.is_empty() {
        if bounded {
            ctx.budget.charge(s.len())?;
        }
        charge_scan(ctx, &s)?;
        s = s.replace(&grouping, "");
    }
    if decimal != "." {
        if bounded {
            ctx.budget.charge(s.len())?;
        }
        charge_scan(ctx, &s)?;
        s = s.replace(&decimal, ".");
    }
    charge_scan(ctx, &s)?;
    Ok(s.parse::<f64>().map(FeelVal::num).unwrap_or(FeelVal::Null))
}

fn context_from(v: &FeelVal) -> Result<FeelVal, FeelError> {
    let list = want_list(v, "context")?;
    let mut map = BTreeMap::new();
    for entry in list {
        if let FeelVal::Context(e) = entry {
            if let (Some(FeelVal::Str(k)), Some(val)) = (e.get("key"), e.get("value")) {
                map.insert(k.clone(), val.clone());
            }
        }
    }
    Ok(FeelVal::Context(map))
}

fn substring(args: &[FeelVal]) -> Result<FeelVal, FeelError> {
    let s: Vec<char> = want_str(&arg(args, 0), "substring")?.chars().collect();
    let start = want_num(&arg(args, 1), "substring")? as i64;
    let len = i64::try_from(s.len()).unwrap_or(i64::MAX);
    let from = if start > 0 {
        start.saturating_sub(1)
    } else if start < 0 {
        len.saturating_add(start)
    } else {
        0
    };
    if from < 0 || from >= len {
        return Ok(FeelVal::Str(String::new()));
    }
    let count = match args.get(2) {
        Some(v) if !matches!(v, FeelVal::Null) => want_num(v, "substring")? as i64,
        _ => len.saturating_sub(from),
    };
    let to = from.saturating_add(count.max(0)).min(len);
    let (from, to) = (
        usize::try_from(from).unwrap_or(0),
        usize::try_from(to).unwrap_or(0),
    );
    Ok(FeelVal::Str(
        s.get(from..to).unwrap_or_default().iter().collect(),
    ))
}

// --- temporal builtins ------------------------------------------------------

fn date_builtin(args: &[FeelVal]) -> Result<FeelVal, FeelError> {
    match (arg(args, 0), arg(args, 1), arg(args, 2)) {
        (FeelVal::Str(s), FeelVal::Null, _) => {
            Ok(Date::parse(&s).map(FeelVal::Date).unwrap_or(FeelVal::Null))
        }
        (FeelVal::DateTime(dt), FeelVal::Null, _) => Ok(FeelVal::Date(dt.date)),
        (y, m, d) if y.is_number() => {
            let date = Date::new(
                want_num(&y, "date")? as i32,
                want_num(&m, "date")? as u32,
                want_num(&d, "date")? as u32,
            );
            Ok(date.map(FeelVal::Date).unwrap_or(FeelVal::Null))
        }
        _ => Ok(FeelVal::Null),
    }
}

fn time_builtin(args: &[FeelVal]) -> Result<FeelVal, FeelError> {
    match arg(args, 0) {
        FeelVal::Str(s) => Ok(Time::parse(&s).map(FeelVal::Time).unwrap_or(FeelVal::Null)),
        FeelVal::DateTime(dt) => Ok(FeelVal::Time(dt.time)),
        h if h.is_number() => {
            let mut t = Time::new(
                want_num(&h, "time")? as u32,
                want_num(&arg(args, 1), "time")? as u32,
                want_num(&arg(args, 2), "time")? as u32,
                0,
            );
            if let FeelVal::DtDur(off) = arg(args, 3) {
                t.offset_seconds = Some((off.nanos / 1_000_000_000) as i32);
            }
            Ok(FeelVal::Time(t))
        }
        _ => Ok(FeelVal::Null),
    }
}

fn datetime_builtin(args: &[FeelVal]) -> Result<FeelVal, FeelError> {
    match (arg(args, 0), arg(args, 1)) {
        (FeelVal::Str(s), FeelVal::Null) => Ok(DateTime::parse(&s)
            .map(FeelVal::DateTime)
            .unwrap_or(FeelVal::Null)),
        (FeelVal::Date(d), FeelVal::Time(t)) => {
            Ok(FeelVal::DateTime(DateTime { date: d, time: t }))
        }
        (FeelVal::Date(d), FeelVal::Null) => Ok(FeelVal::DateTime(DateTime {
            date: d,
            time: Time::new(0, 0, 0, 0),
        })),
        _ => Ok(FeelVal::Null),
    }
}

/// Parses any ISO duration string into a duration value (years/months or
/// days/time).
pub fn parse_duration(s: &str) -> Option<FeelVal> {
    if let Some(d) = YmDuration::parse(s) {
        if s.contains('Y') || (s.contains('M') && !s.contains('T') && !s.contains('D')) {
            return Some(FeelVal::YmDur(d));
        }
    }
    DtDuration::parse(s).map(FeelVal::DtDur)
}

/// Infers the temporal type of an `@"…"` literal or a `date and time` string.
pub fn parse_temporal(s: &str) -> Option<FeelVal> {
    if s.starts_with('P') || s.starts_with("-P") || s.starts_with("+P") {
        return parse_duration(s);
    }
    if s.contains('T') || s.contains('t') {
        return DateTime::parse(s).map(FeelVal::DateTime);
    }
    if s.contains(':') {
        return Time::parse(s).map(FeelVal::Time);
    }
    Date::parse(s).map(FeelVal::Date)
}

fn years_months_between(a: &FeelVal, b: &FeelVal) -> Result<FeelVal, FeelError> {
    let (from, to) = match (date_of(a), date_of(b)) {
        (Some(x), Some(y)) => (x, y),
        _ => return Ok(FeelVal::Null),
    };
    let mut months = (to.year as i64)
        .saturating_sub(from.year as i64)
        .saturating_mul(12)
        .saturating_add((to.month as i64).saturating_sub(from.month as i64));
    if to.day < from.day && months > 0 {
        months = months.saturating_sub(1);
    } else if to.day > from.day && months < 0 {
        months = months.saturating_add(1);
    }
    Ok(FeelVal::YmDur(YmDuration::new(months)))
}

fn date_of(v: &FeelVal) -> Option<Date> {
    match v {
        FeelVal::Date(d) => Some(*d),
        FeelVal::DateTime(dt) => Some(dt.date),
        _ => None,
    }
}

/// `10^scale` through the pure-Rust libm, so decimal scaling is bit-identical
/// on every platform (#1663; LLVM's `powi` lowering is not guaranteed to be).
fn pow10(scale: i32) -> f64 {
    libm::pow(10.0, f64::from(scale))
}

/// The installed replicated clock (#1642). Fails closed (#1663): with no
/// [`super::env`] installed there is no host-clock fallback — reading the
/// process wall clock would let Raft replicas diverge — so this is a typed
/// FEEL error the engine surfaces as an incident. Off-apply callers opt into
/// the host clock explicitly via [`super::env::with_host_env`].
fn now_datetime(builtin: &str) -> Result<DateTime, FeelError> {
    let ms = super::env::now_ms().ok_or_else(|| super::env::missing_env_error(builtin))?;
    let secs = (ms / 1000) as i64;
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    Ok(DateTime {
        date: Date { year, month, day },
        time: Time {
            hour: (sod / 3600) as u32,
            minute: ((sod / 60) % 60) as u32,
            second: (sod % 60) as u32,
            nano: 0,
            offset_seconds: Some(0),
            zone: None,
        },
    })
}

// --- minimal JSON -----------------------------------------------------------

fn to_json(v: &FeelVal) -> String {
    match v {
        FeelVal::Null => "null".to_string(),
        FeelVal::Bool(b) => b.to_string(),
        FeelVal::Int(i) => i.to_string(),
        FeelVal::Double(d) => crate::model::format_double(*d),
        FeelVal::Str(s) => json_string(s),
        FeelVal::List(items) => {
            let parts: Vec<String> = items.iter().map(to_json).collect();
            format!("[{}]", parts.join(","))
        }
        FeelVal::Context(m) => {
            let parts: Vec<String> = m
                .iter()
                .map(|(k, v)| format!("{}:{}", json_string(k), to_json(v)))
                .collect();
            format!("{{{}}}", parts.join(","))
        }
        other => json_string(&other.to_feel_string().unwrap_or_default()),
    }
}

fn json_string(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ => out.push(c),
        }
    }
    out.push('"');
    out
}

fn from_json(s: &str) -> Option<FeelVal> {
    let chars: Vec<char> = s.chars().collect();
    let mut pos = 0;
    let v = json_value(&chars, &mut pos, super::parser::MAX_NESTING_DEPTH)?;
    json_ws(&chars, &mut pos);
    if pos == chars.len() {
        Some(v)
    } else {
        None
    }
}

fn bump(pos: &mut usize) {
    *pos = pos.saturating_add(1);
}

fn json_ws(c: &[char], pos: &mut usize) {
    while c.get(*pos).is_some_and(|ch| ch.is_whitespace()) {
        bump(pos);
    }
}

fn json_value(c: &[char], pos: &mut usize, depth: usize) -> Option<FeelVal> {
    json_ws(c, pos);
    // Nesting is bounded so a deeply nested document is a parse failure
    // (`null`), never a stack overflow (#2301).
    let depth = depth.checked_sub(1)?;
    match c.get(*pos)? {
        '{' => json_object(c, pos, depth),
        '[' => json_array(c, pos, depth),
        '"' => Some(FeelVal::Str(json_str(c, pos)?)),
        't' => json_lit(c, pos, "true", FeelVal::Bool(true)),
        'f' => json_lit(c, pos, "false", FeelVal::Bool(false)),
        'n' => json_lit(c, pos, "null", FeelVal::Null),
        _ => json_number(c, pos),
    }
}

fn json_lit(c: &[char], pos: &mut usize, lit: &str, v: FeelVal) -> Option<FeelVal> {
    for ch in lit.chars() {
        if c.get(*pos) != Some(&ch) {
            return None;
        }
        bump(pos);
    }
    Some(v)
}

fn json_number(c: &[char], pos: &mut usize) -> Option<FeelVal> {
    let start = *pos;
    while c
        .get(*pos)
        .is_some_and(|ch| matches!(ch, '0'..='9' | '-' | '+' | '.' | 'e' | 'E'))
    {
        bump(pos);
    }
    let text: String = c.get(start..*pos)?.iter().collect();
    text.parse::<f64>().ok().map(FeelVal::num)
}

fn json_str(c: &[char], pos: &mut usize) -> Option<String> {
    bump(pos); // opening quote
    let mut s = String::new();
    while let Some(&ch) = c.get(*pos) {
        bump(pos);
        match ch {
            '"' => return Some(s),
            '\\' => {
                let e = c.get(*pos)?;
                bump(pos);
                match e {
                    '"' => s.push('"'),
                    '\\' => s.push('\\'),
                    '/' => s.push('/'),
                    'n' => s.push('\n'),
                    'r' => s.push('\r'),
                    't' => s.push('\t'),
                    'u' => {
                        let hex: String = c.get(*pos..pos.saturating_add(4))?.iter().collect();
                        *pos = pos.saturating_add(4);
                        let code = u32::from_str_radix(&hex, 16).ok()?;
                        s.push(char::from_u32(code)?);
                    }
                    other => s.push(*other),
                }
            }
            _ => s.push(ch),
        }
    }
    None
}

fn json_array(c: &[char], pos: &mut usize, depth: usize) -> Option<FeelVal> {
    bump(pos); // [
    let mut items = Vec::new();
    json_ws(c, pos);
    if c.get(*pos) == Some(&']') {
        bump(pos);
        return Some(FeelVal::List(items));
    }
    loop {
        items.push(json_value(c, pos, depth)?);
        json_ws(c, pos);
        match c.get(*pos) {
            Some(',') => {
                bump(pos);
            }
            Some(']') => {
                bump(pos);
                return Some(FeelVal::List(items));
            }
            _ => return None,
        }
    }
}

fn json_object(c: &[char], pos: &mut usize, depth: usize) -> Option<FeelVal> {
    bump(pos); // {
    let mut map = BTreeMap::new();
    json_ws(c, pos);
    if c.get(*pos) == Some(&'}') {
        bump(pos);
        return Some(FeelVal::Context(map));
    }
    loop {
        json_ws(c, pos);
        if c.get(*pos) != Some(&'"') {
            return None;
        }
        let key = json_str(c, pos)?;
        json_ws(c, pos);
        if c.get(*pos) != Some(&':') {
            return None;
        }
        bump(pos);
        let value = json_value(c, pos, depth)?;
        map.insert(key, value);
        json_ws(c, pos);
        match c.get(*pos) {
            Some(',') => {
                bump(pos);
            }
            Some('}') => {
                bump(pos);
                return Some(FeelVal::Context(map));
            }
            _ => return None,
        }
    }
}

// --- new-parity helpers -----------------------------------------------------

/// Maps a `decimal(n, scale, mode)` rounding-mode string (feel-scala's
/// `java.math.RoundingMode` names) to a [`RoundMode`].
fn rounding_mode(name: &str) -> Result<RoundMode, FeelError> {
    match name {
        "UP" => Ok(RoundMode::Up),
        "DOWN" => Ok(RoundMode::Down),
        "CEILING" => Ok(RoundMode::Ceiling),
        "FLOOR" => Ok(RoundMode::Floor),
        "HALF_UP" => Ok(RoundMode::HalfUp),
        "HALF_DOWN" => Ok(RoundMode::HalfDown),
        "HALF_EVEN" | "UNNECESSARY" => Ok(RoundMode::HalfEven),
        other => Err(FeelError(format!(
            "decimal: unknown rounding mode '{other}'"
        ))),
    }
}

/// A dependency-free `[0, 1)` double for `random number()`, drawn from the
/// replicated engine environment's seeded stream (see [`super::env`]).
fn rand_unit() -> Result<f64, FeelError> {
    Ok((next_random("random number")? >> 11) as f64 / (1u64 << 53) as f64)
}

/// A single 64-bit draw from the installed, seeded stream (#1642). Fails
/// closed (#1663): no host-entropy fallback when no environment is installed.
fn next_random(builtin: &str) -> Result<u64, FeelError> {
    super::env::next_u64().ok_or_else(|| super::env::missing_env_error(builtin))
}

/// Generates a random RFC-4122 version-4 UUID string.
fn uuid_v4() -> Result<String, FeelError> {
    let a = next_random("uuid")?;
    let b = next_random("uuid")?;
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&a.to_be_bytes());
    bytes[8..].copy_from_slice(&b.to_be_bytes());
    bytes[6] = (bytes[6] & 0x0f) | 0x40; // version 4
    bytes[8] = (bytes[8] & 0x3f) | 0x80; // variant 10
    let h: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    ))
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard Base64 encoding (with `=` padding), matching `java.util.Base64`.
fn base64_encode(input: &[u8]) -> String {
    let sextet = |n: u32, shift: u32| -> char {
        B64.get((n >> shift) as usize & 63)
            .map_or('=', |b| char::from(*b))
    };
    let mut out = String::with_capacity(input.len().div_ceil(3).saturating_mul(4));
    for chunk in input.chunks(3) {
        let byte = |i: usize| u32::from(chunk.get(i).copied().unwrap_or(0));
        let n = (byte(0) << 16) | (byte(1) << 8) | byte(2);
        out.push(sextet(n, 18));
        out.push(sextet(n, 12));
        out.push(if chunk.len() > 1 { sextet(n, 6) } else { '=' });
        out.push(if chunk.len() > 2 { sextet(n, 0) } else { '=' });
    }
    out
}

/// Standard Base64 decoding; returns `None` on any invalid input.
fn base64_decode(input: &str) -> Option<Vec<u8>> {
    let val = |c: u8| -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some(u32::from(c.wrapping_sub(b'A'))),
            b'a'..=b'z' => Some(u32::from(c.wrapping_sub(b'a')).wrapping_add(26)),
            b'0'..=b'9' => Some(u32::from(c.wrapping_sub(b'0')).wrapping_add(52)),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let cleaned: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let stripped: &[u8] = cleaned
        .strip_suffix(b"==")
        .or_else(|| cleaned.strip_suffix(b"="))
        .unwrap_or(&cleaned);
    let mut out = Vec::with_capacity((stripped.len() / 4).saturating_mul(3));
    let mut acc = 0u32;
    let mut bits = 0u32;
    for &c in stripped {
        let v = val(c)?;
        // Only the low `bits` bits of `acc` are live; older bits shift out.
        acc = acc.wrapping_shl(6) | v;
        bits = bits.wrapping_add(6);
        if let Some(rest) = bits.checked_sub(8) {
            bits = rest;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

/// `assert(value, condition)` / `assert(value, condition, cause)`: returns
/// `value` when `condition` is `true`, otherwise raises an error.
fn assert_builtin(args: &[FeelVal]) -> Result<FeelVal, FeelError> {
    let value = arg(args, 0);
    let ok = matches!(arg(args, 1), FeelVal::Bool(true));
    if ok {
        Ok(value)
    } else {
        let cause = match args.get(2) {
            Some(FeelVal::Str(s)) => s.clone(),
            _ => "The condition is not fulfilled".to_string(),
        };
        Err(FeelError(format!("assert failed: {cause}")))
    }
}

// --- range / interval functions (Allen's algebra) ---------------------------

/// The `(start, start_closed, end, end_closed)` view of a bounded range, or
/// `None` if either bound is open-ended (unbounded ranges are not comparable
/// under the interval functions).
fn range_parts(r: &Range) -> Option<(&FeelVal, bool, &FeelVal, bool)> {
    match (&r.start, &r.end) {
        (Some(s), Some(e)) => Some((s, r.start_inclusive, e, r.end_inclusive)),
        _ => None,
    }
}

/// Whether a value is a valid FEEL range *point* (number, date, time,
/// date-time or duration — feel-scala excludes strings and booleans).
fn is_point(v: &FeelVal) -> bool {
    matches!(
        v,
        FeelVal::Int(_)
            | FeelVal::Double(_)
            | FeelVal::Date(_)
            | FeelVal::Time(_)
            | FeelVal::DateTime(_)
            | FeelVal::YmDur(_)
            | FeelVal::DtDur(_)
    )
}

fn lt(a: &FeelVal, b: &FeelVal) -> bool {
    compare(a, b) == Some(std::cmp::Ordering::Less)
}
fn gt(a: &FeelVal, b: &FeelVal) -> bool {
    compare(a, b) == Some(std::cmp::Ordering::Greater)
}
fn eqp(a: &FeelVal, b: &FeelVal) -> bool {
    compare(a, b) == Some(std::cmp::Ordering::Equal)
}

/// The reference point of an argument (a range's start, or the point itself),
/// used to decide whether the two arguments are type-comparable.
fn ref_point(v: &FeelVal) -> Option<&FeelVal> {
    match v {
        FeelVal::Range(r) => r.start.as_ref(),
        other if is_point(other) => Some(other),
        _ => None,
    }
}

/// Evaluates one of the 14 Allen interval-relation builtins, returning `null`
/// for incomparable or unsupported argument shapes (feel-scala semantics).
fn interval(name: &str, a: &FeelVal, b: &FeelVal) -> FeelVal {
    // Comparability: both reference points must exist, be points, and be of a
    // mutually comparable type.
    let comparable = match (ref_point(a), ref_point(b)) {
        (Some(pa), Some(pb)) => is_point(pa) && is_point(pb) && compare(pa, pb).is_some(),
        _ => false,
    };
    if !comparable {
        return FeelVal::Null;
    }
    let result = interval_bool(name, a, b);
    match result {
        Some(v) => FeelVal::Bool(v),
        None => FeelVal::Null,
    }
}

fn interval_bool(name: &str, a: &FeelVal, b: &FeelVal) -> Option<bool> {
    use FeelVal::Range as R;
    // Destructure ranges once where present.
    let ra = if let R(r) = a {
        Some(range_parts(r)?)
    } else {
        None
    };
    let rb = if let R(r) = b {
        Some(range_parts(r)?)
    } else {
        None
    };
    match name {
        "before" => match (ra, rb) {
            (Some((_, _, e1, e1c)), Some((s2, s2c, _, _))) => {
                Some(lt(e1, s2) || ((!e1c || !s2c) && eqp(e1, s2)))
            }
            (None, Some((s2, s2c, _, _))) => Some(lt(a, s2) || (eqp(a, s2) && !s2c)),
            (Some((_, _, e1, e1c)), None) => Some(lt(e1, b) || (eqp(e1, b) && !e1c)),
            (None, None) => Some(lt(a, b)),
        },
        "after" => match (ra, rb) {
            (Some((s1, s1c, _, _)), Some((_, _, e2, e2c))) => {
                Some(gt(s1, e2) || ((!s1c || !e2c) && eqp(s1, e2)))
            }
            (None, Some((_, _, e2, e2c))) => Some(gt(a, e2) || (eqp(a, e2) && !e2c)),
            (Some((s1, s1c, _, _)), None) => Some(gt(s1, b) || (eqp(s1, b) && !s1c)),
            (None, None) => Some(gt(a, b)),
        },
        "meets" => {
            let ((_, _, e1, e1c), (s2, s2c, _, _)) = (ra?, rb?);
            Some(e1c && s2c && eqp(e1, s2))
        }
        "met by" => {
            let ((s1, s1c, _, _), (_, _, e2, e2c)) = (ra?, rb?);
            Some(s1c && e2c && eqp(s1, e2))
        }
        "overlaps" => {
            let ((s1, s1c, e1, e1c), (s2, s2c, e2, e2c)) = (ra?, rb?);
            Some(
                (gt(e1, s2) || (eqp(e1, s2) && e1c && s2c))
                    && (lt(s1, e2) || (eqp(s1, e2) && s1c && e2c)),
            )
        }
        "overlaps before" => {
            let ((s1, s1c, e1, e1c), (s2, s2c, e2, e2c)) = (ra?, rb?);
            Some(
                (lt(s1, s2) || (eqp(s1, s2) && s1c && !s2c))
                    && (gt(e1, s2) || (eqp(e1, s2) && e1c && s2c))
                    && (lt(e1, e2) || (eqp(e1, e2) && (!e1c || e2c))),
            )
        }
        "overlaps after" => {
            let ((s1, s1c, e1, e1c), (s2, s2c, e2, e2c)) = (ra?, rb?);
            Some(
                (lt(s2, s1) || (eqp(s2, s1) && s2c && !s1c))
                    && (gt(e2, s1) || (eqp(e2, s1) && e2c && s1c))
                    && (lt(e2, e1) || (eqp(e2, e1) && (!e2c || e1c))),
            )
        }
        "finishes" => match (ra, rb) {
            (Some((s1, s1c, e1, e1c)), Some((s2, s2c, e2, e2c))) => {
                Some(e1c == e2c && eqp(e1, e2) && (gt(s1, s2) || (eqp(s1, s2) && (!s1c || s2c))))
            }
            (None, Some((_, _, e2, e2c))) => Some(e2c && eqp(e2, a)),
            _ => None,
        },
        "finished by" => match (ra, rb) {
            (Some((s1, s1c, e1, e1c)), Some((s2, s2c, e2, e2c))) => {
                Some(e1c == e2c && eqp(e1, e2) && (lt(s1, s2) || (eqp(s1, s2) && (s1c || !s2c))))
            }
            (Some((_, _, e1, e1c)), None) => Some(e1c && eqp(e1, b)),
            _ => None,
        },
        "includes" => match (ra, rb) {
            (Some((s1, s1c, e1, e1c)), Some((s2, s2c, e2, e2c))) => Some(
                (lt(s1, s2) || (eqp(s1, s2) && (s1c || !s2c)))
                    && (gt(e1, e2) || (eqp(e1, e2) && (e1c || !e2c))),
            ),
            (Some((s1, s1c, e1, e1c)), None) => {
                Some((lt(s1, b) && gt(e1, b)) || (eqp(s1, b) && s1c) || (eqp(e1, b) && e1c))
            }
            _ => None,
        },
        "during" => match (ra, rb) {
            (Some((s1, s1c, e1, e1c)), Some((s2, s2c, e2, e2c))) => Some(
                (lt(s2, s1) || (eqp(s2, s1) && (s2c || !s1c)))
                    && (gt(e2, e1) || (eqp(e2, e1) && (e2c || !e1c))),
            ),
            (None, Some((s2, s2c, e2, e2c))) => {
                Some((lt(s2, a) && gt(e2, a)) || (eqp(s2, a) && s2c) || (eqp(e2, a) && e2c))
            }
            _ => None,
        },
        "starts" => match (ra, rb) {
            (Some((s1, s1c, e1, e1c)), Some((s2, s2c, e2, e2c))) => {
                Some(eqp(s1, s2) && s1c == s2c && (lt(e1, e2) || (eqp(e1, e2) && (!e1c || e2c))))
            }
            (None, Some((s2, s2c, _, _))) => Some(eqp(s2, a) && s2c),
            _ => None,
        },
        "started by" => match (ra, rb) {
            (Some((s1, s1c, e1, e1c)), Some((s2, s2c, e2, e2c))) => {
                Some(eqp(s1, s2) && s1c == s2c && (lt(e2, e1) || (eqp(e2, e1) && (!e2c || e1c))))
            }
            (Some((s1, s1c, _, _)), None) => Some(eqp(s1, b) && s1c),
            _ => None,
        },
        "coincides" => match (ra, rb) {
            (Some((s1, s1c, e1, e1c)), Some((s2, s2c, e2, e2c))) => {
                Some(eqp(s1, s2) && s1c == s2c && eqp(e1, e2) && e1c == e2c)
            }
            (None, None) => Some(eqp(a, b)),
            _ => None,
        },
        _ => None,
    }
}

/// The name for a 1-based ordinal (`weekday`, `month`) from its table, or
/// `null` when out of range.
fn name_at(names: &[&str], ordinal: impl TryInto<usize>) -> FeelVal {
    ordinal
        .try_into()
        .ok()
        .and_then(|o: usize| o.checked_sub(1))
        .and_then(|i| names.get(i))
        .map_or(FeelVal::Null, |n| FeelVal::Str((*n).to_string()))
}

/// Whether `list` holds an item FEEL-equal to `x`, charging every
/// comparison to the evaluation budget (#2301).
fn contains_eq(
    list: &[FeelVal],
    x: &FeelVal,
    ctx: &mut super::eval::Ctx,
) -> Result<bool, FeelError> {
    for y in list {
        if super::eval::feel_eq(x, y, &mut ctx.budget)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Runs one regex operation under a step allowance that is the smaller of
/// the per-call regex budget and what is left of the evaluation's step
/// budget, then charges the steps it spent to the evaluation (#2301). So
/// repeated regex calls (one per `for` iteration, say) share one bound
/// instead of each getting a fresh per-call budget.
fn regex_run<T>(
    ctx: &mut super::eval::Ctx,
    pattern: &str,
    op: impl FnOnce(&mut u64) -> Result<T, RegexError>,
) -> Result<T, FeelError> {
    let allowance = STEP_BUDGET.min(ctx.budget.remaining_steps());
    let mut steps = allowance;
    let out = op(&mut steps);
    let spent = allowance.saturating_sub(steps);
    // A run that hit the evaluation-limited allowance charges one more step
    // so the evaluation budget fires (and is marked exhausted) too.
    let charge = if out.is_err() && steps == 0 {
        spent.saturating_add(1)
    } else {
        spent
    };
    ctx.budget
        .work(usize::try_from(charge).unwrap_or(usize::MAX))?;
    // Every run-time regex failure is a resource limit (the per-call step
    // budget or `MAX_REPLACE_OUTPUT`); pattern errors fail in `compile_regex`.
    out.map_err(|e| resource_limit(regex_error(pattern, e)))
}

/// Compiles a FEEL regex, charging its parse (pattern characters) and its
/// compiled program size to the shared step budget (#2301), so repeated
/// compilation in a loop cannot run unbudgeted.
fn compile_regex(
    ctx: &mut super::eval::Ctx,
    pattern: &str,
    flags: &str,
) -> Result<Regex, FeelError> {
    ctx.budget.work(pattern.chars().count())?;
    // A failed compile may have built up to `MAX_PROGRAM` instructions before
    // rejecting; charge that bound so a failure swallowed by a caller (e.g. an
    // empty-list filter probe) cannot repeat unbudgeted (#2301 review).
    let re = match Regex::new(pattern, flags) {
        Ok(re) => re,
        Err(e) => {
            ctx.budget.work(super::regex::MAX_PROGRAM)?;
            return Err(regex_error(pattern, e));
        }
    };
    ctx.budget.work(re.program_len())?;
    Ok(re)
}

/// A regex compile or bounded-match failure as a FEEL error (#2301).
fn regex_error(pattern: &str, e: RegexError) -> FeelError {
    FeelError(format!("invalid regex '{pattern}': {}", e.0))
}

#[cfg(test)]
mod totality_tests;

#[cfg(test)]
mod cycle_tests {
    use std::collections::BTreeMap;

    use crate::model::Value;

    fn eval(expr: &str, vars: &[(&str, Value)]) -> Value {
        let ctx: BTreeMap<String, Value> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        crate::feel::eval(expr, &ctx).unwrap()
    }

    /// Zeebe `FeelCycleFunctionTest`.
    #[test]
    fn cycle_matches_zeebe() {
        let s = |v: &str| Value::Str(v.to_string());
        assert_eq!(eval("cycle(interval)", &[]), Value::Null);
        assert_eq!(eval(r#"cycle(duration("PT1H"))"#, &[]), s("R/PT1H"));
        // Java `intValue()` narrowing to signed 32 bits.
        assert_eq!(
            eval(r#"cycle(4294967297, duration("PT1M"))"#, &[]),
            s("R1/PT1M")
        );
        assert_eq!(
            eval(r#"cycle(4294967297.5, duration("PT1M"))"#, &[]),
            s("R1/PT1M")
        );
        assert_eq!(eval(r#"cycle(duration("PT12H"))"#, &[]), s("R/PT12H"));
        assert_eq!(eval(r#"cycle(duration("P2M"))"#, &[]), s("R/P2M"));
        let three = [("repetitions", Value::Int(3))];
        assert_eq!(
            eval(r#"cycle(repetitions, duration("PT1H"))"#, &three),
            s("R3/PT1H")
        );
        assert_eq!(
            eval(r#"cycle(repetitions, duration("P2M"))"#, &three),
            s("R3/P2M")
        );
        let null = [("repetitions", Value::Null)];
        assert_eq!(
            eval(r#"cycle(repetitions, duration("PT1H"))"#, &null),
            s("R/PT1H")
        );
        assert_eq!(
            eval(r#"cycle(repetitions, duration("P2M"))"#, &null),
            s("R/P2M")
        );
        assert_eq!(eval(r#"cycle(2.9, duration("PT1M"))"#, &[]), s("R2/PT1M"));
        assert_eq!(eval(r#"cycle("PT1H")"#, &[]), Value::Null);
        // Named-argument forms (an omitted count is unbounded).
        assert_eq!(
            eval(r#"cycle(interval: duration("PT1H"))"#, &[]),
            s("R/PT1H")
        );
        assert_eq!(
            eval(r#"cycle(repetitions: 3, interval: duration("PT1H"))"#, &[]),
            s("R3/PT1H")
        );
    }
}
