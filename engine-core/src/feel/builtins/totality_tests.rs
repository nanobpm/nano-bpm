//! Class guard for #2301 item 2: every builtin is total. Each one is called
//! with every combination (arity 0..=3) of an extreme-value corpus — integer
//! and float edges, temporal edges, empty/huge collections — and must return
//! (a value or a typed error) without panicking.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};

use super::super::eval::Ctx;
use super::super::temporal::{Date, DateTime, DtDuration, Time, YmDuration};
use super::super::value::{FeelVal, Range};
use super::{call, BUILTINS};

fn corpus() -> Vec<FeelVal> {
    let edge_date = |y| Date::new(y, 12, 31).unwrap();
    let edge_time = Time {
        offset_seconds: Some(i32::MAX),
        ..Time::new(23, 59, 59, 999_999_999)
    };
    vec![
        FeelVal::Null,
        FeelVal::Int(i64::MIN),
        FeelVal::Int(i64::MAX),
        FeelVal::Int(-1),
        FeelVal::Int(0),
        FeelVal::Double(f64::MAX),
        FeelVal::Double(-1e300),
        FeelVal::Double(f64::NAN),
        FeelVal::Str(String::new()),
        FeelVal::Str("P999999999999999999Y".to_string()),
        FeelVal::Str("+999999999:00".to_string()),
        FeelVal::Str(format!("{}1{}", "[".repeat(10_000), "]".repeat(10_000))),
        FeelVal::List(Vec::new()),
        FeelVal::List(vec![FeelVal::Int(i64::MAX), FeelVal::Int(i64::MIN)]),
        FeelVal::Date(edge_date(i32::MAX)),
        FeelVal::Date(edge_date(i32::MIN)),
        FeelVal::DateTime(DateTime {
            date: edge_date(i32::MAX),
            time: edge_time.clone(),
        }),
        FeelVal::Time(edge_time),
        FeelVal::YmDur(YmDuration::new(i64::MIN)),
        FeelVal::DtDur(DtDuration::from_nanos(i128::MAX)),
        FeelVal::DtDur(DtDuration::from_nanos(i128::MIN)),
        FeelVal::Range(Box::new(Range {
            start: Some(FeelVal::Int(i64::MIN)),
            start_inclusive: true,
            end: Some(FeelVal::Int(i64::MAX)),
            end_inclusive: true,
        })),
    ]
}

fn call_all(name: &str, args: Vec<FeelVal>) -> Result<(), String> {
    let base = BTreeMap::new();
    let shown = format!("{name}({args:?})");
    catch_unwind(AssertUnwindSafe(|| {
        let _ = call(name, args, &mut Ctx::new(&base));
    }))
    .map_err(|_| shown.chars().take(300).collect())
}

#[test]
fn every_builtin_is_total_over_extreme_arguments() {
    let failures = std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            let corpus = corpus();
            let mut failures = Vec::new();
            for name in BUILTINS {
                let mut tuples: Vec<Vec<FeelVal>> = vec![Vec::new()];
                tuples.extend(corpus.iter().map(|a| vec![a.clone()]));
                for a in &corpus {
                    for b in &corpus {
                        tuples.push(vec![a.clone(), b.clone()]);
                    }
                }
                // Three-argument calls: the third argument sweeps the corpus
                // against each first argument (a full cube is needlessly slow).
                for a in &corpus {
                    for c in &corpus {
                        for mid in [i64::MAX, i64::MIN] {
                            tuples.push(vec![a.clone(), FeelVal::Int(mid), c.clone()]);
                        }
                    }
                }
                for args in tuples {
                    if let Err(e) = call_all(name, args) {
                        failures.push(e);
                    }
                }
            }
            failures
        })
        .unwrap()
        .join()
        .unwrap();
    assert!(
        failures.is_empty(),
        "{} panics, e.g. {:#?}",
        failures.len(),
        failures.iter().take(10).collect::<Vec<_>>()
    );
}
