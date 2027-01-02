//! The versioned record a history sink receives, one JSON object per line (ADR
//! 0075 section 4). Every partition voter renders the same bytes for the same
//! log entry, so nothing of one node may be in a record.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::cursor::Cursor;
use crate::store::history::{Cell, TableRows};

/// The version of the record format. A new field or kind that a reader may
/// ignore keeps it; anything else raises it.
pub const RECORD_VERSION: u32 = 1;

/// One line of the stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub v: u32,
    pub partition: u64,
    pub cursor: Cursor,
    #[serde(flatten)]
    pub body: Body,
}

/// What a record says.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Body {
    /// The whole history of an instance that ended. Replaces what the sink has
    /// of it.
    Instance {
        #[serde(with = "key_text")]
        key: u64,
        tables: Vec<Rows>,
    },
    /// What changed in the history of an instance that had ended already.
    Patch {
        #[serde(with = "key_text")]
        key: u64,
        #[serde(default)]
        tables: Vec<Rows>,
        #[serde(default)]
        removed: Vec<Removed>,
    },
    /// A message correlated to an instance of another partition. Only the
    /// partition of the message has this row.
    Correlation { tables: Vec<Rows> },
    /// The history of an instance and of `descendants` was deleted.
    Delete {
        #[serde(with = "key_text")]
        key: u64,
        #[serde(default, with = "keys_text")]
        descendants: Vec<u64>,
    },
    /// One decision evaluation of `instance` was deleted (`0`: one evaluated on
    /// its own). Its rows are not named: the sender may have none any more.
    DeleteDecision {
        #[serde(with = "key_text")]
        instance: u64,
        #[serde(with = "key_text")]
        evaluation: u64,
    },
    /// The first record of an epoch: what came before it is in `continues`.
    Epoch { continues: Cursor },
    /// The stream cannot bring what happened after `from` up to this record.
    Gap { from: Cursor, reason: String },
}

/// Rows of one table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Rows {
    pub table: String,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

/// A row that is gone, by the columns that identify it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Removed {
    pub table: String,
    pub id: BTreeMap<String, Value>,
}

/// Why a line is not a record this release can apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordError {
    /// Another version of the format. The sender must wait, never skip it.
    Version(u64),
    Malformed(String),
}

impl fmt::Display for RecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Version(v) => write!(
                f,
                "history record version {v}, but this release reads version {RECORD_VERSION}"
            ),
            Self::Malformed(e) => write!(f, "malformed history record: {e}"),
        }
    }
}

impl std::error::Error for RecordError {}

impl Record {
    pub fn new(partition: u64, cursor: Cursor, body: Body) -> Self {
        Self {
            v: RECORD_VERSION,
            partition,
            cursor,
            body,
        }
    }

    /// The line, without its line break.
    pub fn to_line(&self) -> Result<String, RecordError> {
        serde_json::to_string(self).map_err(|e| RecordError::Malformed(e.to_string()))
    }

    /// Reads a line. The version is looked at first: a later one may have any
    /// shape.
    pub fn parse(line: &str) -> Result<Self, RecordError> {
        let malformed = |e: serde_json::Error| RecordError::Malformed(e.to_string());
        let value: Value = serde_json::from_str(line).map_err(malformed)?;
        match value.get("v").and_then(Value::as_u64) {
            Some(v) if v == u64::from(RECORD_VERSION) => {}
            Some(v) => return Err(RecordError::Version(v)),
            None => return Err(RecordError::Malformed("no version".to_string())),
        }
        serde_json::from_value(value).map_err(malformed)
    }
}

/// `cell` as JSON. What JSON has no form for is an object with one field.
pub(crate) fn to_json(cell: &Cell) -> Value {
    match cell {
        Cell::Null => Value::Null,
        Cell::Int(v) => json!(v),
        Cell::Real(v) => match serde_json::Number::from_f64(*v) {
            Some(n) => Value::Number(n),
            None => json!({ "real": v.to_string() }),
        },
        Cell::Text(v) => json!(v),
        Cell::Blob(v) => {
            let hex: String = v.iter().map(|b| format!("{b:02x}")).collect();
            json!({ "blob": hex })
        }
    }
}

/// The cell [`to_json`] made `value` from.
pub(crate) fn from_json(value: &Value) -> Result<Cell, RecordError> {
    let bad = || RecordError::Malformed(format!("{value} is not a column value"));
    Ok(match value {
        Value::Null => Cell::Null,
        Value::String(s) => Cell::Text(s.clone()),
        Value::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(v), _) => Cell::Int(v),
            (None, Some(v)) if n.is_f64() => Cell::Real(v),
            _ => return Err(bad()),
        },
        Value::Object(o) if o.len() == 1 => match (o.get("real"), o.get("blob")) {
            (Some(Value::String(s)), _) => Cell::Real(s.parse().map_err(|_| bad())?),
            (_, Some(Value::String(s))) => Cell::Blob(unhex(s).ok_or_else(bad)?),
            _ => return Err(bad()),
        },
        _ => return Err(bad()),
    })
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    let digits: Vec<u8> = s
        .chars()
        .map(|c| c.to_digit(16).and_then(|d| u8::try_from(d).ok()))
        .collect::<Option<_>>()?;
    if !digits.len().is_multiple_of(2) {
        return None;
    }
    Some(
        digits
            .chunks(2)
            .map(|pair| pair.iter().fold(0, |byte, d| (byte << 4) | d))
            .collect(),
    )
}

impl From<&TableRows> for Rows {
    fn from(t: &TableRows) -> Self {
        Self {
            table: t.table.clone(),
            columns: t.columns.clone(),
            rows: t
                .rows
                .iter()
                .map(|r| r.iter().map(to_json).collect())
                .collect(),
        }
    }
}

impl TryFrom<&Rows> for TableRows {
    type Error = RecordError;

    fn try_from(t: &Rows) -> Result<Self, RecordError> {
        let mut rows = Vec::with_capacity(t.rows.len());
        for row in &t.rows {
            if row.len() != t.columns.len() {
                return Err(RecordError::Malformed(format!(
                    "a row of {} has {} values for {} columns",
                    t.table,
                    row.len(),
                    t.columns.len()
                )));
            }
            rows.push(row.iter().map(from_json).collect::<Result<_, _>>()?);
        }
        Ok(Self {
            table: t.table.clone(),
            columns: t.columns.clone(),
            rows,
        })
    }
}

/// Keys are text: many JSON readers round integers above 2^53.
mod key_text {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(key: &u64, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(key)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
        String::deserialize(d)?.parse().map_err(D::Error::custom)
    }
}

mod keys_text {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(keys: &[u64], s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(keys.iter().map(u64::to_string))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u64>, D::Error> {
        Vec::<String>::deserialize(d)?
            .iter()
            .map(|k| k.parse().map_err(D::Error::custom))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows() -> TableRows {
        TableRows {
            table: "variables".to_string(),
            columns: ["a", "b", "c", "d", "e", "f"].map(String::from).to_vec(),
            rows: vec![vec![
                Cell::Null,
                Cell::Int(i64::MIN),
                Cell::Real(1.0),
                Cell::Text("line\nbreak".to_string()),
                Cell::Blob(vec![0, 255, 16]),
                Cell::Real(f64::INFINITY),
            ]],
        }
    }

    fn bodies() -> Vec<Body> {
        let tables = vec![Rows::from(&rows())];
        vec![
            Body::Instance {
                key: u64::MAX,
                tables: tables.clone(),
            },
            Body::Patch {
                key: 1,
                tables: tables.clone(),
                removed: vec![Removed {
                    table: "jobs".to_string(),
                    id: BTreeMap::from([("key".to_string(), json!(4))]),
                }],
            },
            Body::Correlation { tables },
            Body::Delete {
                key: 1,
                descendants: vec![2, u64::MAX],
            },
            Body::DeleteDecision {
                instance: 0,
                evaluation: u64::MAX,
            },
            Body::Epoch {
                continues: Cursor::new(1, 9, 1),
            },
            Body::Gap {
                from: Cursor::new(1, 9, 1),
                reason: "lost".to_string(),
            },
        ]
    }

    #[test]
    fn every_kind_is_one_line_and_round_trips() {
        for body in bodies() {
            let record = Record::new(3, Cursor::new(1, 2, 3), body);
            let line = record.to_line().unwrap();
            assert!(!line.contains('\n'), "{line}");
            assert_eq!(Record::parse(&line), Ok(record));
        }
    }

    #[test]
    fn a_row_keeps_the_type_of_every_value() {
        let text = serde_json::to_string(&Rows::from(&rows())).unwrap();
        let back: Rows = serde_json::from_str(&text).unwrap();
        let back = TableRows::try_from(&back).unwrap();
        assert_eq!(format!("{back:?}"), format!("{:?}", rows()));
    }

    #[test]
    fn another_version_is_refused_as_such_whatever_its_shape() {
        assert_eq!(
            Record::parse(r#"{"v":2,"anything":[]}"#),
            Err(RecordError::Version(2))
        );
        for bad in ["{}", "", "[1]", r#"{"v":1}"#] {
            assert!(
                matches!(Record::parse(bad), Err(RecordError::Malformed(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn a_field_this_release_does_not_know_is_ignored() {
        let record = Record::new(1, Cursor::new(1, 1, 1), bodies().remove(3));
        let line = record.to_line().unwrap().replacen('{', r#"{"later":1,"#, 1);
        assert_eq!(Record::parse(&line), Ok(record));
    }

    #[test]
    fn malformed_rows_are_refused() {
        let mut short = Rows::from(&rows());
        short.rows[0].pop();
        assert!(TableRows::try_from(&short).is_err());
        for bad in [
            json!({"blob": "0"}),
            json!({"blob": "+f"}),
            json!({"real": "x"}),
            json!(true),
            json!(u64::MAX),
        ] {
            assert!(from_json(&bad).is_err(), "{bad}");
        }
    }
}
