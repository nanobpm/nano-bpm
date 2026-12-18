//! The query layer's error type.

use std::fmt;

/// Every failure the declarative query layer (ADR 0072) can report.
///
/// The layer fails closed: an undeclared field, a value of the wrong type or a
/// search that would scan more rows than its explicit budget is an error, never
/// a silent full-table read.
#[derive(Debug)]
pub enum ReadModelError {
    /// The underlying SQLite call failed.
    Sqlite(rusqlite::Error),
    /// A filter or sort names a field the resource does not declare.
    UnknownField {
        resource: &'static str,
        field: String,
    },
    /// A sort names a declared field that is not declared `sortable`.
    UnsortableField {
        resource: &'static str,
        field: String,
    },
    /// A filter value does not fit its field (wrong type, NULL in a comparison,
    /// wrong arity for the operator).
    InvalidValue { field: String, reason: &'static str },
    /// A column read back a SQLite type the layer does not model (REAL/BLOB).
    UnsupportedColumnValue { column: &'static str },
    /// The search would scan more rows than its explicit row budget.
    RowBudgetExceeded { budget: usize },
}

impl fmt::Display for ReadModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(e) => write!(f, "read-model query failed: {e}"),
            Self::UnknownField { resource, field } => {
                write!(f, "{resource} declares no field `{field}`")
            }
            Self::UnsortableField { resource, field } => {
                write!(f, "{resource} field `{field}` is not sortable")
            }
            Self::InvalidValue { field, reason } => {
                write!(f, "invalid value for `{field}`: {reason}")
            }
            Self::UnsupportedColumnValue { column } => {
                write!(f, "column `{column}` holds an unsupported SQLite type")
            }
            Self::RowBudgetExceeded { budget } => {
                write!(f, "search exceeded its row budget of {budget} rows")
            }
        }
    }
}

impl std::error::Error for ReadModelError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite(e) => Some(e),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for ReadModelError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}
