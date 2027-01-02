//! Moves a unit's rows between a SQLite file and [`TableRows`], the
//! database-independent form [`super::HistoryStore`] speaks.

use rusqlite::{Connection, params_from_iter, types::ValueRef};

use super::{Cell, HistoryError, TableRows, UnitId};
use crate::query::step_budget::settle;
use crate::store::PROCESS_INSTANCE_HISTORY_TABLES;

/// The table a remote correlation's only row is in.
pub(in crate::store) const CORRELATIONS: &str = "correlated_message_subscriptions";

/// `(table, WHERE clause, parameters)` of everything that belongs to `id`.
pub(super) fn parts_of(id: UnitId) -> Vec<(&'static str, String, Vec<i64>)> {
    match id {
        UnitId::Instance(k) => PROCESS_INSTANCE_HISTORY_TABLES
            .iter()
            .map(|(t, c)| (*t, format!("{c} = ?1"), vec![k as i64]))
            .collect(),
        UnitId::Correlation(m, s) => vec![(
            CORRELATIONS,
            "message_key = ?1 AND subscription_key = ?2".to_string(),
            vec![m as i64, s as i64],
        )],
    }
}

/// Tracking of the tokens that wait at a join (#4207). An ended instance has
/// none waiting, and the row keys are only unique within one store, so a row
/// that moved could not always come back. It is deleted, never moved.
pub(in crate::store) const NOT_MOVED: &str = "join_waiting_flows";

/// The ascending rowids of a unit's rows, by table, as [`read_rows_with_ids`]
/// found them. Only of use for the file they were read from.
pub(super) type RowIds = Vec<(&'static str, Vec<i64>)>;

/// Every row of `id` in `conn` that moves; tables without one are left out.
pub(in crate::store) fn read_rows(
    conn: &Connection,
    id: UnitId,
) -> rusqlite::Result<Vec<TableRows>> {
    Ok(read_rows_with_ids(conn, id)?.0)
}

/// [`read_rows`], and which rows these are.
pub(super) fn read_rows_with_ids(
    conn: &Connection,
    id: UnitId,
) -> rusqlite::Result<(Vec<TableRows>, RowIds)> {
    let (mut out, mut ids) = (Vec::new(), Vec::new());
    for part in parts_of(id).into_iter().filter(|(t, ..)| *t != NOT_MOVED) {
        let table = part.0;
        if let Some((rows, rowids)) = read_part(conn, part)? {
            out.push(rows);
            ids.push((table, rowids));
        }
    }
    Ok((out, ids))
}

/// The rows of `id` in `table`, if it has any there.
pub(super) fn read_table(
    conn: &Connection,
    id: UnitId,
    table: &str,
) -> rusqlite::Result<Option<TableRows>> {
    match parts_of(id).into_iter().find(|(t, ..)| *t == table) {
        Some(part) => Ok(read_part(conn, part)?.map(|(rows, _)| rows)),
        None => Ok(None),
    }
}

pub(in crate::store) fn read_part(
    conn: &Connection,
    (table, filter, params): (&'static str, String, Vec<i64>),
) -> rusqlite::Result<Option<(TableRows, Vec<i64>)>> {
    // Searches name and order correlations by the rowid, so it moves too.
    let rowid = if table == CORRELATIONS {
        "rowid AS rowid, "
    } else {
        ""
    };
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT rowid, {rowid}* FROM main.{table} WHERE {filter} ORDER BY rowid"
    ))?;
    let columns: Vec<String> = stmt.column_names().skip(1).map(|c| c.to_string()).collect();
    let mut rows = stmt.query(params_from_iter(params))?;
    let (mut found, mut rowids) = (Vec::new(), Vec::new());
    while let Some(r) = rows.next()? {
        let mut cells = Vec::with_capacity(columns.len());
        for i in 1..=columns.len() {
            cells.push(match r.get_ref(i)? {
                ValueRef::Null => Cell::Null,
                ValueRef::Integer(v) => Cell::Int(v),
                ValueRef::Real(v) => Cell::Real(v),
                ValueRef::Text(v) => Cell::Text(String::from_utf8_lossy(v).into_owned()),
                ValueRef::Blob(v) => Cell::Blob(v.to_vec()),
            });
        }
        found.push(cells);
        rowids.push(r.get(0)?);
    }
    Ok((!found.is_empty()).then(|| {
        let rows = TableRows {
            table: table.to_string(),
            columns,
            rows: found,
        };
        (rows, rowids)
    }))
}

/// Deletes every row of `id` from `conn`.
pub(super) fn delete_rows(conn: &Connection, id: UnitId) -> rusqlite::Result<usize> {
    let mut n = 0;
    for (table, filter, params) in parts_of(id) {
        n += conn
            .prepare_cached(&format!("DELETE FROM main.{table} WHERE {filter}"))?
            .execute(params_from_iter(params))?;
    }
    Ok(n)
}

/// `c` as a parameter.
pub(in crate::store) fn value(c: &Cell) -> rusqlite::types::Value {
    match c {
        Cell::Null => rusqlite::types::Value::Null,
        Cell::Int(v) => rusqlite::types::Value::Integer(*v),
        Cell::Real(v) => rusqlite::types::Value::Real(*v),
        Cell::Text(v) => rusqlite::types::Value::Text(v.clone()),
        Cell::Blob(v) => rusqlite::types::Value::Blob(v.clone()),
    }
}

/// Inserts `rows` into `conn`, which must not hold them.
pub(super) fn write_rows(conn: &Connection, rows: &[TableRows]) -> rusqlite::Result<()> {
    for t in rows {
        write_rows_to(conn, &format!("main.{}", t.table), t)?;
    }
    Ok(())
}

/// Inserts `t` into the table named `into`.
pub(super) fn write_rows_to(conn: &Connection, into: &str, t: &TableRows) -> rusqlite::Result<()> {
    let marks: Vec<String> = (1..=t.columns.len()).map(|i| format!("?{i}")).collect();
    let mut stmt = conn.prepare_cached(&format!(
        "INSERT INTO {into} ({}) VALUES ({})",
        t.columns.join(", "),
        marks.join(", ")
    ))?;
    for row in &t.rows {
        stmt.execute(params_from_iter(row.iter().map(value)))?;
        settle(&stmt)?;
    }
    Ok(())
}

/// One column of `table`'s first row.
pub(super) fn cell<'a>(rows: &'a [TableRows], table: &str, column: &str) -> Option<&'a Cell> {
    let t = rows.iter().find(|t| t.table == table)?;
    let i = t.columns.iter().position(|c| c == column)?;
    t.rows.first()?.get(i)
}

/// The integers in `column` of every row of `table`.
pub(super) fn ints(rows: &[TableRows], table: &str, column: &str) -> Vec<i64> {
    let Some(t) = rows.iter().find(|t| t.table == table) else {
        return Vec::new();
    };
    let Some(i) = t.columns.iter().position(|c| c == column) else {
        return Vec::new();
    };
    t.rows
        .iter()
        .filter_map(|r| match r.get(i) {
            Some(Cell::Int(v)) => Some(*v),
            _ => None,
        })
        .collect()
}

/// Serializes `rows`, to keep a copy a newer batch replaces in its own file.
pub(super) fn encode(rows: &[TableRows]) -> Vec<u8> {
    fn bytes(out: &mut Vec<u8>, b: &[u8]) {
        out.extend((b.len() as u64).to_le_bytes());
        out.extend(b);
    }
    let mut out = Vec::new();
    out.extend((rows.len() as u64).to_le_bytes());
    for t in rows {
        bytes(&mut out, t.table.as_bytes());
        out.extend((t.columns.len() as u64).to_le_bytes());
        for c in &t.columns {
            bytes(&mut out, c.as_bytes());
        }
        out.extend((t.rows.len() as u64).to_le_bytes());
        for c in t.rows.iter().flatten() {
            match c {
                Cell::Null => out.push(0),
                Cell::Int(v) => {
                    out.push(1);
                    out.extend(v.to_le_bytes());
                }
                Cell::Real(v) => {
                    out.push(2);
                    out.extend(v.to_le_bytes());
                }
                Cell::Text(v) => {
                    out.push(3);
                    bytes(&mut out, v.as_bytes());
                }
                Cell::Blob(v) => {
                    out.push(4);
                    bytes(&mut out, v);
                }
            }
        }
    }
    out
}

/// Reads what [`encode`] wrote.
pub(super) fn decode(data: &[u8]) -> Result<Vec<TableRows>, HistoryError> {
    struct Input<'a>(&'a [u8]);
    impl<'a> Input<'a> {
        fn take(&mut self, n: usize) -> Option<&'a [u8]> {
            let (head, tail) = self.0.split_at_checked(n)?;
            self.0 = tail;
            Some(head)
        }
        fn word(&mut self) -> Option<[u8; 8]> {
            self.take(8)?.try_into().ok()
        }
        fn len(&mut self) -> Option<usize> {
            usize::try_from(u64::from_le_bytes(self.word()?)).ok()
        }
        fn bytes(&mut self) -> Option<&'a [u8]> {
            let n = self.len()?;
            self.take(n)
        }
        fn text(&mut self) -> Option<String> {
            String::from_utf8(self.bytes()?.to_vec()).ok()
        }
        fn cell(&mut self) -> Option<Cell> {
            Some(match self.take(1)?.first()? {
                0 => Cell::Null,
                1 => Cell::Int(i64::from_le_bytes(self.word()?)),
                2 => Cell::Real(f64::from_le_bytes(self.word()?)),
                3 => Cell::Text(self.text()?),
                4 => Cell::Blob(self.bytes()?.to_vec()),
                _ => return None,
            })
        }
        fn tables(&mut self) -> Option<Vec<TableRows>> {
            let mut out = Vec::new();
            for _ in 0..self.len()? {
                let table = self.text()?;
                let mut columns = Vec::new();
                for _ in 0..self.len()? {
                    columns.push(self.text()?);
                }
                let mut rows = Vec::new();
                for _ in 0..self.len()? {
                    let mut row = Vec::with_capacity(columns.len());
                    for _ in 0..columns.len() {
                        row.push(self.cell()?);
                    }
                    rows.push(row);
                }
                out.push(TableRows {
                    table,
                    columns,
                    rows,
                });
            }
            Some(out)
        }
    }
    Input(data)
        .tables()
        .ok_or_else(|| HistoryError::Database("a replaced copy is corrupt".to_string()))
}
