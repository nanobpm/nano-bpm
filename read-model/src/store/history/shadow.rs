//! The history tables of a split store, as one table each (ADR 0075, Q1).
//!
//! On a pooled read connection of a split store, a temporary virtual table
//! hides each history table. It answers from the hot table and from every
//! segment of the running request ([`super::sources`]) that may hold a match,
//! so SQL written for one store needs no change. It fails when no request is
//! running: an answer from the hot rows alone would be wrong.
//!
//! It promises SQLite no order and re-checks nothing itself; SQLite sorts and
//! checks every row again. The declared searches do not read pages through it
//! (`query/read.rs` asks each store for the page, in order).

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::{CStr, CString, c_int};
use std::rc::Rc;

use rusqlite::types::{ToSqlOutput, ValueRef};
use rusqlite::vtab::{
    Context, CreateVTab, Filters, IndexConstraintOp, IndexInfo, Module, VTab, VTabConnection,
    VTabCursor, VTabKind,
};
use rusqlite::{Connection, ffi};

use super::codec::CORRELATIONS;
use super::sources::{self, Request, Source};
use super::{HistoryError, Segment};
use crate::store::PROCESS_INSTANCE_HISTORY_TABLES;

const NAME: &CStr = c"split_history";
const MODULE: &Module<'static, Shadow> = &Module::read_only_module();

/// The table of a planned statement, which depends on the store it runs on.
const TABLE: char = '\u{1}';

/// Hides every history table of `conn`.
pub(crate) fn install(conn: &Connection) -> rusqlite::Result<()> {
    conn.create_module(NAME, MODULE, None::<()>)?;
    for (t, _) in PROCESS_INSTANCE_HISTORY_TABLES {
        conn.execute_batch(&format!(
            "CREATE VIRTUAL TABLE temp.{t} USING split_history;"
        ))?;
    }
    Ok(())
}

fn failure(db: *mut ffi::sqlite3, code: c_int) -> rusqlite::Error {
    // SAFETY: `db` is the open connection the call that failed was made on.
    let message = unsafe {
        let m = ffi::sqlite3_errmsg(db);
        (!m.is_null()).then(|| CStr::from_ptr(m).to_string_lossy().into_owned())
    };
    rusqlite::Error::SqliteFailure(ffi::Error::new(code), message)
}

/// A prepared statement that borrows nothing, for a cursor to keep.
struct Raw(*mut ffi::sqlite3_stmt);

// SAFETY: a statement may move between threads with its connection, and the
// owner of a `Raw` always owns or outlives neither: it goes with `Source`.
unsafe impl Send for Raw {}

impl Raw {
    fn prepare(db: *mut ffi::sqlite3, sql: &str) -> rusqlite::Result<Self> {
        let sql = CString::new(sql)?;
        let mut stmt = std::ptr::null_mut();
        // SAFETY: `db` is open and `sql` ends with NUL.
        let code = unsafe {
            ffi::sqlite3_prepare_v3(
                db,
                sql.as_ptr(),
                -1,
                ffi::SQLITE_PREPARE_PERSISTENT as _,
                &mut stmt,
                std::ptr::null_mut(),
            )
        };
        if code != ffi::SQLITE_OK {
            return Err(failure(db, code));
        }
        Ok(Self(stmt))
    }

    fn bind(&self, args: &[Arg]) -> rusqlite::Result<()> {
        for (i, a) in (1..).zip(args) {
            // SAFETY: the statement is live; SQLite copies the bytes.
            let code = unsafe {
                match a {
                    Arg::Null => ffi::sqlite3_bind_null(self.0, i),
                    Arg::Int(v) => ffi::sqlite3_bind_int64(self.0, i, *v),
                    Arg::Real(v) => ffi::sqlite3_bind_double(self.0, i, *v),
                    Arg::Text(b) => ffi::sqlite3_bind_text64(
                        self.0,
                        i,
                        b.as_ptr().cast(),
                        b.len() as u64,
                        ffi::SQLITE_TRANSIENT(),
                        ffi::SQLITE_UTF8 as _,
                    ),
                    Arg::Blob(b) => ffi::sqlite3_bind_blob64(
                        self.0,
                        i,
                        b.as_ptr().cast(),
                        b.len() as u64,
                        ffi::SQLITE_TRANSIENT(),
                    ),
                }
            };
            if code != ffi::SQLITE_OK {
                return Err(self.failure(code));
            }
        }
        Ok(())
    }

    fn failure(&self, code: c_int) -> rusqlite::Error {
        // SAFETY: the statement is live, so its connection is too.
        failure(unsafe { ffi::sqlite3_db_handle(self.0) }, code)
    }

    /// Whether there is another row.
    fn step(&self) -> rusqlite::Result<bool> {
        // SAFETY: the statement is live.
        match unsafe { ffi::sqlite3_step(self.0) } {
            ffi::SQLITE_ROW => Ok(true),
            ffi::SQLITE_DONE => Ok(false),
            code => Err(self.failure(code)),
        }
    }

    fn reset(&self) {
        // SAFETY: the statement is live.
        unsafe {
            ffi::sqlite3_reset(self.0);
            ffi::sqlite3_clear_bindings(self.0);
        }
    }

    /// Column `i` of the current row. Valid until the next step or reset.
    fn column(&self, i: c_int) -> ValueRef<'_> {
        // SAFETY: called on a row only. The bytes are read before their length,
        // as SQLite asks, and live as long as the row.
        unsafe {
            let bytes = |p: *const u8| {
                let n = usize::try_from(ffi::sqlite3_column_bytes(self.0, i)).unwrap_or(0);
                if p.is_null() || n == 0 {
                    &[][..]
                } else {
                    std::slice::from_raw_parts(p, n)
                }
            };
            match ffi::sqlite3_column_type(self.0, i) {
                ffi::SQLITE_INTEGER => ValueRef::Integer(ffi::sqlite3_column_int64(self.0, i)),
                ffi::SQLITE_FLOAT => ValueRef::Real(ffi::sqlite3_column_double(self.0, i)),
                ffi::SQLITE_TEXT => ValueRef::Text(bytes(ffi::sqlite3_column_text(self.0, i))),
                ffi::SQLITE_BLOB => {
                    ValueRef::Blob(bytes(ffi::sqlite3_column_blob(self.0, i).cast()))
                }
                _ => ValueRef::Null,
            }
        }
    }
}

impl Drop for Raw {
    fn drop(&mut self) {
        // SAFETY: finalized once, and always before its connection closes.
        unsafe { ffi::sqlite3_finalize(self.0) };
    }
}

/// Idle statements of one connection, by their SQL.
#[derive(Default)]
pub(super) struct Statements(RefCell<BTreeMap<String, Vec<Raw>>>);

/// Statements with a different SQL kept per connection.
const KEPT: usize = 64;

impl Statements {
    fn take(&self, db: *mut ffi::sqlite3, sql: &str) -> rusqlite::Result<Raw> {
        let kept = self.0.borrow_mut().get_mut(sql).and_then(Vec::pop);
        kept.map_or_else(|| Raw::prepare(db, sql), Ok)
    }

    fn give(&self, sql: &str, stmt: Raw) {
        stmt.reset();
        let mut kept = self.0.borrow_mut();
        if let Some(same) = kept.get_mut(sql) {
            same.push(stmt);
            return;
        }
        if kept.len() >= KEPT {
            kept.pop_first();
        }
        kept.insert(sql.to_owned(), vec![stmt]);
    }
}

/// A value to compare with, kept for the segments that are read later.
enum Arg {
    Null,
    Int(i64),
    Real(f64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}

impl From<ValueRef<'_>> for Arg {
    fn from(v: ValueRef<'_>) -> Self {
        match v {
            ValueRef::Null => Self::Null,
            ValueRef::Integer(i) => Self::Int(i),
            ValueRef::Real(r) => Self::Real(r),
            ValueRef::Text(t) => Self::Text(t.to_vec()),
            ValueRef::Blob(b) => Self::Blob(b.to_vec()),
        }
    }
}

/// Whether no two rows of `table` have one rowid, whatever stores they are in.
/// Each store counts its own rowids, so only a rowid that is a key does, or one
/// that moves with its row. SQLite takes rows with one rowid for one row, for
/// example when it answers an `OR` with a lookup for each arm.
fn one_rowid_per_row(conn: &Connection, table: &str, key: &[String], key_type: &str) -> bool {
    let is_key = key.len() == 1 && key_type.eq_ignore_ascii_case("INTEGER");
    (is_key || table == CORRELATIONS) && sources::has_rowid(conn, table)
}

/// One history table on one connection.
#[repr(C)]
pub(crate) struct Shadow {
    /// SQLite requires it first.
    base: ffi::sqlite3_vtab,
    db: *mut ffi::sqlite3,
    table: &'static str,
    columns: Vec<String>,
    /// Whether a rowid names one row of all the stores ([`one_rowid_per_row`]).
    has_rowid: bool,
    /// The columns of each index and whether it is unique, the rowid included.
    indexes: Vec<(Vec<String>, bool)>,
    /// Statements on `db`.
    statements: Statements,
}

impl Shadow {
    fn column(&self, i: c_int) -> Option<&str> {
        match usize::try_from(i) {
            Ok(i) => self.columns.get(i).map(String::as_str),
            Err(_) => self.has_rowid.then_some("rowid"),
        }
    }
}

// SAFETY: `Shadow` is `repr(C)` and starts with its `sqlite3_vtab`.
unsafe impl<'vtab> VTab<'vtab> for Shadow {
    type Aux = ();
    type Cursor = Cursor<'vtab>;

    fn connect(
        db: &mut VTabConnection,
        _aux: Option<&()>,
        _module: &[u8],
        _database: &[u8],
        table: &[u8],
        _args: &[&[u8]],
    ) -> rusqlite::Result<(Cow<'static, CStr>, Self)> {
        let table = PROCESS_INSTANCE_HISTORY_TABLES
            .iter()
            .map(|(t, _)| *t)
            .find(|t| t.as_bytes() == table)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        // SAFETY: SQLite calls this on the open connection `db`. The borrowed
        // `Connection` does not close it and is gone before this returns.
        let (db, conn) = unsafe {
            let db = db.handle();
            (db, Connection::from_handle(db)?)
        };
        let described: Vec<(String, String)> = conn
            .prepare(&format!("PRAGMA main.table_info({table})"))?
            .query_map([], |r| Ok((r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let mut key: Vec<(i64, String, String)> = conn
            .prepare(&format!("PRAGMA main.table_info({table})"))?
            .query_map([], |r| Ok((r.get(5)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?;
        key.retain(|(at, _, _)| *at > 0);
        key.sort();
        let key_type = key.first().map_or("", |(_, _, ty)| ty).to_owned();
        let key: Vec<String> = key.into_iter().map(|(_, c, _)| c).collect();
        let has_rowid = one_rowid_per_row(&conn, table, &key, &key_type);
        let mut indexes = Vec::new();
        if has_rowid {
            indexes.push((vec!["rowid".to_owned()], true));
        }
        if !key.is_empty() {
            indexes.push((key.clone(), true));
        }
        let listed: Vec<(String, bool, bool)> = conn
            .prepare(&format!("PRAGMA main.index_list({table})"))?
            .query_map([], |r| Ok((r.get(1)?, r.get(2)?, r.get(4)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (name, unique, partial) in listed {
            if partial {
                continue;
            }
            let columns: Vec<Option<String>> = conn
                .prepare(&format!("PRAGMA main.index_info({name})"))?
                .query_map([], |r| r.get(2))?
                .collect::<rusqlite::Result<_>>()?;
            // Up to the first expression.
            let whole = columns.iter().all(Option::is_some);
            indexes.push((
                columns.into_iter().map_while(|c| c).collect(),
                unique && whole,
            ));
        }
        let columns: Vec<String> = described
            .iter()
            .map(|(c, ty)| format!("\"{c}\" {ty}"))
            .collect();
        // Without a rowid, SQLite tells rows apart by the primary key. It
        // refuses the table if there is none.
        let schema = CString::new(if has_rowid {
            format!("CREATE TABLE x({})", columns.join(", "))
        } else {
            let key: Vec<String> = key.iter().map(|c| format!("\"{c}\"")).collect();
            format!(
                "CREATE TABLE x({}, PRIMARY KEY ({})) WITHOUT ROWID",
                columns.join(", "),
                key.join(", ")
            )
        })?;
        Ok((
            Cow::Owned(schema),
            Self {
                base: ffi::sqlite3_vtab::default(),
                db,
                table,
                columns: described.into_iter().map(|(c, _)| c).collect(),
                has_rowid,
                indexes,
                statements: Statements::default(),
            },
        ))
    }

    /// Plans one statement for every store, passed on as text: the columns that
    /// are compared for equality with their argument, then the SQL.
    fn best_index(&self, info: &mut IndexInfo) -> rusqlite::Result<bool> {
        let used = info.col_used();
        let mut chosen: Vec<(usize, &str, &str)> = Vec::new();
        for (i, c) in info.constraints().enumerate() {
            let op = match c.operator() {
                IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_EQ => "=",
                IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_GT => ">",
                IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_GE => ">=",
                IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_LT => "<",
                IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_LE => "<=",
                IndexConstraintOp::SQLITE_INDEX_CONSTRAINT_IS => "IS",
                _ => continue,
            };
            if let Some(column) = self.column(c.column())
                && c.is_usable()
            {
                chosen.push((i, column, op));
            }
        }
        // Another collation would find rows this one leaves out.
        let mut plain = Vec::with_capacity(chosen.len());
        for c in chosen {
            if info.collation(c.0)?.eq_ignore_ascii_case("BINARY") {
                plain.push(c);
            }
        }
        let equal = |c: &str| plain.iter().any(|(_, p, op)| *p == c && *op == "=");
        let ranged = |c: &str| plain.iter().any(|(_, p, op)| *p == c && *op != "=");
        // As SQLite costs a table it has no statistics of.
        let (mut cost, mut rows) = (3_000_000.0, 1_000_000);
        for (columns, unique) in &self.indexes {
            let n = columns.iter().take_while(|c| equal(c)).count();
            let next = columns.get(n).is_some_and(|c| ranged(c));
            let (c, r) = match (n, next) {
                (n, _) if n == columns.len() && n > 0 && *unique => (10.0, 1),
                (0, false) => continue,
                (0, true) => (300_000.0, 250_000),
                (n, next) => {
                    let r = (10_i64 >> n.saturating_sub(1).min(3)).max(1);
                    let r = if next { (r / 2).max(1) } else { r };
                    (20.0 + 3.0 * r as f64, r)
                }
            };
            if c < cost {
                (cost, rows) = (c, r);
            }
        }
        let mut equals = Vec::new();
        let mut clauses = Vec::new();
        for (arg, (i, column, op)) in (1..).zip(&plain) {
            info.constraint_usage(*i).set_argv_index(arg);
            if *op == "=" {
                equals.push(format!("{column}={arg}"));
            }
            clauses.push(format!("{column} {op} ?{arg}"));
        }
        let mut select = vec![if self.has_rowid { "rowid" } else { "0" }.to_owned()];
        for (i, c) in self.columns.iter().enumerate() {
            // The last bit stands for all columns from there on.
            let read = used & (1 << i.min(63)) != 0;
            select.push(if read {
                format!("\"{c}\"")
            } else {
                "NULL".to_owned()
            });
        }
        let filter = if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        };
        info.set_idx_str(&format!(
            "{};SELECT {} FROM {TABLE}{filter}",
            equals.join(","),
            select.join(", ")
        ));
        info.set_estimated_cost(cost);
        info.set_estimated_rows(rows);
        Ok(true)
    }

    fn open(&'vtab mut self) -> rusqlite::Result<Cursor<'vtab>> {
        Ok(Cursor {
            base: ffi::sqlite3_vtab_cursor::default(),
            shadow: self,
            at: None,
            hot_sql: String::new(),
            segment_sql: String::new(),
            args: Vec::new(),
            request: None,
            left: Vec::new(),
        })
    }
}

impl CreateVTab<'_> for Shadow {
    const KIND: VTabKind = VTabKind::Default;
}

/// A scan of the hot table and then of each segment.
#[repr(C)]
pub(crate) struct Cursor<'vtab> {
    /// SQLite requires it first.
    base: ffi::sqlite3_vtab_cursor,
    shadow: &'vtab Shadow,
    /// The running statement, and its segment unless it reads the hot table.
    at: Option<(Raw, Option<Rc<Source>>)>,
    hot_sql: String,
    segment_sql: String,
    args: Vec<Arg>,
    request: Option<Rc<Request>>,
    /// The segments still to read, the next one last.
    left: Vec<Segment>,
}

impl Cursor<'_> {
    /// Ends the running statement and keeps it for the next scan.
    fn finish(&mut self) {
        if let Some((stmt, source)) = self.at.take() {
            match source {
                Some(s) => s.statements.give(&self.segment_sql, stmt),
                None => self.shadow.statements.give(&self.hot_sql, stmt),
            }
        }
    }

    /// Moves to the next row, in the next store if this one has no more.
    fn advance(&mut self) -> rusqlite::Result<()> {
        loop {
            let Some((stmt, _)) = &self.at else {
                return Ok(());
            };
            if stmt.step()? {
                return Ok(());
            }
            self.finish();
            let (Some(segment), Some(request)) = (self.left.pop(), &self.request) else {
                return Ok(());
            };
            let source = request.source(&segment)?;
            // SAFETY: the statement goes back to `source` or is finalized
            // before it, and `source` keeps the connection open.
            let db = unsafe { source.conn.handle() };
            let stmt = source.statements.take(db, &self.segment_sql)?;
            stmt.bind(&self.args)?;
            self.at = Some((stmt, Some(source)));
        }
    }
}

impl Drop for Cursor<'_> {
    fn drop(&mut self) {
        self.finish();
    }
}

// SAFETY: `Cursor` is `repr(C)` and starts with its `sqlite3_vtab_cursor`.
unsafe impl VTabCursor for Cursor<'_> {
    fn filter(
        &mut self,
        _idx_num: c_int,
        idx_str: Option<&str>,
        args: &Filters<'_>,
    ) -> rusqlite::Result<()> {
        self.finish();
        self.left.clear();
        let (equals, sql) = idx_str
            .and_then(|s| s.split_once(';'))
            .ok_or(rusqlite::Error::InvalidQuery)?;
        let request = sources::request_of(self.shadow.db as usize)
            .ok_or_else(|| HistoryError::Blocked("no request is open on this reader".to_owned()))?;
        self.args = args.iter().map(Arg::from).collect();
        let equal: Vec<(&str, i64)> = equals
            .split(',')
            .filter_map(|e| {
                let (column, arg) = e.split_once('=')?;
                let at = arg.parse::<usize>().ok()?.checked_sub(1)?;
                match self.args.get(at)? {
                    Arg::Int(v) => Some((column, *v)),
                    _ => None,
                }
            })
            .collect();
        self.left = request.holding(self.shadow.table, &equal)?;
        self.request = Some(request);
        self.hot_sql = sql.replace(TABLE, &format!("main.{}", self.shadow.table));
        self.segment_sql = sql.replace(TABLE, self.shadow.table);
        let stmt = self.shadow.statements.take(self.shadow.db, &self.hot_sql)?;
        stmt.bind(&self.args)?;
        self.at = Some((stmt, None));
        self.advance()
    }

    fn next(&mut self) -> rusqlite::Result<()> {
        self.advance()
    }

    fn eof(&self) -> bool {
        self.at.is_none()
    }

    fn column(&self, ctx: &mut Context, i: c_int) -> rusqlite::Result<()> {
        match &self.at {
            Some((stmt, _)) => {
                ctx.set_result(ToSqlOutput::Borrowed(stmt.column(i.saturating_add(1))))
            }
            None => Ok(()),
        }
    }

    fn rowid(&self) -> rusqlite::Result<i64> {
        match &self.at {
            Some((stmt, _)) => Ok(stmt.column(0).as_i64().unwrap_or(0)),
            None => Ok(0),
        }
    }
}
