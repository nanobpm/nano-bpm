//! The connection seam of the query layer (ADR 0072, seam (a)).
//!
//! The query layer executes ONLY through [`ReadStore::with_read_conn`]. Nothing
//! in `query/` takes the store's writer lock or touches its connection field
//! directly. Today the seam is backed by the store's single connection (the
//! same lock the read methods in `store.rs` take); the read-pool task swaps
//! the backing for a pool of read-only WAL connections WITHOUT changing this
//! signature, so every family migration written against it keeps working.

use rusqlite::Connection;

use super::ReadModelError;
use crate::ReadStore;

impl ReadStore {
    /// Runs `f` against a connection suitable for read-only queries.
    ///
    /// `f` must not write: the backing may become a read-only connection.
    pub fn with_read_conn<R>(
        &self,
        f: impl FnOnce(&Connection) -> Result<R, ReadModelError>,
    ) -> Result<R, ReadModelError> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        f(&conn)
    }
}

/// Residual-predicate callback for [`ReadStore::select_keys`]: decides the
/// predicates SQL could not express for one candidate key, reading whatever it
/// needs through the same connection.
pub type ResidualFn<'a> =
    dyn FnMut(&Connection, i64, &[super::Predicate]) -> Result<bool, ReadModelError> + 'a;

impl ReadStore {
    /// Phase 1 of a search (ADR 0072) on this store: the page's keys, in sort
    /// order, under `opts`' row budget. The shared search pipelines reach it
    /// through `nanobpmn_search::source::ReadSource::select_keys`, so the
    /// gateway's sharded read model and engine-wasm's in-memory store run one
    /// pipeline; phase 2 fetches the wide rows for the returned keys only.
    pub fn select_keys(
        &self,
        resource: &super::ResourceDecl,
        spec: &super::QuerySpec,
        opts: super::ReadOptions,
        residual: &mut ResidualFn<'_>,
    ) -> Result<(super::Page<i64>, super::QueryStats), ReadModelError> {
        self.with_read_conn(|conn| {
            super::select_page(conn, resource, spec, opts, residual, |_, keys| {
                Ok(keys.to_vec())
            })
        })
    }
}
