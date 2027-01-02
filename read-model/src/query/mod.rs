//! The declarative read-model query layer (ADR 0073, epic #3641).
//!
//! One compiler for every search resource: a family declares its fields
//! ([`FieldDecl`]) and the indexes that serve them ([`IndexDecl`]) in
//! `query::resources::<family>`; a search is a [`QuerySpec`] that
//! [`compile`] turns into SQL `WHERE` / `ORDER BY` / keyset pagination, and
//! [`select_page`] runs in two phases (narrow to the page's keys under an
//! explicit [`RowBudget`], then fetch only those rows), evaluating whatever
//! SQL cannot express in memory over the pushed-down candidates and returning
//! [`QueryStats`] for per-route metrics.
//!
//! Everything executes through [`ReadStore::with_read_conn`](crate::ReadStore::with_read_conn)
//! (`conn.rs`), on both backends: the gateway's file-backed SQLite and
//! engine-wasm's in-memory one are the same [`ReadStore`](crate::ReadStore).

pub mod compiler;
pub mod conn;
pub mod cost_scaling;
pub mod error;
pub mod field;
mod negation;
pub mod read;
pub mod resources;
pub mod step_budget;
pub mod testing;

/// The maximum result window of an offset page (#3984): `page.from` plus
/// the page's `limit` may not exceed it, as Camunda 8 search enforces. An
/// offset page is served by reading `from + limit` keys and dropping the
/// first `from`, so this bounds the deepest offset read; deeper pages use a
/// cursor (`searchAfter` / `searchBefore`). The single source the REST
/// gateway's guard and the cost-scaling guard share.
pub const MAX_RESULT_WINDOW: usize = 10_000;

pub use compiler::{
    CompiledQuery, Cursor, PageDirection, Predicate, QuerySpec, Sort, WhereClauses, compile,
    eval_predicate, like_matches, like_prefix, order_criteria, predicate_clauses,
    prefix_upper_bound, validate, value_cmp,
};
pub use error::ReadModelError;
pub use field::{
    ALL_OPS, ColumnType, ExprSeed, FieldDecl, FieldSeed, INDEX_PREFIX, IndexDecl, LiteralGuard,
    MixedArms, Op, PrefixGuard, ResourceDecl, Value,
};
pub use read::{
    Allowance, Page, QueryStats, RESIDUAL_BATCH, RESIDUAL_CHUNK, ReadOptions, RowBudget,
    candidate_keys, count_matching, count_matching_capped, count_matching_capped_stats,
    count_matching_capped_steps, count_matching_capped_within, count_matching_within,
    cursor_sort_values, explain, merge_key_pages, merge_key_pages_sourced, select_page,
    select_page_batched,
};
/// The SQL driver the layer speaks, re-exported so family code and tests in
/// downstream crates use the same `rusqlite` the store links.
pub use rusqlite;

#[cfg(test)]
mod tests;
