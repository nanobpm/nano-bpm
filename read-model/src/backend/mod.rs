//! The backend seam: how a `rusqlite::Connection` for the read model is opened
//! and configured. Everything above this module (the schema, projection and read
//! queries in [`crate::store`]) is backend-agnostic and speaks `rusqlite`; the
//! only thing that differs between a real C SQLite and the in-memory wasm SQLite
//! is *how the connection is created and tuned*, which is exactly what this
//! module abstracts.
//!
//! Feature selection:
//! * `native` (default) — [`native::open_connection`], a real (bundled) C SQLite
//!   with the read model's file/WAL tuning. Wins if both features are enabled
//!   (the server never enables `wasm`).
//! * `wasm` (only, no `native`) — [`wasm::open_connection`], an in-memory SQLite
//!   for `wasm32` via `sqlite-wasm-rs` (MemoryVFS).
//!
//! Both expose the identical seam:
//!
//! ```ignore
//! pub fn open_connection(path: Option<&std::path::Path>) -> rusqlite::Result<rusqlite::Connection>;
//! ```
//!
//! so [`crate::store::ReadStore::open`] is written once against it.

// At least one backend feature must be enabled. With neither `native` nor
// `wasm`, the `open_connection` seam below is never defined, so every downstream
// use in [`crate::store`] fails to compile with a diffuse "cannot find
// `open_connection`" cascade. Fail fast here instead, with a message that names
// the actual misconfiguration. (Both features may be on at once — `native` wins,
// see below — so the constraint is "at least one", not "exactly one".)
#[cfg(not(any(feature = "native", feature = "wasm")))]
compile_error!(
    "nanobpmn-read-model requires a backend feature: enable `native` (the default) or `wasm`. \
     With neither, the `open_connection` seam is never defined."
);

#[cfg(feature = "native")]
pub(crate) mod native;

// Only compile the wasm backend when `wasm` is enabled *and* `native` is not: the
// two are mutually usable independently, and when both happen to be on (not a
// configuration the server or engine-wasm use) `native` is the one selected
// below, so the wasm module would otherwise be dead code that still has to
// type-check its body.
#[cfg(all(feature = "wasm", not(feature = "native")))]
pub(crate) mod wasm;

#[cfg(feature = "native")]
pub(crate) use native::{
    init_in_memory, keep_temp_in_memory, open_connection, size_archive_cache,
    size_projection_cache, wal_autocheckpoint_pages,
};
#[cfg(all(feature = "wasm", not(feature = "native")))]
pub(crate) use wasm::{
    init_in_memory, keep_temp_in_memory, open_connection, size_archive_cache,
    size_projection_cache, wal_autocheckpoint_pages,
};

/// Statements each read-model connection keeps prepared (#4515).
///
/// Every query and projection write goes through rusqlite's per-connection
/// LRU statement cache (`prepare_cached`). rusqlite's default holds 16
/// statements, while one export cycles through far more distinct statements
/// than that, so the LRU evicted each one just before it was needed again and
/// every event re-compiled its SQL: adding one statement to the hot path
/// halved the projection's throughput, and under steady load the export
/// backlog (and search visibility lag) grew without bound. The capacity sits
/// well above the number of distinct cached statements in the crate, so the
/// steady state compiles nothing; `statement_cache_tests` fails if it stops
/// doing so.
pub(crate) const STATEMENT_CACHE_CAPACITY: usize = 512;

/// Sizes `conn`'s statement cache to [`STATEMENT_CACHE_CAPACITY`]. Every
/// long-lived connection the read model opens calls it, so none falls back to
/// rusqlite's default.
pub(crate) fn size_statement_cache(conn: &rusqlite::Connection) {
    conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
}
