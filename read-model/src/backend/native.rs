//! The `native` backend: a real, file-or-memory C SQLite via `rusqlite`'s
//! `bundled` build. This is byte-for-byte the connection setup the gateway
//! `server` has always used for its read-model store.

use std::path::Path;
use std::sync::Mutex;

use rusqlite::Connection;
use rusqlite::backup::Backup;

/// WAL autocheckpoint threshold in pages for the read-model store. Default 12288
/// (~48 MiB at the 4 KiB page size), 12x SQLite's built-in 1000, chosen to
/// coalesce repeated dirties of hot pages before they are copied back into the
/// main DB. Acts as the always-safe backstop bound on the WAL (works even when no
/// adaptive pruner runs). `NANOBPMN_READ_WAL_AUTOCHECKPOINT` overrides; 0 disables
/// SQLite's automatic checkpoint entirely (only safe when a pruner checkpoints).
pub(crate) fn wal_autocheckpoint_pages() -> i64 {
    std::env::var("NANOBPMN_READ_WAL_AUTOCHECKPOINT")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|v| *v >= 0)
        .unwrap_or(12288)
}

/// Page cache of a file-backed store's projection connection, in KiB. Default
/// 64 MiB; `NANOBPMN_READ_CACHE_KIB` overrides.
///
/// SQLite's built-in default is 2 MiB. The projection inserts into dozens of
/// secondary indexes, many keyed by an unordered value, so once those B-trees
/// outgrow the cache each event re-reads the leaves it touches, and the cost of
/// an event rises with the size of the store (#4571). SQLite allocates cache
/// pages as it uses them, so a small store does not pay for the ceiling.
fn projection_cache_kib() -> i64 {
    std::env::var("NANOBPMN_READ_CACHE_KIB")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(64 * 1024)
}

/// Sizes the page cache of `conn`, a store's long-lived projection connection
/// ([`projection_cache_kib`]). Only that connection gets it: there is one per
/// open shard, while the pooled readers and the capture connection are many or
/// have their cache emptied by every projection commit.
pub(crate) fn size_projection_cache(conn: &Connection) -> rusqlite::Result<()> {
    // Negative: KiB rather than pages.
    conn.pragma_update(None, "cache_size", -projection_cache_kib())
}

/// Page cache of the terminal archive a capture connection keeps attached:
/// 16 MiB. The archive has one writer, so its cache survives between holds, and
/// with SQLite's 2 MiB default a capture re-read more of the archive's index
/// leaves the more the archive held (#4571).
const ARCHIVE_CACHE_KIB: i64 = 16 * 1024;

/// Sizes `conn`'s cache of the attached archive `schema` ([`ARCHIVE_CACHE_KIB`]).
pub(crate) fn size_archive_cache(conn: &Connection, schema: &str) -> rusqlite::Result<()> {
    conn.pragma_update(Some(schema), "cache_size", -ARCHIVE_CACHE_KIB)
}

/// Keeps `conn`'s statement journals and TEMP tables in memory (#4571).
///
/// A statement that may have to be undone alone journals each page it changes.
/// SQLite holds that journal in memory up to 64 KiB (16 pages), which one
/// insert into a table with many indexes exceeds. It then moves it to a
/// temporary file and, because only an in-memory journal is truncated, every
/// later statement of the same transaction writes its pages to that file too.
/// The larger the store (deeper trees) and the batch (more statements after the
/// spill), the more of an export was spent on those writes.
///
/// Changing the setting drops the connection's TEMP objects, and it also makes
/// index builds sort in memory. So a store sets it after its migrations and
/// index builds, and before it installs its TEMP triggers.
pub(crate) fn keep_temp_in_memory(conn: &Connection) -> rusqlite::Result<()> {
    conn.pragma_update(None, "temp_store", "MEMORY")
}

/// Opens (and tunes) the read-model connection at `path`, or an in-memory
/// database when `path` is `None`.
///
/// For a file-backed store the read model is a *derived* projection: on boot it
/// is rebuilt from the journal (the source of truth) by replaying events past
/// `exported_position`, so its own fsync durability is not load-bearing. We
/// therefore run WAL + `synchronous=NORMAL`: this removes the per-commit fsync
/// media barrier from the exporter's hot loop (the single per-node projection
/// thread all partitions funnel through) while still surviving app crashes; an
/// OS/power loss at worst rewinds the projection, which boot catch-up rebuilds.
/// A tie in these numbers is the read-model exporter's throughput ceiling, so
/// this is the cheapest lever on it. `synchronous` can be overridden via
/// `NANOBPMN_READ_SYNC` (e.g. FULL to restore the old durability, OFF to isolate
/// fsync cost in a spike). In-memory stores skip this (no journal file).
pub(crate) fn open_connection(path: Option<&Path>) -> rusqlite::Result<Connection> {
    let mut conn = match path {
        Some(p) => Connection::open(p)?,
        None => Connection::open_in_memory()?,
    };
    crate::query::step_budget::install(&mut conn)?;
    super::size_statement_cache(&conn);
    if path.is_some() {
        let sync = std::env::var("NANOBPMN_READ_SYNC").unwrap_or_else(|_| "NORMAL".into());
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", &sync)?;
        // WAL autocheckpoint threshold (pages). SQLite's built-in default is
        // 1000 (~4 MiB), which under a sustained projection flood checkpoints
        // hot pages back into the multi-hundred-MB main DB extremely often —
        // rewriting the same index / freelist / recently-inserted leaf pages
        // over and over and amplifying *physical* disk writes ~100x over the
        // logical change. A larger window coalesces repeated dirties of a page
        // into a single copy-back, cutting checkpoint write volume (and thus
        // disk saturation and the fsync-latency it inflates on a shared disk)
        // roughly in proportion. This is the backstop bound; when the adaptive
        // pruner runs it checkpoints off the exporter thread at a lower
        // threshold (see `maybe_checkpoint_wal`) so this rarely fires inline.
        // `NANOBPMN_READ_WAL_AUTOCHECKPOINT` overrides (0 disables auto).
        conn.pragma_update(None, "wal_autocheckpoint", wal_autocheckpoint_pages())?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
    }
    Ok(conn)
}

/// The empty in-memory store every other one is copied from, once built.
static EMPTY_STORE: Mutex<Option<Connection>> = Mutex::new(None);

/// Brings the empty in-memory database `conn` to what `build` makes of one.
/// There is one `build` per process: it runs once, and its result is copied
/// into every database after that.
///
/// Parsing the schema and creating the search indexes is all CPU time, and far
/// more than copying the pages they leave. A node opens such a store for each
/// partition it was promoted to while its boot waits, and building the schema
/// each time was most of the CPU time of that boot (#5102).
pub(crate) fn init_in_memory(
    conn: &mut Connection,
    build: fn(&Connection) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    // Set only once complete and never written again, so a panic of another
    // holder leaves it usable.
    let mut empty = EMPTY_STORE.lock().unwrap_or_else(|e| e.into_inner());
    let source = match &mut *empty {
        Some(source) => source,
        none => {
            let source = Connection::open_in_memory()?;
            build(&source)?;
            none.insert(source)
        }
    };
    // All pages in one step; nothing else uses either database.
    Backup::new(source, conn)?.run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
}
