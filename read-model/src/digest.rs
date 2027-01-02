//! Read-model consistency digests (ADR 0074 section 4, #4332).
//!
//! A standby is `ready` only when its history equals the source's at one
//! journal position both sides name. Per table, the digest is the row count
//! plus a hash of every row's values, timestamps included, so a history with
//! the right rows but a shifted `end_date_ms` fails the check.
//!
//! Two plans decide what is hashed ([`DigestPlan`]):
//!
//! * **Full** (same schema version and same hashing rules,
//!   [`HISTORY_DIGEST_RULES`], on both sides): every column of every
//!   history table. A column the read model repairs on every open
//!   ([`UNGATED_REPAIRS`]) is hashed as its repaired value, so a faithful copy
//!   this release has not opened yet still matches.
//! * **Normalized** (different schema versions or hashing rules): only the tables and columns
//!   both schemas define, minus the columns a migration between the two
//!   versions rewrites or backfills ([`MIGRATION_CHANGES`]) and those the newer
//!   release projects differently ([`PROJECTION_CHANGES`]). The newer side ran
//!   that code and the older side did not, so those values cannot be
//!   compared; every other value is still compared exactly. What the plan
//!   leaves out is carried into the result ([`NotCompared`]), so agreement is
//!   [`HistoryComparison::PartialMatch`], never a full match. The base copy
//!   itself is checked with the full digest at the copy position, before the
//!   standby migrates it (#4397), so the left-out values are verified there.
//!
//! Storage bookkeeping is never hashed: the `meta` table (schema version,
//! fingerprint, backfill flags, cursors), SQLite's own tables, migration
//! scratch tables and derived lookup tables ([`is_bookkeeping_table`]).
//!
//! **Bounded memory, no stall.** Rows stream through one prepared statement
//! and fold into an order-independent sum of row hashes, so nothing is sorted
//! or buffered whatever the table size. [`digest_file`] reads through its own
//! read-only connection inside one read transaction: in WAL mode that is a
//! consistent snapshot which never blocks the writer or other readers.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use nanobpmn_engine_core::digest::{ConsistencyHasher, DIGEST_FORMAT};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags, OptionalExtension};

/// The revision of the full plan's hashing rules: how a history value becomes
/// digest input at one schema version (the value encoding, the repaired
/// values of [`UNGATED_REPAIRS`], the tables merged by [`MERGED_TABLES`], and
/// `DIGEST_FORMAT`). Two releases can share a schema version and still hash
/// differently, so a full digest is comparable only between equal rules
/// ([`DigestPlan::between`], #4418).
///
/// **Bump it whenever a full digest of an unchanged file changes**; the test
/// `the_hashing_rules_are_pinned` fails until you do. A base copy records only
/// the full digest, so a bump also makes this release refuse copies taken
/// under older rules unless it keeps computing those.
pub const HISTORY_DIGEST_RULES: u32 = 1;

/// Where a migration's change lands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeScope {
    /// One column's values are rewritten or backfilled.
    Column(&'static str, &'static str),
    /// Rows of the table are added or removed (a backfill from the engine
    /// snapshot or the journal): the whole table is incomparable.
    Table(&'static str),
    /// Rows may change in any table (a reconcile that deletes across tables).
    AllTables,
}

/// A data migration's declared effect: running the read-model migration
/// gated on `stored_version < version` changes `scope`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MigrationChange {
    pub version: i64,
    pub scope: ChangeScope,
}

const fn col(version: i64, table: &'static str, column: &'static str) -> MigrationChange {
    MigrationChange {
        version,
        scope: ChangeScope::Column(table, column),
    }
}

const fn table(version: i64, table: &'static str) -> MigrationChange {
    MigrationChange {
        version,
        scope: ChangeScope::Table(table),
    }
}

/// Every data change the read-model migration makes, by the schema version
/// that gates it. A purely additive column (added by the reconcile with its
/// schema default and not rewritten) needs no entry: the normalized plan only
/// compares columns both sides define.
///
/// **Keep in sync with `ensure_schema`'s version-gated blocks**: the test
/// `every_gated_migration_declares_its_changes` fails when a gate has no
/// entry here, or an entry names a table or column the schema lacks.
pub const MIGRATION_CHANGES: &[MigrationChange] = &[
    // Flags an engine-state backfill of the waits armed before the upgrade.
    table(9, "event_waits"),
    col(12, "jobs", "last_event_identity_ms"),
    col(13, "jobs", "last_event_position"),
    col(14, "jobs", "created_at_ms"),
    // Flags an engine-state backfill and re-keys legacy start correlations.
    table(15, "message_start_subscriptions"),
    col(15, "correlated_message_subscriptions", "subscription_key"),
    col(16, "message_start_subscriptions", "last_event_position"),
    col(21, "message_subscriptions", "last_event_position"),
    col(22, "variables", "key"),
    // Backfills decision versions and flags the retained-definition backfill.
    table(29, "decision_requirements_versions"),
    table(29, "decision_definition_versions"),
    table(29, "process_definitions"),
    table(29, "retained_definition_xml"),
    // Reconciles the engine's deletions across every history table.
    MigrationChange {
        version: 30,
        scope: ChangeScope::AllTables,
    },
    col(34, "user_tasks", "completion_date_ms"),
    col(37, "definition_elements", "element_type"),
    col(37, "element_instances", "element_type"),
    col(38, "paced_message_correlations", "business_id"),
    col(38, "paced_message_correlations", "business_id_captured"),
    col(40, "decision_instances", "event_position"),
    // Flags a taken-flow backfill from the surviving journal.
    table(41, "sequence_flows_taken"),
    table(41, "sequence_flow_ids_taken"),
    // Enriches FAIL entries and flags the archived-owner backfill.
    table(42, "audit_logs"),
    col(45, "process_instances", "end_date_ms"),
    col(53, "decision_instances", "decision_instance_key"),
    col(54, "process_definitions", "is_latest"),
    // Flags an engine-state backfill of the live jobs' priorities.
    col(60, "jobs", "priority"),
    // Stamps every existing row with the warm cursor.
    col(61, "sequence_flows_taken", "event_position"),
    col(61, "sequence_flow_ids_taken", "event_position"),
    col(61, "sequence_flows_taken", "origin_position"),
    col(61, "sequence_flow_ids_taken", "origin_position"),
    col(62, "message_correlation_definitions", "event_position"),
];

/// Every change in what the *projection* stores, by the first schema version
/// that stores it: the same events leave another value in a store of an older
/// release. No migration rewrites the existing rows, so these are not in
/// [`MIGRATION_CHANGES`], but a cross-version plan leaves them out the same way.
pub const PROJECTION_CHANGES: &[MigrationChange] = &[
    // An instance migration re-stamps the taken flows parked at a join (#4207).
    col(57, "sequence_flow_ids_taken", "process_definition_id"),
];

/// A column the read model repairs on every open, whatever the stored schema
/// version (`normalize_legacy_created_timestamps` in `store.rs`). A build
/// before the saturating insert stored a `u64` instant past `i64::MAX` as a
/// wrapped negative value; the repair saturates it to `i64::MAX`, and lifts
/// the value to `floor`'s repaired value where one is named.
///
/// The repair is a pure function of the row, and its SQL is built only here:
/// the store's `UPDATE` writes [`Self::repaired_sql`] and the digest hashes
/// it, so an unrepaired copy digests exactly as it would after an open (#4402).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UngatedRepair {
    pub table: &'static str,
    pub column: &'static str,
    /// A column of the same table the value is never below.
    pub floor: Option<&'static str>,
}

impl UngatedRepair {
    /// The declared repair of `table.column`, if any.
    fn of(table: &str, column: &str) -> Option<&'static Self> {
        UNGATED_REPAIRS
            .iter()
            .find(|r| r.table == table && r.column == column)
    }

    /// The floor's repaired value, when the table has the floor column.
    fn floor_sql(&self, has_column: impl Fn(&str) -> bool) -> Option<String> {
        self.floor
            .filter(|f| has_column(f))
            .map(|f| format!("CASE WHEN {f} < 0 THEN {} ELSE {f} END", i64::MAX))
    }

    /// SQL for the repaired value. NULL (an open task) stays NULL.
    ///
    /// The floor is applied to the *saturated* value, so the repair is a
    /// fixed point after one pass: a saturated `i64::MAX` below a floor
    /// stored as a larger `REAL` is lifted in the same pass, not the next
    /// open (#4411 review).
    ///
    /// `has_column` must answer for the stored table, not a digest
    /// projection: the floor applies whether or not it is hashed.
    pub(crate) fn repaired_sql(&self, has_column: impl Fn(&str) -> bool) -> String {
        let saturated = format!(
            "CASE WHEN {c} < 0 THEN {m} ELSE {c} END",
            c = self.column,
            m = i64::MAX
        );
        match self.floor_sql(has_column) {
            Some(f) => format!("CASE WHEN ({saturated}) < ({f}) THEN ({f}) ELSE ({saturated}) END"),
            None => saturated,
        }
    }

    /// SQL predicate selecting the rows whose value the repair changes.
    pub(crate) fn needs_repair_sql(&self, has_column: impl Fn(&str) -> bool) -> String {
        let c = self.column;
        let saturated = format!("CASE WHEN {c} < 0 THEN {} ELSE {c} END", i64::MAX);
        let lift = self
            .floor_sql(has_column)
            .map(|f| format!(" OR ({saturated}) < ({f})"))
            .unwrap_or_default();
        format!("{c} < 0{lift}")
    }
}

/// Every [`UngatedRepair`]. A full digest hashes the repaired values, so these
/// columns are fully compared. A normalized plan leaves them out: the other
/// release's digest may not apply the same repairs. Changing this list changes
/// the hashing rules: bump [`HISTORY_DIGEST_RULES`].
pub const UNGATED_REPAIRS: &[UngatedRepair] = &[
    UngatedRepair {
        table: "incidents",
        column: "created_at_ms",
        floor: None,
    },
    UngatedRepair {
        table: "user_tasks",
        column: "created_at_ms",
        floor: None,
    },
    // A terminal update stores `MAX(created_at_ms, completed_at)`, so a row
    // with a wrapped creation keeps a small completion instant that is below
    // the repaired creation; replay yields completion >= creation.
    UngatedRepair {
        table: "user_tasks",
        column: "completion_date_ms",
        floor: Some("created_at_ms"),
    },
];

/// The name prefix of derived query-layer objects (declared indexes and
/// lookup tables). They are applied at every open, outside `SCHEMA` and its
/// version, and rebuilt from the history tables, which the digest covers.
pub const DERIVED_PREFIX: &str = "qx_";

/// Storage bookkeeping a digest never covers: the `meta` table, the
/// per-batch projection clock (`export_clock`, #4331, a bounded record of
/// when the node projected, not history), SQLite's own tables,
/// migration scratch tables and derived lookup tables ([`DERIVED_PREFIX`]): two releases at one schema version may differ in
/// those (#4422).
pub fn is_bookkeeping_table(name: &str) -> bool {
    name == "meta"
        || name == "export_clock"
        || name == "reseed_business_ids"
        // #4467: the terminal-archive capture queue is per-store progress,
        // not projected history.
        || name == "terminal_capture"
        // The ownership record of the history split (ADR 0075): where a row
        // is, never what it says.
        || name.starts_with("split_")
        // The outbox of the history stream: what is still to be sent.
        || name.starts_with("sink_")
        // #4207: which take came last and which tokens are parked at a join is
        // per-store tracking, dropped or re-keyed by a gap or a reseed.
        || name == "join_last_take"
        || name == "join_waiting_flows"
        || name.starts_with("sqlite_")
        || name.starts_with("__")
        || name.starts_with(DERIVED_PREFIX)
}

/// One side's schema: its version, the hashing rules its release digests
/// with, and the columns of each history table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaInfo {
    pub version: i64,
    /// The [`HISTORY_DIGEST_RULES`] of the release that digests this side. A
    /// peer's value must come from the peer, never from this build's constant.
    pub digest_rules: u32,
    /// The newest schema version the release that digests this side knows,
    /// which can be below `version`: a rolled-back release keeps the higher
    /// version stored in the file (#5137). Like `digest_rules`, a peer's value
    /// must come from the peer.
    pub release_version: i64,
    pub tables: BTreeMap<String, BTreeSet<String>>,
}

/// The schema version this release knows ([`SchemaInfo::release_version`]).
pub const RELEASE_SCHEMA_VERSION: i64 = crate::store::SCHEMA_VERSION;

/// Reads the schema version and the history tables' columns, for a file this
/// release digests.
pub fn schema_info(conn: &Connection) -> rusqlite::Result<SchemaInfo> {
    let version = meta_value(conn, "schema_version")?.unwrap_or(0);
    let mut tables = BTreeMap::new();
    let names: Vec<String> = {
        let mut stmt =
            conn.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    for name in names {
        if is_bookkeeping_table(&name) {
            continue;
        }
        let mut stmt = conn.prepare("SELECT name FROM pragma_table_info(?1)")?;
        let cols = stmt
            .query_map([&name], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<BTreeSet<String>>>()?;
        tables.insert(name, cols);
    }
    Ok(SchemaInfo {
        version,
        digest_rules: HISTORY_DIGEST_RULES,
        release_version: RELEASE_SCHEMA_VERSION,
        tables,
    })
}

pub(crate) fn meta_value(conn: &Connection, key: &str) -> rusqlite::Result<Option<i64>> {
    let has_meta: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'meta')",
        [],
        |r| r.get(0),
    )?;
    if !has_meta {
        return Ok(None);
    }
    conn.query_row("SELECT v FROM meta WHERE k = ?1", [key], |r| r.get(0))
        .optional()
}

/// Something one or both schemas define that a plan does not compare.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum NotCompared {
    /// No row of the table is compared, not even the row count.
    Table(String),
    /// The `(table, column)` values are not compared.
    Column(String, String),
}

impl std::fmt::Display for NotCompared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Table(t) => write!(f, "{t}"),
            Self::Column(t, c) => write!(f, "{t}.{c}"),
        }
    }
}

/// The tables and columns a digest hashes. Both peers derive the same plan
/// from the two [`SchemaInfo`]s, so their digests are comparable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DigestPlan {
    pub tables: BTreeMap<String, BTreeSet<String>>,
    /// `(table, column)` pairs hashed as `CAST(column AS TEXT)`: only in a
    /// cross-version plan, for the lease columns whose storage type the
    /// shape migration changed from INTEGER to TEXT ([`TEXT_SHAPED_COLUMNS`]).
    pub as_text: BTreeSet<(String, String)>,
    /// What either schema defines and this plan leaves out: tables and
    /// columns a migration changes, and those only one side has.
    pub not_compared: BTreeSet<NotCompared>,
}

/// Columns the schema-shape migration re-types to TEXT while preserving
/// their values (`read-model/src/store.rs`, `lease_affinity`). A
/// cross-version plan compares them by their text form.
pub const TEXT_SHAPED_COLUMNS: &[&str] = &["lease_token", "job_lease"];

/// Tables that hold one logical table between them: background archival
/// (`archive_cold_jobs`) moves unchanged rows from the first to the second
/// without advancing the exported position, so they are digested as one.
pub const MERGED_TABLES: &[(&str, &str)] = &[("jobs", "jobs_cold")];

impl DigestPlan {
    /// Every column of every history table (same schema version and rules).
    pub fn full(schema: &SchemaInfo) -> Self {
        Self {
            tables: schema.tables.clone(),
            as_text: BTreeSet::new(),
            not_compared: BTreeSet::new(),
        }
    }

    /// The plan two peers compare: full when their schema versions and hashing
    /// rules match, otherwise the normalized projection. Symmetric in its
    /// arguments.
    ///
    /// At one schema version with different rules, the projection leaves out
    /// only the repaired columns ([`UNGATED_REPAIRS`]). If the rules differ in
    /// something else (the value encoding), the digests differ and the check
    /// fails: a false mismatch, never a false match.
    ///
    /// `None` when a migration between the two versions may change rows in
    /// any table ([`ChangeScope::AllTables`]), or when both sides claim the
    /// same version but their shapes differ (an incomplete copy): no
    /// projection is comparable, and a check must fail rather than pass on
    /// a narrowed plan.
    pub fn between(a: &SchemaInfo, b: &SchemaInfo) -> Option<Self> {
        if a.version == b.version {
            if a.tables != b.tables {
                return None;
            }
            if a.digest_rules == b.digest_rules {
                return Some(Self::full(a));
            }
        }
        let (low, high) = (a.version.min(b.version), a.version.max(b.version));
        let changes: Vec<&ChangeScope> = MIGRATION_CHANGES
            .iter()
            .chain(PROJECTION_CHANGES)
            .filter(|c| c.version > low && c.version <= high)
            .map(|c| &c.scope)
            .collect();
        if changes.contains(&&ChangeScope::AllTables) {
            return None;
        }
        let no_columns = BTreeSet::new();
        let mut tables = BTreeMap::new();
        let mut as_text = BTreeSet::new();
        let mut not_compared = BTreeSet::new();
        let names: BTreeSet<&String> = a.tables.keys().chain(b.tables.keys()).collect();
        for name in names {
            let cols_a = a.tables.get(name).unwrap_or(&no_columns);
            let cols_b = b.tables.get(name).unwrap_or(&no_columns);
            let table_changed = changes
                .iter()
                .any(|s| matches!(s, ChangeScope::Table(t) if *t == name));
            let (cols, left_out): (BTreeSet<String>, BTreeSet<String>) =
                cols_a.union(cols_b).cloned().partition(|c| {
                    !table_changed
                        && cols_a.contains(c)
                        && cols_b.contains(c)
                        && UngatedRepair::of(name, c).is_none()
                        && !changes.iter().any(|s| {
                            matches!(s, ChangeScope::Column(t, cc) if *t == name && *cc == c.as_str())
                        })
                });
            if cols.is_empty() {
                not_compared.insert(NotCompared::Table(name.clone()));
                continue;
            }
            not_compared.extend(
                left_out
                    .into_iter()
                    .map(|c| NotCompared::Column(name.clone(), c)),
            );
            for c in &cols {
                if TEXT_SHAPED_COLUMNS.contains(&c.as_str()) {
                    as_text.insert((name.clone(), c.clone()));
                }
            }
            tables.insert(name.clone(), cols);
        }
        // A part's rows are compared under its whole, even when only one
        // side has the part: only the whole's omissions apply to them.
        for (whole, part) in MERGED_TABLES {
            if tables.contains_key(*whole) {
                not_compared.retain(|n| match n {
                    NotCompared::Table(t) | NotCompared::Column(t, _) => t != part,
                });
            }
        }
        Some(Self {
            tables,
            as_text,
            not_compared,
        })
    }
}

/// One table's digest: its row count and the hash of its rows' values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableDigest {
    pub table: String,
    pub rows: u64,
    pub digest: u128,
}

/// A read model's digest at one journal position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryDigest {
    /// `meta.exported_position` in the snapshot the digest read: the journal
    /// position the history reflects. Compare digests only at equal positions.
    pub exported_position: i64,
    pub tables: Vec<TableDigest>,
    /// What the plan left out ([`DigestPlan::not_compared`]).
    pub not_compared: BTreeSet<NotCompared>,
}

/// The outcome of comparing two history digests. Agreement on a narrowed
/// plan is its own variant naming what was left out, so a caller cannot take
/// it for a full pass.
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub enum HistoryComparison {
    /// Everything both histories hold was compared, and it is equal.
    FullMatch,
    /// Everything compared is equal, but `not_compared` was not checked.
    PartialMatch { not_compared: BTreeSet<NotCompared> },
    /// `tables` differ; `not_compared` was not checked.
    Mismatch {
        tables: Vec<String>,
        not_compared: BTreeSet<NotCompared>,
    },
}

impl HistoryDigest {
    /// Compares two digests taken at the same position.
    pub fn compare(&self, other: &HistoryDigest) -> HistoryComparison {
        let tables = self.mismatches(other);
        let not_compared: BTreeSet<NotCompared> = self
            .not_compared
            .union(&other.not_compared)
            .cloned()
            .collect();
        if !tables.is_empty() {
            HistoryComparison::Mismatch {
                tables,
                not_compared,
            }
        } else if not_compared.is_empty() {
            HistoryComparison::FullMatch
        } else {
            HistoryComparison::PartialMatch { not_compared }
        }
    }

    /// The tables whose count or values differ from `other` (or exist on one
    /// side only). Private: an empty list says nothing about what the plan
    /// left out, so callers go through [`Self::compare`].
    fn mismatches(&self, other: &HistoryDigest) -> Vec<String> {
        let ours: BTreeMap<&str, &TableDigest> =
            self.tables.iter().map(|t| (t.table.as_str(), t)).collect();
        let theirs: BTreeMap<&str, &TableDigest> =
            other.tables.iter().map(|t| (t.table.as_str(), t)).collect();
        let names: BTreeSet<&str> = ours.keys().chain(theirs.keys()).copied().collect();
        names
            .into_iter()
            .filter(|n| ours.get(n) != theirs.get(n))
            .map(str::to_string)
            .collect()
    }
}

pub(crate) fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn hash_value(h: &mut ConsistencyHasher, v: ValueRef<'_>) {
    match v {
        ValueRef::Null => h.update(&[0]),
        ValueRef::Integer(i) => {
            h.update(&[1]);
            h.update(&i.to_le_bytes());
        }
        ValueRef::Real(f) => {
            h.update(&[2]);
            h.update(&f.to_bits().to_le_bytes());
        }
        ValueRef::Text(t) => {
            h.update(&[3]);
            h.update_field(t);
        }
        ValueRef::Blob(b) => {
            h.update(&[4]);
            h.update_field(b);
        }
    }
}

/// The order-independent sum of a table's row hashes, and their count. Rows
/// can be taken out again, so a sum can follow a table's changes
/// ([`crate::history_tracker`]); a difference of two sums wraps.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RowSum {
    count: u64,
    sum: u128,
}

impl RowSum {
    pub(crate) fn add(self, row: u128) -> Self {
        self.merge(Self { count: 1, sum: row })
    }

    pub(crate) fn merge(self, other: Self) -> Self {
        Self {
            count: self.count.wrapping_add(other.count),
            sum: self.sum.wrapping_add(other.sum),
        }
    }

    /// Takes out rows that were added before.
    pub(crate) fn without(self, other: Self) -> Self {
        Self {
            count: self.count.wrapping_sub(other.count),
            sum: self.sum.wrapping_sub(other.sum),
        }
    }
}

/// What only the history tracker needs.
#[cfg(feature = "native")]
impl RowSum {
    pub(crate) fn remove(self, row: u128) -> Self {
        self.without(Self { count: 1, sum: row })
    }

    pub(crate) fn to_bytes(self) -> Vec<u8> {
        let mut raw = self.count.to_le_bytes().to_vec();
        raw.extend(self.sum.to_le_bytes());
        raw
    }

    pub(crate) fn from_bytes(raw: &[u8]) -> Option<Self> {
        let (count, sum) = raw.split_first_chunk::<8>()?;
        Some(Self {
            count: u64::from_le_bytes(*count),
            sum: u128::from_le_bytes(sum.try_into().ok()?),
        })
    }
}

/// One row's hash, from the values its [`select_list`] yields.
pub(crate) fn hash_row<'a>(
    values: impl Iterator<Item = rusqlite::Result<ValueRef<'a>>>,
) -> rusqlite::Result<u128> {
    let mut h = ConsistencyHasher::new();
    for v in values {
        hash_value(&mut h, v?);
    }
    // Re-hash the row hash so the order-independent sum mixes well.
    let mut mixed = ConsistencyHasher::new();
    mixed.update(&h.finish().to_le_bytes());
    Ok(mixed.finish())
}

/// The digest of the logical table `name` whose rows sum to `rows`.
pub(crate) fn finish_table(name: &str, columns: &BTreeSet<String>, rows: RowSum) -> TableDigest {
    let mut table_hash = ConsistencyHasher::new();
    table_hash.update(&u64::from(DIGEST_FORMAT).to_le_bytes());
    table_hash.update_field(name.as_bytes());
    for c in columns {
        table_hash.update_field(c.as_bytes());
    }
    table_hash.update(&rows.count.to_le_bytes());
    table_hash.update(&rows.sum.to_le_bytes());
    TableDigest {
        table: name.to_string(),
        rows: rows.count,
        digest: table_hash.finish(),
    }
}

/// The columns the stored table `table` has.
pub(crate) fn stored_columns(conn: &Connection, table: &str) -> rusqlite::Result<BTreeSet<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({})", quote(table)))?;
    let names = stmt.query_map([], |r| r.get::<_, String>(1))?;
    names.collect()
}

/// A logical table of a plan: the physical tables folded into it (see
/// [`MERGED_TABLES`]) and the columns hashed.
pub(crate) struct PlannedTable<'a> {
    pub(crate) name: &'a str,
    pub(crate) sources: Vec<&'a str>,
    pub(crate) columns: &'a BTreeSet<String>,
}

impl PlannedTable<'_> {
    /// The SQL expressions hashed for one row of a stored table with the
    /// columns `stored`. The repair's floor is a column of the stored table,
    /// whether or not the plan hashes it.
    pub(crate) fn select_list(&self, plan: &DigestPlan, stored: &BTreeSet<String>) -> String {
        self.columns
            .iter()
            .map(|c| {
                if plan.as_text.contains(&(self.name.to_string(), c.clone())) {
                    format!("CAST({} AS TEXT)", quote(c))
                } else if let Some(repair) = UngatedRepair::of(self.name, c) {
                    repair.repaired_sql(|f| stored.contains(f))
                } else {
                    quote(c)
                }
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Sums the rows of this table, streaming them. The sum is
    /// order-independent, so a row counts the same whichever source holds it.
    /// `excluded` is for two live nodes: rows of those instances and the
    /// [`node_local_from`] rows do not count. `None` counts every row.
    pub(crate) fn sum(
        &self,
        conn: &Connection,
        plan: &DigestPlan,
        excluded: Option<&HashSet<i64>>,
    ) -> rusqlite::Result<RowSum> {
        let mut sum = RowSum::default();
        for source in &self.sources {
            let counted = excluded
                .and_then(|_| node_local_from(source))
                .map_or(String::new(), |(c, from)| {
                    format!("WHERE {} < {from}", quote(c))
                });
            sum = sum.merge(self.sum_where(conn, plan, source, &counted, &[], excluded)?);
        }
        Ok(sum)
    }

    /// Whether rows of the stored table `source` belong to this table.
    pub(crate) fn covers(&self, source: &str) -> bool {
        self.name == source || MERGED_TABLES.contains(&(self.name, source))
    }

    /// Sums the rows of the stored table `source` that match `filter` (a
    /// `WHERE` clause or nothing), as [`Self::sum`] does.
    pub(crate) fn sum_where(
        &self,
        conn: &Connection,
        plan: &DigestPlan,
        source: &str,
        filter: &str,
        params: &[i64],
        excluded: Option<&HashSet<i64>>,
    ) -> rusqlite::Result<RowSum> {
        let stored = stored_columns(conn, source)?;
        // SQLite would read a quoted unknown name as a string literal.
        if let Some(missing) = self.columns.iter().find(|c| !stored.contains(*c)) {
            return Err(rusqlite::Error::InvalidColumnName(format!(
                "{source}.{missing}"
            )));
        }
        let width = self.columns.len();
        let select = self.select_list(plan, &stored);
        let instance = instance_column(source).map_or("NULL".into(), quote);
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {select}, {instance} FROM {} {filter}",
            quote(source)
        ))?;
        let mut rows = stmt.query(rusqlite::params_from_iter(params))?;
        let mut sum = RowSum::default();
        while let Some(row) = rows.next()? {
            let instance = row.get_ref(width)?;
            if !excluded.is_some_and(|e| is_excluded(instance, e)) {
                sum = sum.add(hash_row((0..width).map(|i| row.get_ref(i)))?);
            }
        }
        Ok(sum)
    }
}

/// The column of `table` that names the process instance a row belongs to.
pub(crate) fn instance_column(table: &str) -> Option<&'static str> {
    crate::store::PROCESS_INSTANCE_HISTORY_TABLES
        .iter()
        .chain(&[("deleted_process_instances", "key")])
        .find(|(t, _)| *t == table)
        .map(|(_, c)| *c)
}

/// The rows of `table` only the serving node has: those whose column is at or
/// above the bound. A rejected command journals nothing, so its `FAIL` audit
/// entry never reaches a standby that follows the journal.
pub(crate) fn node_local_from(table: &str) -> Option<(&'static str, u64)> {
    (table == "audit_logs").then_some(("key", crate::audit_log::AUDIT_FAIL_KEY_BASE))
}

pub(crate) fn is_excluded(instance: ValueRef<'_>, excluded: &HashSet<i64>) -> bool {
    matches!(instance, ValueRef::Integer(k) if excluded.contains(&k))
}

/// Resolves the logical tables of `plan` on `conn`.
pub(crate) fn planned_tables<'a>(
    conn: &Connection,
    plan: &'a DigestPlan,
) -> rusqlite::Result<Vec<PlannedTable<'a>>> {
    let mut tables = Vec::with_capacity(plan.tables.len());
    for (name, columns) in &plan.tables {
        // A part table is always digested under its whole when the whole is
        // planned; resolved per connection, so a peer that predates the part
        // (a pre-cold-storage source) still compares the logical table.
        if MERGED_TABLES
            .iter()
            .any(|(whole, part)| *part == name && plan.tables.contains_key(*whole))
        {
            continue;
        }
        let mut sources: Vec<&str> = vec![name.as_str()];
        for (whole, part) in MERGED_TABLES {
            if *whole == name && table_has_columns(conn, name, part, columns, &plan.not_compared)? {
                sources.push(part);
            }
        }
        tables.push(PlannedTable {
            name,
            sources,
            columns,
        });
    }
    Ok(tables)
}

/// How many SQLite VM steps run between two polls of an [`interruptible`]
/// scan's `stop`.
const STOP_CHECK_STEPS: std::os::raw::c_int = 1_000;

/// Runs `work` on `conn`, polling `stop` as it scans. Once `stop` gives a
/// reason the scan is interrupted and that reason returned, so a snapshot
/// that `conn` pins is not held for longer.
pub fn interruptible<T>(
    conn: &mut Connection,
    stop: impl Fn() -> Option<String> + Send + 'static,
    work: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> Result<T, String> {
    interruptible_all(conn, &mut [], stop, |conn, _| work(conn))
}

/// [`interruptible`] for work that also scans `others`: `stop` interrupts it
/// whichever connection it is reading.
pub fn interruptible_all<T, E: std::fmt::Display>(
    conn: &mut Connection,
    others: &mut [&mut Connection],
    stop: impl Fn() -> Option<String> + Send + 'static,
    work: impl FnOnce(&Connection, &[&Connection]) -> Result<T, E>,
) -> Result<T, String> {
    use std::sync::{Arc, Mutex};
    let stopped = Arc::new(Mutex::new(None::<String>));
    let stop = Arc::new(Mutex::new(stop));
    let watched = std::iter::once(&mut *conn)
        .chain(others.iter_mut().map(|c| &mut **c))
        .try_for_each(|c| {
            let (flag, stop) = (Arc::clone(&stopped), Arc::clone(&stop));
            c.progress_handler(
                STOP_CHECK_STEPS,
                Some(
                    move || match (*stop.lock().unwrap_or_else(|p| p.into_inner()))() {
                        Some(why) => {
                            *flag.lock().unwrap_or_else(|p| p.into_inner()) = Some(why);
                            true
                        }
                        None => false,
                    },
                ),
            )
        });
    let result = watched.map_err(|e| e.to_string()).and_then(|()| {
        let others: Vec<&Connection> = others.iter().map(|c| &**c).collect();
        work(conn, &others).map_err(|e| e.to_string())
    });
    let cleared = std::iter::once(conn)
        .chain(others.iter_mut().map(|c| &mut **c))
        .try_for_each(|c| c.progress_handler(0, None::<fn() -> bool>));
    if let Some(why) = stopped.lock().unwrap_or_else(|p| p.into_inner()).take() {
        return Err(why);
    }
    cleared.map_err(|e| e.to_string())?;
    result
}

/// Digests the history on `conn` under `plan`, inside one read transaction
/// so every table and the position come from the same snapshot.
///
/// `conn` should be a connection of its own (see [`digest_file`]): the
/// transaction holds a read snapshot for the digest's duration, which in WAL
/// mode never blocks writers, but a shared connection would serialise its
/// other users behind the scan.
pub fn digest(conn: &Connection, plan: &DigestPlan) -> rusqlite::Result<HistoryDigest> {
    conn.execute_batch("BEGIN DEFERRED")?;
    let result = digest_in_snapshot(conn, plan);
    let end = conn.execute_batch("COMMIT");
    let out = result?;
    end?;
    Ok(out)
}

/// Digests the history on `conn` under `plan` inside a read transaction the
/// caller already holds (a pinned snapshot, as a base copy holds at its
/// barrier), so the digest describes exactly that snapshot.
pub fn digest_in_snapshot(conn: &Connection, plan: &DigestPlan) -> rusqlite::Result<HistoryDigest> {
    digest_with(conn, plan, &mut |_| Ok(RowSum::default()))
}

/// [`digest_in_snapshot`], with the rows `elsewhere` reports for each logical
/// table added to those on `conn`. A row counts the same wherever it is.
pub(crate) fn digest_with(
    conn: &Connection,
    plan: &DigestPlan,
    elsewhere: &mut dyn FnMut(&PlannedTable<'_>) -> rusqlite::Result<RowSum>,
) -> rusqlite::Result<HistoryDigest> {
    let exported_position = meta_value(conn, "exported_position")?.unwrap_or(0);
    let mut tables = Vec::with_capacity(plan.tables.len());
    for t in planned_tables(conn, plan)? {
        let rows = t.sum(conn, plan, None)?.merge(elsewhere(&t)?);
        tables.push(finish_table(t.name, t.columns, rows));
    }
    Ok(HistoryDigest {
        exported_position,
        tables,
        not_compared: plan.not_compared.clone(),
    })
}

/// Whether `table` (a part of the logical table `whole`) exists on `conn`,
/// with exactly the planned columns of `whole`. Absent is `false` (a peer
/// that predates the part). Present but missing a planned column is an
/// error, because silently skipping the part would drop its rows from the
/// logical table on this peer only. Present with a column the whole's
/// projection neither hashes nor names in `not_compared` is an error too:
/// that column's values would go unchecked while the result read as a match.
fn table_has_columns(
    conn: &Connection,
    whole: &str,
    table: &str,
    cols: &BTreeSet<String>,
    not_compared: &BTreeSet<NotCompared>,
) -> rusqlite::Result<bool> {
    let mut stmt = conn.prepare("SELECT name FROM pragma_table_info(?1)")?;
    let present = stmt
        .query_map([table], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<BTreeSet<String>>>()?;
    if present.is_empty() {
        return Ok(false);
    }
    let missing: Vec<&str> = cols
        .iter()
        .filter(|c| !present.contains(*c))
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "{table} exists but lacks planned columns {missing:?}; \
             its rows cannot be merged into the logical table"
        )));
    }
    let uncovered: Vec<&str> = present
        .iter()
        .filter(|c| {
            !cols.contains(*c)
                && !not_compared.contains(&NotCompared::Column(whole.to_string(), (*c).clone()))
        })
        .map(String::as_str)
        .collect();
    if uncovered.is_empty() {
        Ok(true)
    } else {
        Err(rusqlite::Error::InvalidParameterName(format!(
            "{table} has columns {uncovered:?} that the {whole} projection \
             neither compares nor names as left out; its rows cannot be merged"
        )))
    }
}

/// Opens `path` read-only on a connection of its own.
pub fn open_for_digest(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    Ok(conn)
}

/// Digests the read-model file at `path` under `plan` through a read-only
/// connection of its own, without stalling the store's readers or writer.
pub fn digest_file(path: &Path, plan: &DigestPlan) -> rusqlite::Result<HistoryDigest> {
    digest(&open_for_digest(path)?, plan)
}

#[cfg(test)]
#[path = "digest/tests.rs"]
mod tests;
