//! The base copy's full read-model digest (ADR 0074 section 4, #4397).
//!
//! The source digests its read model with the **full** plan (every column of
//! every history table) on the same pinned snapshot it backs up, at the copy
//! position `B`, and records the digest and the schema it read in the
//! [`Manifest`](super::Manifest). [`verify_base_copy`](super::verify_base_copy)
//! recomputes it over the copied file before anything migrates it, so both
//! sides hash the same schema whatever release the standby runs. A shifted
//! timestamp or a missing row in the copied history fails there, including
//! the columns a later cross-version comparison leaves out (such as
//! `process_instances.end_date_ms`).
//!
//! The full digest is comparable only under the same hashing rules
//! ([`HISTORY_DIGEST_RULES`]), so the manifest records the source's. A copy
//! digested under other rules is refused by name, not reported as different
//! history (#4418): the manifest holds no narrower digest to fall back to, and
//! a partial match would leave the repaired columns unverified.
//!
//! What a cross-version comparison after the copy would not compare is named
//! by [`cross_version_not_compared`], for the standby's readiness status.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use nanobpmn_read_model::digest::{
    self as rm_digest, DigestPlan, HISTORY_DIGEST_RULES, HistoryComparison, HistoryDigest,
    NotCompared, SchemaInfo, TableDigest,
};
use nanobpmn_read_model::history::{HistoryError, copy as split_copy};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

/// One table of a [`CopyDigest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyTableDigest {
    pub table: String,
    pub rows: u64,
    /// Lower-case hex of the 128-bit table digest.
    pub digest: String,
}

/// The tables of `d` in the form the two nodes exchange.
pub fn table_digests(d: &HistoryDigest) -> Vec<CopyTableDigest> {
    d.tables
        .iter()
        .map(|t| CopyTableDigest {
            table: t.table.clone(),
            rows: t.rows,
            digest: format!("{:032x}", t.digest),
        })
        .collect()
}

/// The full read-model digest of a base copy, at its position.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyDigest {
    /// `meta.exported_position` of the digested snapshot (`== B`).
    pub exported_position: i64,
    /// The copied read model's schema version (before any migration).
    pub schema_version: i64,
    /// The hashing rules the source digested with ([`HISTORY_DIGEST_RULES`]).
    #[serde(default = "unrecorded_digest_rules")]
    pub digest_rules: u32,
    /// The copied read model's history tables and their columns.
    pub schema: BTreeMap<String, BTreeSet<String>>,
    pub tables: Vec<CopyTableDigest>,
}

/// The rules of a manifest written before they were recorded (#4418): every
/// release that recorded a digest without them hashed by rules 1. A fixed
/// value, not this build's constant.
fn unrecorded_digest_rules() -> u32 {
    1
}

impl CopyDigest {
    fn from_parts(schema: &SchemaInfo, d: &HistoryDigest) -> Self {
        Self {
            exported_position: d.exported_position,
            schema_version: schema.version,
            digest_rules: schema.digest_rules,
            schema: schema.tables.clone(),
            tables: table_digests(d),
        }
    }

    /// The history schema the digest was taken over, without derived lookup
    /// tables: a source rolled back to a release that predates such a table
    /// still has it in its file and records it as history (#4422).
    pub fn schema_info(&self) -> SchemaInfo {
        SchemaInfo {
            version: self.schema_version,
            digest_rules: self.digest_rules,
            // A base copy's check never consults it: it compares node-local
            // columns too (`live_plan` is for two live nodes only).
            release_version: self.schema_version,
            tables: self
                .schema
                .iter()
                .filter(|(t, _)| !rm_digest::is_bookkeeping_table(t))
                .map(|(t, cols)| (t.clone(), cols.clone()))
                .collect(),
        }
    }

    fn history_digest(&self) -> Result<HistoryDigest, String> {
        parse_tables(self.exported_position, &self.tables)
    }
}

/// The digest at `exported_position` that [`table_digests`] wrote down.
fn parse_tables(
    exported_position: i64,
    tables: &[CopyTableDigest],
) -> Result<HistoryDigest, String> {
    let tables = tables
        .iter()
        .filter(|t| !rm_digest::is_bookkeeping_table(&t.table))
        .map(|t| {
            u128::from_str_radix(&t.digest, 16)
                .map(|digest| TableDigest {
                    table: t.table.clone(),
                    rows: t.rows,
                    digest,
                })
                .map_err(|e| format!("table {} digest {:?}: {e}", t.table, t.digest))
        })
        .collect::<Result<_, _>>()?;
    Ok(HistoryDigest {
        exported_position,
        tables,
        not_compared: BTreeSet::new(),
    })
}

/// The tables in which `theirs`, taken at the same position, differs from
/// `ours`.
pub fn differing_tables(
    ours: &HistoryDigest,
    theirs: &[CopyTableDigest],
) -> Result<Vec<String>, String> {
    let theirs = parse_tables(ours.exported_position, theirs)?;
    Ok(match ours.compare(&theirs) {
        HistoryComparison::FullMatch | HistoryComparison::PartialMatch { .. } => Vec::new(),
        HistoryComparison::Mismatch { tables, .. } => tables,
    })
}

/// The full digest of the read model on `conn`, inside the read transaction
/// the caller holds (the base copy's pinned snapshot).
///
/// The scan holds every source store pinned, so `over_budget` is polled as it
/// runs ([`rm_digest::interruptible`]): once it reports
/// an error (a pinned WAL past the budget), the scan is interrupted and that
/// error returned, so the pins are released before the WALs grow further.
///
/// `segments` are the pinned history files of a store with the split (ADR
/// 0075); their rows count as if the hot store held them.
pub(crate) fn digest_pinned(
    conn: &mut Connection,
    segments: &mut BTreeMap<u64, &mut Connection>,
    over_budget: impl Fn() -> Option<String> + Send + 'static,
) -> Result<CopyDigest, String> {
    let ids: Vec<u64> = segments.keys().copied().collect();
    let mut files: Vec<&mut Connection> = segments.values_mut().map(|c| &mut **c).collect();
    rm_digest::interruptible_all(conn, &mut files, over_budget, |conn, files| {
        let schema = rm_digest::schema_info(conn)?;
        let segments = ids.iter().copied().zip(files.iter().copied()).collect();
        let d = split_copy::digest_in_snapshot(conn, &segments, &DigestPlan::full(&schema))?;
        Ok::<_, HistoryError>(CopyDigest::from_parts(&schema, &d))
    })
}

/// Recomputes the full digest of the copied read model at `db` and compares
/// it with `recorded`: the hashing rules, the schema, the position and every
/// table must match.
pub(crate) fn check_copy(db: &Path, recorded: &CopyDigest) -> Result<(), String> {
    if recorded.digest_rules != HISTORY_DIGEST_RULES {
        return Err(format!(
            "the source digested its history with hashing rules {}, this release uses rules \
             {HISTORY_DIGEST_RULES}, so the copy cannot be verified (this does not mean it is \
             damaged); run releases with the same rules on both sides and take a new base copy",
            recorded.digest_rules
        ));
    }
    let conn = rm_digest::open_for_digest(db).map_err(|e| e.to_string())?;
    let schema = rm_digest::schema_info(&conn).map_err(|e| e.to_string())?;
    let expected = recorded.schema_info();
    // The file's schema, not which release reads it (`release_version`).
    if (schema.version, schema.digest_rules, &schema.tables)
        != (expected.version, expected.digest_rules, &expected.tables)
    {
        return Err(format!(
            "the copied read model's schema (version {}) differs from the one the source \
             digested (version {})",
            schema.version, expected.version
        ));
    }
    let ours =
        split_copy::digest_files(db, &DigestPlan::full(&schema)).map_err(|e| e.to_string())?;
    if ours.exported_position != recorded.exported_position {
        return Err(format!(
            "the copied read model is at {}, the source digested it at {}",
            ours.exported_position, recorded.exported_position
        ));
    }
    match recorded.history_digest()?.compare(&ours) {
        HistoryComparison::FullMatch => Ok(()),
        HistoryComparison::Mismatch { tables, .. } => Err(format!(
            "the copied history differs from the source's in {tables:?}"
        )),
        // A full plan leaves nothing out; a partial match is not a pass.
        HistoryComparison::PartialMatch { not_compared } => Err(format!(
            "the full digest unexpectedly left out {not_compared:?}"
        )),
    }
}

/// What a comparison between the source's schema and the standby's (after
/// its migration) leaves out. `None` when the two versions cannot be compared
/// at all (a migration between them may change rows in any table).
pub fn cross_version_not_compared(
    source: &SchemaInfo,
    standby: &SchemaInfo,
) -> Option<BTreeSet<NotCompared>> {
    DigestPlan::between(source, standby).map(|p| p.not_compared)
}

/// How later history comparisons between the source and this standby are
/// covered, reported in the standby's readiness status (#4397).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryCoverage {
    /// The base copy's full digest matched the source's at this position.
    pub base_copy_verified_at: i64,
    pub source_schema_version: i64,
    pub standby_schema_version: i64,
    /// `false` when a migration between the two versions may change rows in
    /// any table, so no cross-version history comparison is possible.
    pub comparable: bool,
    /// The tables (`table`) and columns (`table.column`) a cross-version
    /// comparison does not compare. Empty at one schema version and one set of
    /// hashing rules. Their values
    /// were verified in the base copy, but not for events applied after it.
    pub not_compared: Vec<String>,
}

/// The coverage for a standby whose migrated read model has `standby`'s
/// schema, attached from a copy the source digested as `copy`.
pub fn history_coverage(copy: &CopyDigest, standby: &SchemaInfo) -> HistoryCoverage {
    let source = copy.schema_info();
    let not_compared = cross_version_not_compared(&source, standby);
    HistoryCoverage {
        base_copy_verified_at: copy.exported_position,
        source_schema_version: source.version,
        standby_schema_version: standby.version,
        comparable: not_compared.is_some(),
        not_compared: match not_compared {
            Some(n) => n.iter().map(ToString::to_string).collect(),
            None => source
                .tables
                .keys()
                .chain(standby.tables.keys())
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
        },
    }
}

#[cfg(test)]
#[path = "history_digest_tests.rs"]
mod tests;
