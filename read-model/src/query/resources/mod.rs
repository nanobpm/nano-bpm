//! Per-family declaration registry (ADR 0073, seam (b)).
//!
//! Each family module owns its resource/field declarations AND the indexes
//! that serve them (`pub const INDEXES`). [`apply_indexes`] runs at every
//! store open and creates them with `CREATE INDEX IF NOT EXISTS`, so a family
//! adds an index without touching `SCHEMA` or the migration list in
//! `store.rs`. Declared index names carry [`INDEX_PREFIX`](super::INDEX_PREFIX) so they never
//! collide with a `SCHEMA` index.

use rusqlite::Connection;

use super::testing::QueryShape;
use super::{IndexDecl, ResourceDecl};

pub mod agent_wait;
pub mod decisions;
pub mod element_instances;
pub mod jobs;
pub mod message_subscriptions;
pub mod process;
pub mod remaining;

/// One search family: its name (as in `server/src/search/<name>.rs`), its
/// resources and its indexes.
#[derive(Clone, Copy, Debug)]
pub struct Family {
    pub name: &'static str,
    pub resources: &'static [ResourceDecl],
    pub indexes: &'static [IndexDecl],
    /// Resources with an explicitly declared admitted filter × sort shape
    /// list (#3887): every listed shape must be page-bounded (no temp B-tree
    /// sort, no bare table scan) in both page directions.
    pub admitted: &'static [(&'static str, &'static [QueryShape])],
    /// The shrinking ratchet of the plan guard (#3887): per resource, the
    /// exact number of its [`query_shapes`](super::testing::query_shapes)
    /// whose first page is not page-bounded, and the issue tracking them. A
    /// resource absent from every family's list must have none. The guard
    /// fails if a count grows (a regression) or shrinks (lower the entry, or
    /// drop it at zero). Each family owns its entries so parallel changes to
    /// different families never touch this file.
    pub unbounded_ratchet: &'static [(&'static str, usize, &'static str)],
    /// The cost-scaling allow-list (#3982): every single-field
    /// [`CostShape`](super::cost_scaling::CostShape) of the family's
    /// resources whose cost grows with non-matching history (or that the
    /// generic fixture cannot seed), each with its reason and tracking
    /// issue. A ratchet: the guard fails on a shape that grows but is not
    /// listed, and on a listed shape that is now flat (drop the entry).
    pub cost_gaps: &'static [super::cost_scaling::CostGap],
    /// The two-field `$eq` cost ratchet (#3982): per resource, the exact
    /// number of [`pair_shapes`](super::cost_scaling::pair_shapes) that are
    /// not flat, and the issue tracking them. Absent means none.
    ///
    /// The pairs left are residual cost by design (#4182), except where an
    /// entry names another issue: the pairs the REST clients send are served
    /// (`served_eq_pairs_do_not_scale_with_history`), and an index per
    /// remaining pair would tax every event on the one projection thread
    /// (#4571) for filters no client was found to send. Such a search costs
    /// the rows matching its more selective indexed field, never the table.
    /// Each family's list says which pairs it accepts. To serve another one,
    /// first extend an existing index; add one only for a real request.
    pub pair_cost_ratchet: &'static [(&'static str, usize, &'static str)],
    /// The `$eq` × one-sided range cost ratchet (#4577): per resource, the
    /// exact number of
    /// [`eq_range_shapes`](super::cost_scaling::eq_range_shapes) that are
    /// not flat, and the issue tracking them. Absent means none.
    pub eq_range_cost_ratchet: &'static [(&'static str, usize, &'static str)],
    /// Same-shape twins of the family's resources that searches also read
    /// (#3982), as `(base resource name, twin)`: the cost guard measures
    /// every twin against its base's `cost_gaps` and `pair_cost_ratchet`, so
    /// a twin's cost regressions are guarded without a second declaration.
    pub cost_twins: &'static [(&'static str, ResourceDecl)],
}

/// Every family, in a fixed order.
pub const FAMILIES: &[Family] = &[
    Family {
        name: "jobs",
        resources: jobs::RESOURCES,
        indexes: jobs::INDEXES,
        admitted: jobs::ADMITTED,
        unbounded_ratchet: jobs::UNBOUNDED_SHAPE_RATCHET,
        cost_gaps: jobs::COST_GAPS,
        pair_cost_ratchet: jobs::PAIR_COST_RATCHET,
        eq_range_cost_ratchet: jobs::EQ_RANGE_COST_RATCHET,
        cost_twins: jobs::COST_TWINS,
    },
    Family {
        name: "message_subscriptions",
        resources: message_subscriptions::RESOURCES,
        indexes: message_subscriptions::INDEXES,
        admitted: message_subscriptions::ADMITTED,
        unbounded_ratchet: message_subscriptions::UNBOUNDED_SHAPE_RATCHET,
        cost_gaps: message_subscriptions::COST_GAPS,
        pair_cost_ratchet: message_subscriptions::PAIR_COST_RATCHET,
        eq_range_cost_ratchet: message_subscriptions::EQ_RANGE_COST_RATCHET,
        cost_twins: &[],
    },
    Family {
        name: "decisions",
        resources: decisions::RESOURCES,
        indexes: decisions::INDEXES,
        admitted: decisions::ADMITTED,
        unbounded_ratchet: decisions::UNBOUNDED_SHAPE_RATCHET,
        cost_gaps: decisions::COST_GAPS,
        pair_cost_ratchet: decisions::PAIR_COST_RATCHET,
        eq_range_cost_ratchet: decisions::EQ_RANGE_COST_RATCHET,
        cost_twins: &[],
    },
    Family {
        name: "process",
        resources: process::RESOURCES,
        indexes: process::INDEXES,
        admitted: process::ADMITTED,
        unbounded_ratchet: process::UNBOUNDED_SHAPE_RATCHET,
        cost_gaps: process::COST_GAPS,
        pair_cost_ratchet: process::PAIR_COST_RATCHET,
        eq_range_cost_ratchet: process::EQ_RANGE_COST_RATCHET,
        cost_twins: &[],
    },
    Family {
        name: "element_instances",
        resources: element_instances::RESOURCES,
        indexes: element_instances::INDEXES,
        admitted: element_instances::ADMITTED,
        unbounded_ratchet: element_instances::UNBOUNDED_SHAPE_RATCHET,
        cost_gaps: element_instances::COST_GAPS,
        pair_cost_ratchet: element_instances::PAIR_COST_RATCHET,
        eq_range_cost_ratchet: element_instances::EQ_RANGE_COST_RATCHET,
        cost_twins: &[],
    },
    Family {
        name: "remaining",
        resources: remaining::RESOURCES,
        indexes: remaining::INDEXES,
        admitted: remaining::ADMITTED,
        unbounded_ratchet: remaining::UNBOUNDED_SHAPE_RATCHET,
        cost_gaps: remaining::COST_GAPS,
        pair_cost_ratchet: remaining::PAIR_COST_RATCHET,
        eq_range_cost_ratchet: remaining::EQ_RANGE_COST_RATCHET,
        cost_twins: &[],
    },
    Family {
        name: "agent_wait",
        resources: agent_wait::RESOURCES,
        indexes: agent_wait::INDEXES,
        admitted: agent_wait::ADMITTED,
        unbounded_ratchet: agent_wait::UNBOUNDED_SHAPE_RATCHET,
        cost_gaps: agent_wait::COST_GAPS,
        pair_cost_ratchet: agent_wait::PAIR_COST_RATCHET,
        eq_range_cost_ratchet: agent_wait::EQ_RANGE_COST_RATCHET,
        cost_twins: &[],
    },
];

/// The declared indexes serving `table`. A [`Family::cost_twins`] table has
/// its base's indexes under other names, so the base's declarations stand for
/// it. `main.<table>`, the hot rows of a split store (ADR 0075), has those of
/// `table`.
pub(crate) fn indexes_on(table: &str) -> impl Iterator<Item = &'static IndexDecl> {
    let table = table.strip_prefix("main.").unwrap_or(table);
    let family = FAMILIES.iter().find(|f| {
        f.resources.iter().any(|r| r.table == table)
            || f.cost_twins.iter().any(|(_, twin)| twin.table == table)
    });
    let base = family
        .and_then(|f| {
            let (base, _) = f.cost_twins.iter().find(|(_, twin)| twin.table == table)?;
            f.resources.iter().find(|r| r.name == *base)
        })
        .map_or_else(|| table.to_owned(), |r| r.table.to_owned());
    family
        .into_iter()
        .flat_map(|f| f.indexes)
        .filter(move |idx| idx.table == base)
}

/// Indexes an older release created that nothing declares any more, dropped at
/// open: an undeclared index would survive every upgrade and tax each write.
/// `idx_jobs_instance` and its cold twin are prefixes of `qx_jobs_instance`
/// and `qx_jobs_cold_instance` (#4182), and
/// `idx_process_instances_definition` of
/// `qx_process_instances_definition_key_unsigned_key`.
const RETIRED_INDEXES: &[&str] = &[
    "idx_jobs_instance",
    "idx_jobs_open",
    "idx_jobs_cold_instance",
    "idx_process_instances_definition",
];

/// Creates every family's declared indexes that do not exist yet.
/// Also the cold-jobs mirrors of the jobs family's indexes (#3979).
pub fn apply_indexes(conn: &Connection) -> rusqlite::Result<()> {
    for name in RETIRED_INDEXES {
        conn.execute_batch(&format!("DROP INDEX IF EXISTS main.\"{name}\""))?;
    }
    apply(conn, FAMILIES.iter().flat_map(|f| f.indexes.iter()))?;
    apply_sql(conn, jobs::cold_indexes().into_iter())?;
    // Derived lookup tables a declared field needs (#4422).
    agent_wait::apply_element_keys(conn)
}

fn apply<'a>(
    conn: &Connection,
    indexes: impl Iterator<Item = &'a IndexDecl>,
) -> rusqlite::Result<()> {
    apply_sql(
        conn,
        indexes.map(|idx| (idx.name.to_string(), idx.ddl(), idx.stored_sql())),
    )
}

/// Creates each `(name, ddl, stored sql)` index.
fn apply_sql(
    conn: &Connection,
    indexes: impl Iterator<Item = (String, String, String)>,
) -> rusqlite::Result<()> {
    for (name, ddl, stored) in indexes {
        // `IF NOT EXISTS` matches on the name alone: a same-named index left
        // with another table, column list or predicate (an older declaration)
        // would be kept silently and the search would not get the index it
        // declares. Rebuild any index whose shape differs from its declaration.
        if let Some(found) = existing_sql(conn, &name)?
            && found != stored
        {
            conn.execute_batch(&format!("DROP INDEX main.\"{name}\""))?;
        }
        conn.execute_batch(&ddl)?;
    }
    Ok(())
}

/// The persisted `CREATE INDEX` text of an existing index (compared with its
/// declaration's [`IndexDecl::stored_sql`]: column names alone cannot tell an
/// expression or `DESC` key apart, so an unchanged one would be rebuilt).
fn existing_sql(conn: &Connection, name: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT sql FROM main.sqlite_master WHERE type = 'index' AND name = ?1",
        [name],
        |r| r.get::<_, Option<String>>(0),
    )
    .map(|s| Some(s.unwrap_or_default()))
    .or_else(|e| match e {
        rusqlite::Error::QueryReturnedNoRows => Ok(None),
        e => Err(e),
    })
}

#[cfg(test)]
mod tests;
