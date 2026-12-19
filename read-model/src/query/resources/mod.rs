//! Per-family declaration registry (ADR 0073, seam (b)).
//!
//! Each family module owns its resource/field declarations AND the indexes
//! that serve them (`pub const INDEXES`). [`apply_indexes`] runs at every
//! store open and creates them with `CREATE INDEX IF NOT EXISTS`, so a family
//! adds an index without touching `SCHEMA` or the migration list in
//! `store.rs`. Declared index names carry [`INDEX_PREFIX`] so they never
//! collide with a `SCHEMA` index.

use rusqlite::Connection;

#[cfg(doc)]
use super::INDEX_PREFIX;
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
}

/// Every family, in a fixed order.
pub const FAMILIES: &[Family] = &[
    Family {
        name: "jobs",
        resources: jobs::RESOURCES,
        indexes: jobs::INDEXES,
    },
    Family {
        name: "message_subscriptions",
        resources: message_subscriptions::RESOURCES,
        indexes: message_subscriptions::INDEXES,
    },
    Family {
        name: "decisions",
        resources: decisions::RESOURCES,
        indexes: decisions::INDEXES,
    },
    Family {
        name: "process",
        resources: process::RESOURCES,
        indexes: process::INDEXES,
    },
    Family {
        name: "element_instances",
        resources: element_instances::RESOURCES,
        indexes: element_instances::INDEXES,
    },
    Family {
        name: "remaining",
        resources: remaining::RESOURCES,
        indexes: remaining::INDEXES,
    },
    Family {
        name: "agent_wait",
        resources: agent_wait::RESOURCES,
        indexes: agent_wait::INDEXES,
    },
];

/// Creates every family's declared indexes that do not exist yet.
pub fn apply_indexes(conn: &Connection) -> rusqlite::Result<()> {
    apply(conn, FAMILIES.iter().flat_map(|f| f.indexes.iter()))
}

fn apply<'a>(
    conn: &Connection,
    indexes: impl Iterator<Item = &'a IndexDecl>,
) -> rusqlite::Result<()> {
    for idx in indexes {
        // `IF NOT EXISTS` matches on the name alone: a same-named index left
        // with another table, column list or predicate (an older declaration)
        // would be kept silently and the search would not get the index it
        // declares. Rebuild any index whose shape differs from its declaration.
        if let Some(found) = existing_sql(conn, idx.name)?
            && found != idx.stored_sql()
        {
            conn.execute_batch(&format!("DROP INDEX main.\"{}\"", idx.name))?;
        }
        conn.execute_batch(&idx.ddl())?;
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
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::ReadStore;
    use crate::query::INDEX_PREFIX;

    const PROBE: IndexDecl = IndexDecl {
        name: "qx_probe_jobs_key",
        table: "jobs",
        columns: &["key"],
        where_clause: None,
    };

    #[test]
    fn declared_names_are_prefixed_and_unique() {
        let mut seen = BTreeSet::new();
        let mut resources = BTreeSet::new();
        for f in FAMILIES {
            for i in f.indexes {
                assert!(i.name.starts_with(INDEX_PREFIX), "{} lacks prefix", i.name);
                assert!(seen.insert(i.name), "duplicate index {}", i.name);
            }
            for r in f.resources {
                assert!(resources.insert(r.name), "duplicate resource {}", r.name);
            }
        }
        assert_eq!(FAMILIES.len(), 7);
    }

    #[test]
    fn indexes_apply_to_the_schema_and_reapply_idempotently() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                apply_indexes(c)?;
                apply_indexes(c)?;
                apply(c, [PROBE, PROBE].iter())?;
                let n: i64 = c.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?",
                    [PROBE.name],
                    |r| r.get(0),
                )?;
                assert_eq!(n, 1);
                Ok(())
            })
            .unwrap();
    }

    fn columns_of(c: &Connection, name: &str) -> Vec<String> {
        let mut st = c
            .prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")
            .unwrap();
        st.query_map([name], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap()
    }

    #[test]
    fn a_same_named_index_with_other_columns_is_rebuilt() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                // A stale index under the declared name, on the wrong columns.
                c.execute_batch(&format!(
                    "CREATE INDEX main.\"{}\" ON jobs (key, state)",
                    PROBE.name
                ))?;
                apply(c, [PROBE].iter())?;
                assert_eq!(columns_of(c, PROBE.name), vec!["key".to_string()]);
                // A stale partial index under the declared name is rebuilt too.
                c.execute_batch(&format!(
                    "DROP INDEX main.\"{0}\"; CREATE INDEX main.\"{0}\" ON jobs (key) \
                     WHERE key > 0",
                    PROBE.name
                ))?;
                apply(c, [PROBE].iter())?;
                let sql: String = c.query_row(
                    "SELECT sql FROM sqlite_master WHERE name = ?1",
                    [PROBE.name],
                    |r| r.get(0),
                )?;
                assert!(!sql.contains("WHERE"), "{sql}");
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn unchanged_expression_and_desc_indexes_are_not_rebuilt() {
        const EXPR: IndexDecl = IndexDecl {
            name: "qx_probe_jobs_expr",
            table: "jobs",
            columns: &["(key < 0)", "key DESC"],
            where_clause: Some("key > 0"),
        };
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                apply(c, [EXPR].iter())?;
                let sql: String = c.query_row(
                    "SELECT sql FROM sqlite_master WHERE name = ?1",
                    [EXPR.name],
                    |r| r.get(0),
                )?;
                assert_eq!(sql, EXPR.stored_sql());
                // `apply` rebuilds iff the stored text differs: equal text
                // means a reopen keeps the index as is.
                apply(c, [EXPR].iter())?;
                // Every declared index is stored exactly as declared.
                apply_indexes(c)?;
                for f in FAMILIES {
                    for i in f.indexes {
                        let s: String = c.query_row(
                            "SELECT sql FROM sqlite_master WHERE name = ?1",
                            [i.name],
                            |r| r.get(0),
                        )?;
                        assert_eq!(s, i.stored_sql(), "{}", i.name);
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn file_store_reopens_with_its_indexes() {
        let dir = std::env::temp_dir().join(format!("qx-reopen-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rm.sqlite");
        for _ in 0..2 {
            let store = ReadStore::open(Some(&path)).unwrap();
            store.with_read_conn(|c| Ok(apply_indexes(c)?)).unwrap();
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
