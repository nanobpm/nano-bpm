//! Per-family declaration registry (ADR 0072, seam (b)).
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
        conn.execute_batch(&idx.ddl())?;
    }
    Ok(())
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
