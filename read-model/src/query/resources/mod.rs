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

/// Resources with an explicitly declared admitted filter × sort shape list
/// (#3887): every listed shape must be page-bounded (no temp B-tree sort, no
/// bare table scan) in both page directions.
pub const ADMITTED_SHAPES: &[(&str, &[QueryShape])] = &[
    ("agent_instances", agent_wait::ADMITTED_SHAPES),
    (
        "process_definitions",
        process::PROCESS_DEFINITIONS_ADMITTED_SHAPES,
    ),
    (
        "correlatedMessageSubscriptions",
        message_subscriptions::CORRELATED_ADMITTED_SHAPES,
    ),
    (
        "decision_definitions",
        decisions::DEFINITION_ADMITTED_SHAPES,
    ),
    (
        "decision_requirements",
        decisions::REQUIREMENTS_ADMITTED_SHAPES,
    ),
];

/// The shrinking ratchet of the plan guard (#3887): per resource, the exact
/// number of its [`query_shapes`](super::testing::query_shapes) whose first
/// page is not page-bounded, and the issue tracking them. A resource absent
/// from this list must have none. The guard fails if a count grows (a
/// regression) or shrinks (lower the entry, or drop it at zero).
pub const UNBOUNDED_SHAPE_RATCHET: &[(&str, usize, &str)] = &[
    (
        "agent_instances",
        16,
        "https://github.com/nanobpm/nano-bpm/issues/3993",
    ),
    (
        "jobs",
        81,
        "https://github.com/nanobpm/nano-bpm/issues/3994",
    ),
    (
        "messageSubscriptions",
        78,
        "https://github.com/nanobpm/nano-bpm/issues/3995",
    ),
    (
        "correlatedMessageSubscriptions",
        89,
        "https://github.com/nanobpm/nano-bpm/issues/3996",
    ),
    (
        "decision_definitions",
        95,
        "https://github.com/nanobpm/nano-bpm/issues/3997",
    ),
    (
        "decision_requirements",
        25,
        "https://github.com/nanobpm/nano-bpm/issues/3998",
    ),
    (
        "process_instances",
        43,
        "https://github.com/nanobpm/nano-bpm/issues/3999",
    ),
    (
        "process_definitions",
        7,
        "https://github.com/nanobpm/nano-bpm/issues/4000",
    ),
    (
        "element_instances",
        165,
        "https://github.com/nanobpm/nano-bpm/issues/4001",
    ),
    (
        "incidents",
        12,
        "https://github.com/nanobpm/nano-bpm/issues/4002",
    ),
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

    /// The generic `EXPLAIN` plan guard (#3887) over every resource's
    /// filter × sort shapes: admitted shapes are page-bounded, and the
    /// count of unbounded ones matches the ratchet exactly.
    #[test]
    fn every_resource_shape_is_page_bounded_or_ratcheted() {
        use crate::query::testing::{query_shapes, shape_is_page_bounded};
        let store = ReadStore::open(None).unwrap();
        let mut failures = Vec::new();
        store
            .with_read_conn(|c| {
                for f in FAMILIES {
                    for r in f.resources {
                        let admitted = ADMITTED_SHAPES
                            .iter()
                            .find(|(n, _)| *n == r.name)
                            .map_or(&[][..], |(_, s)| *s);
                        let shapes = query_shapes(r);
                        for a in admitted {
                            if !shapes.contains(a) {
                                failures.push(format!("{}: admitted {a:?} is not a shape", r.name));
                            } else if !shape_is_page_bounded(c, r, a)? {
                                failures.push(format!("{}: admitted {a:?} is unbounded", r.name));
                            }
                        }
                        let mut unbounded = 0usize;
                        for s in &shapes {
                            if !shape_is_page_bounded(c, r, s)? {
                                unbounded += 1;
                            }
                        }
                        let want = UNBOUNDED_SHAPE_RATCHET
                            .iter()
                            .find(|(n, _, _)| *n == r.name)
                            .map_or(0, |(_, n, _)| *n);
                        if unbounded != want {
                            failures.push(format!(
                                "{}: {unbounded} unbounded shapes, ratchet says {want}",
                                r.name
                            ));
                        }
                    }
                }
                Ok(())
            })
            .unwrap();
        for (n, _, _) in UNBOUNDED_SHAPE_RATCHET {
            assert!(
                FAMILIES
                    .iter()
                    .any(|f| f.resources.iter().any(|r| r.name == *n)),
                "ratchet names unknown resource {n}"
            );
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// An existing store opened by a build without the #3887 agent-instance
    /// indexes gains them on reopen (indexes apply at every open; no schema
    /// version bump).
    #[test]
    fn reopening_an_older_store_adds_the_admitted_shape_indexes() {
        let dir = std::env::temp_dir().join(format!("qx-upgrade-3887-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rm.sqlite");
        let new: Vec<&str> = agent_wait::INDEXES
            .iter()
            .map(|i| i.name)
            .filter(|n| {
                n.starts_with("qx_agent_instances_")
                    && (n.ends_with("_desc") || n.ends_with("_created") || n.ends_with("_updated"))
                    && !matches!(
                        *n,
                        "qx_agent_instances_created" | "qx_agent_instances_updated"
                    )
            })
            .collect();
        assert_eq!(new.len(), 14, "{new:?}");
        drop(ReadStore::open(Some(&path)).unwrap());
        // Simulate a store written by an older build: the indexes are absent.
        {
            let c = Connection::open(&path).unwrap();
            for n in &new {
                c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                    .unwrap();
            }
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        store
            .with_read_conn(|c| {
                for n in &new {
                    let k: i64 = c.query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
                        [n],
                        |r| r.get(0),
                    )?;
                    assert_eq!(k, 1, "{n} missing after reopen");
                }
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// An existing store opened by a build without the #3880 job indexes
    /// (the closed-state seek and the descending-sort twins) gains them on
    /// reopen, and the reopened store serves a closed-state search from them.
    #[test]
    fn reopening_an_older_store_adds_the_job_seek_indexes() {
        let dir = std::env::temp_dir().join(format!("qx-upgrade-3880-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rm.sqlite");
        let new: Vec<&str> = jobs::INDEXES
            .iter()
            .map(|i| i.name)
            .filter(|n| n.ends_with("_desc") || *n == "qx_jobs_closed_state")
            .collect();
        assert_eq!(new.len(), 7, "{new:?}");
        drop(ReadStore::open(Some(&path)).unwrap());
        {
            let c = Connection::open(&path).unwrap();
            for n in &new {
                c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                    .unwrap();
            }
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        store
            .with_read_conn(|c| {
                for n in &new {
                    let k: i64 = c.query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
                        [n],
                        |r| r.get(0),
                    )?;
                    assert_eq!(k, 1, "{n} missing after reopen");
                }
                let spec = crate::query::QuerySpec {
                    predicates: vec![crate::query::Predicate {
                        field: "state".to_owned(),
                        op: crate::query::Op::Eq,
                        values: vec![crate::query::Value::Int(jobs::CLOSED_STATES[0])],
                    }],
                    limit: 10,
                    ..Default::default()
                };
                let plan = crate::query::testing::explain_spec(c, &jobs::JOBS, &spec)?;
                assert!(
                    crate::query::testing::plan_uses_index(&plan, "qx_jobs_closed_state"),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
