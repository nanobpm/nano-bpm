//! The nwf-scale benchmark fixture (epic #3641) builds, is deterministic and
//! has the advertised shape. Run at [`Scale::SMOKE`]; the server benchmark
//! builds the same generator at [`Scale::NWF`].
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

#[path = "../benches/fixture/mod.rs"]
mod fixture;

use fixture::Scale;
use nanobpmn_read_model::query::ReadModelError;

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("nwf-fixture-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("read.db")
}

fn digest(store: &nanobpmn_read_model::ReadStore) -> Vec<(String, i64, i64)> {
    store
        .with_read_conn(|c| {
            let mut out = Vec::new();
            for (table, key) in [
                ("process_instances", "key"),
                ("element_instances", "element_instance_key"),
                ("jobs", "key"),
                ("agent_instances", "agent_instance_key"),
                ("agent_history", "agent_history_key"),
                ("audit_logs", "key"),
                ("incidents", "key"),
                ("user_tasks", "key"),
                ("message_subscriptions", "subscription_key"),
                ("correlated_message_subscriptions", "message_key"),
            ] {
                let (n, sum): (i64, i64) = c.query_row(
                    &format!("SELECT COUNT(*), TOTAL({key} % 1000003) FROM {table}"),
                    [],
                    |r| Ok((r.get(0)?, r.get::<_, f64>(1)? as i64)),
                )?;
                out.push((table.to_owned(), n, sum));
            }
            Ok::<_, ReadModelError>(out)
        })
        .unwrap()
}

#[test]
fn smoke_fixture_has_the_nwf_shape_and_is_deterministic() {
    let s = Scale::SMOKE;
    let a = fixture::build(&scratch("a"), &s).unwrap();
    let b = fixture::build(&scratch("b"), &s).unwrap();
    let da = digest(&a);
    assert_eq!(da, digest(&b), "two builds must be identical");
    let counts: Vec<i64> = da.iter().map(|(_, n, _)| *n).collect();
    assert_eq!(
        counts,
        vec![
            s.process_instances as i64,
            s.element_instances as i64,
            s.jobs as i64,
            s.agent_instances as i64,
            (s.agent_instances * s.history_turns) as i64,
            s.audit_logs as i64,
            s.incidents as i64,
            s.user_tasks as i64,
            s.message_subscriptions as i64,
            s.correlated_message_subscriptions as i64,
        ]
    );
    let (open_jobs, blob): (i64, i64) = a
        .with_read_conn(|c| {
            Ok::<_, ReadModelError>((
                c.query_row("SELECT COUNT(*) FROM jobs WHERE state = 0", [], |r| {
                    r.get(0)
                })?,
                c.query_row(
                    "SELECT MIN(LENGTH(system_prompt)) FROM agent_instances",
                    [],
                    |r| r.get(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!(open_jobs, s.open_jobs as i64);
    let open_incidents: i64 = a
        .with_read_conn(|c| {
            Ok::<_, ReadModelError>(c.query_row(
                "SELECT COUNT(*) FROM incidents WHERE state = ?1",
                [nanobpmn_read_model::query::resources::remaining::INCIDENT_STATE_ACTIVE],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(open_incidents, s.open_incidents as i64);
    assert_eq!(a.incidents().len() as u64, s.incidents);
    let open_user_tasks: i64 = a
        .with_read_conn(|c| {
            Ok::<_, ReadModelError>(c.query_row(
                "SELECT COUNT(*) FROM user_tasks WHERE state = ?1",
                [nanobpmn_read_model::query::resources::remaining::USER_TASK_STATE_CREATED],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(open_user_tasks, s.open_user_tasks as i64);
    assert_eq!(a.user_tasks().len() as u64, s.user_tasks);
    // The search-route benchmark probes read these through the store, not SQL.
    assert_eq!(
        a.message_subscriptions().len() as u64,
        s.message_subscriptions
    );
    assert_eq!(
        a.correlated_message_subscriptions().len() as u64,
        s.correlated_message_subscriptions
    );
    assert_eq!(blob, s.agent_blob_bytes as i64);
    // The production loaders read the fixture.
    assert_eq!(a.jobs().len() as u64, s.jobs);
    assert_eq!(a.element_instances().len() as u64, s.element_instances);
    // The searchProcessDefinitions probe has definitions to search (#3861):
    // every definition id, several versions each.
    let defs = a.process_definitions();
    assert_eq!(
        defs.len() as u64,
        fixture::DEFINITIONS * fixture::DEFINITION_VERSIONS
    );
    // The task-scoped audit-log and agent-history reads the benchmark probes
    // find their rows.
    assert_eq!(
        a.audit_logs_for_user_task(fixture::USER_TASK_BASE as u64)
            .len() as u64,
        s.audit_logs / s.audited_user_tasks
    );
    assert_eq!(
        a.agent_history_of(
            fixture::AGENT_BASE as u64,
            &[nanobpmn_engine_core::AgentHistoryCommitStatus::Committed]
        )
        .len() as u64,
        s.history_turns
    );
}
