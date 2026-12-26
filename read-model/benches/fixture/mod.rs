//! Deterministic nwf-scale read-model fixture (epic #3641).
//!
//! Builds a file-backed read-model database shaped like a long-running
//! workforce deployment: many completed element instances and jobs with few
//! open, plus agent instances carrying ~25 KB prompt blobs. Every value is a
//! pure function of the row index, so two runs produce byte-identical tables
//! and benchmark numbers are comparable across commits.
//!
//! It is shared by path (`#[path]`), not as a crate: the read-model smoke test
//! (`read-model/tests/nwf_fixture.rs`) builds it at [`Scale::SMOKE`], and the
//! server's search-route benchmark (`server/benches/search_routes.rs`) builds
//! it at [`Scale::NWF`].
//!
//! Rows are written with plain `INSERT`s on a separate connection after
//! [`ReadStore::open`] has created the schema, then the store is reopened, so
//! the fixture exercises exactly the tables and indexes production reads.

#![allow(dead_code, reason = "each consumer uses a different subset")]

use std::path::Path;

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::resources::remaining::{
    INCIDENT_STATE_ACTIVE, INCIDENT_STATE_RESOLVED, USER_TASK_STATE_COMPLETED,
    USER_TASK_STATE_CREATED,
};
use nanobpmn_read_model::query::rusqlite::{self, Connection, params};

/// Row counts of one fixture.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scale {
    pub process_instances: u64,
    pub element_instances: u64,
    pub jobs: u64,
    /// Jobs left open (`Created`); the rest are `Completed`.
    pub open_jobs: u64,
    pub agent_instances: u64,
    /// Bytes of the `system_prompt` blob on each agent instance.
    pub agent_blob_bytes: usize,
    /// Committed conversation-history turns per agent instance.
    pub history_turns: u64,
    /// User-operation audit-log rows, spread over [`Scale::audited_user_tasks`].
    pub audit_logs: u64,
    /// Distinct user-task keys the audit-log rows belong to.
    pub audited_user_tasks: u64,
    /// Incidents; the rest of the history is resolved.
    pub incidents: u64,
    /// Incidents left `ACTIVE`, spread evenly through the key range.
    pub open_incidents: u64,
    /// User tasks (`searchUserTasks`); the rest of the history is completed.
    pub user_tasks: u64,
    /// User tasks left `CREATED`, spread evenly through the key range.
    pub open_user_tasks: u64,
    /// Open message subscriptions (waiting catch events / receive tasks).
    pub message_subscriptions: u64,
    /// Correlation history: correlated message subscription rows.
    pub correlated_message_subscriptions: u64,
    /// Process variables (`searchVariables`), spread over the instances.
    pub variables: u64,
}

impl Scale {
    /// The nwf-scale shape: ~1.5M element instances, ~600k jobs (few open),
    /// ~20k agent instances of ~25 KB each.
    pub const NWF: Scale = Scale {
        process_instances: 100_000,
        element_instances: 1_500_000,
        jobs: 600_000,
        open_jobs: 500,
        agent_instances: 20_000,
        agent_blob_bytes: 25_000,
        history_turns: 5,
        audit_logs: 200_000,
        audited_user_tasks: 20_000,
        incidents: 50_000,
        open_incidents: 500,
        user_tasks: 100_000,
        open_user_tasks: 500,
        message_subscriptions: 2_000,
        correlated_message_subscriptions: 100_000,
        variables: 300_000,
    };

    /// A tiny shape with the same proportions, for tests.
    pub const SMOKE: Scale = Scale {
        process_instances: 100,
        element_instances: 1_500,
        jobs: 600,
        open_jobs: 5,
        agent_instances: 20,
        agent_blob_bytes: 2_500,
        history_turns: 5,
        audit_logs: 200,
        audited_user_tasks: 20,
        incidents: 50,
        open_incidents: 5,
        user_tasks: 100,
        open_user_tasks: 5,
        message_subscriptions: 20,
        correlated_message_subscriptions: 100,
        variables: 300,
    };

    /// `NANOBPMN_BENCH_SCALE=smoke` selects [`Scale::SMOKE`]; anything else
    /// (or unset) is [`Scale::NWF`].
    pub fn from_env() -> Scale {
        match std::env::var("NANOBPMN_BENCH_SCALE").as_deref() {
            Ok("smoke") => Scale::SMOKE,
            _ => Scale::NWF,
        }
    }
}

/// Key ranges: disjoint so a key identifies its table, as in production.
pub const PI_BASE: i64 = 1 << 40;
pub const EI_BASE: i64 = 2 << 40;
pub const JOB_BASE: i64 = 3 << 40;
pub const AGENT_BASE: i64 = 4 << 40;
pub const HISTORY_BASE: i64 = 5 << 40;
pub const AUDIT_BASE: i64 = 6 << 40;
/// User-task keys: the `user_tasks` rows, and the keys the audit-log rows
/// reference (the first [`Scale::audited_user_tasks`] of them).
pub const USER_TASK_BASE: i64 = 7 << 40;
pub const INCIDENT_BASE: i64 = 8 << 40;
/// Decision definition / requirements keys (the decision search probes).
pub const DECISION_BASE: i64 = 9 << 40;
pub const DRG_BASE: i64 = 10 << 40;
/// Message subscription keys (open and correlated share the key space: a
/// correlated row's `subscription_key` is a closed subscription's key).
pub const MSUB_BASE: i64 = 11 << 40;
/// Message keys of the correlation history.
pub const MESSAGE_BASE: i64 = 12 << 40;
/// Variable keys.
pub const VARIABLE_BASE: i64 = 13 << 40;
/// Generic deployed resources (`searchResources`, #4139): key base and
/// count, as [`RESOURCE_IDS`] ids with several versions each.
pub const RESOURCE_BASE: i64 = 14 << 40;
pub const RESOURCES: u64 = 2_000;
pub const RESOURCE_IDS: u64 = 200;

/// Distinct message names subscriptions spread over.
pub const MESSAGE_NAMES: u64 = 24;

/// Decision definitions and requirements graphs seeded (definitions are a
/// small, scale-independent set in production too).
pub const DECISIONS: u64 = 400;
pub const DRGS: u64 = 100;
/// Decision-instance rows (the decision-instance search probe, #3871): ten
/// evaluations per decision.
pub const DECISION_INSTANCES: u64 = DECISIONS * 10;

/// Fixed epoch for every timestamp (2026-01-01T00:00:00Z).
pub const T0_MS: i64 = 1_767_225_600_000;

/// Process definitions the instances spread over.
pub const DEFINITIONS: u64 = 8;

/// Deployed versions seeded per process definition id. Version 1 carries key
/// `1000 + def`, the key the seeded instances reference; later versions take
/// keys from [`DEFINITION_VERSION_BASE`].
pub const DEFINITION_VERSIONS: u64 = 4;
/// The version-1 key of definition 0: definition `def` has key `1000 + def`.
pub const DEFINITION_KEY_BASE: u64 = 1_000;
pub const DEFINITION_VERSION_BASE: i64 = 1_000_000;

/// Job types the jobs spread over.
pub const JOB_TYPES: u64 = 16;

/// The process instance key element instance / job / agent `i` belongs to.
/// The benchmark wall-clock deadline (`NANOBPMN_BENCH_DEADLINE_S`, default
/// 1800 s), shared by every benchmark phase that builds this fixture.
pub fn deadline() -> std::time::Duration {
    let secs = std::env::var("NANOBPMN_BENCH_DEADLINE_S")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(1_800);
    std::time::Duration::from_secs(secs)
}

/// Enforces the deadline independently of the benchmark thread: a fixture
/// build, probe, handler call or worker join that blocks can never return to
/// check a deadline itself, so a watchdog thread exits the process
/// unsuccessfully once it passes. Each benchmark process starts its own.
pub fn spawn_watchdog(limit: std::time::Duration) {
    std::thread::spawn(move || {
        std::thread::sleep(limit);
        eprintln!("FAIL deadline of {limit:?} exceeded (watchdog)");
        std::process::exit(1);
    });
}

pub fn instance_of(i: u64, scale: &Scale) -> i64 {
    PI_BASE + (i % scale.process_instances.max(1)) as i64
}

fn definition_of(pi: u64) -> u64 {
    pi % DEFINITIONS
}

/// Builds the fixture at `path` (which must not exist yet) and returns the
/// opened store.
pub fn build(path: &Path, scale: &Scale) -> rusqlite::Result<ReadStore> {
    drop(ReadStore::open(Some(path))?);
    let mut conn = Connection::open(path)?;
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF;")?;
    let tx = conn.transaction()?;
    {
        let mut pi = tx.prepare(
            "INSERT INTO process_instances (key, process_id, process_definition_id, \
             process_definition_key, version, state, start_date_ms, has_incident, tags, \
             end_date_ms) VALUES (?1, ?2, ?2, ?3, 1, ?4, ?5, 0, '[]', ?6)",
        )?;
        for i in 0..scale.process_instances {
            let def = definition_of(i);
            let open = i % 50 == 0;
            let start = T0_MS + i as i64 * 1_000;
            pi.execute(params![
                PI_BASE + i as i64,
                format!("process-{def}"),
                (1_000 + def).to_string(),
                if open { 0 } else { 1 },
                start,
                if open { None } else { Some(start + 60_000) },
            ])?;
        }
        let mut ei = tx.prepare(
            "INSERT INTO element_instances (element_instance_key, instance_key, \
             process_definition_id, process_definition_key, element_id, element_type, state, \
             start_date_ms, end_date_ms, scope_key) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?2)",
        )?;
        for i in 0..scale.element_instances {
            let pi_key = instance_of(i, scale);
            let def = definition_of((pi_key - PI_BASE) as u64);
            let open = i % 1_000 == 0;
            let start = T0_MS + i as i64 * 10;
            ei.execute(params![
                EI_BASE + i as i64,
                pi_key,
                format!("process-{def}"),
                (1_000 + def).to_string(),
                format!("task-{}", i % 12),
                if i % 3 == 0 {
                    "SERVICE_TASK"
                } else {
                    "USER_TASK"
                },
                if open { 0 } else { 1 },
                start,
                if open { None } else { Some(start + 5) },
            ])?;
        }
        let mut job = tx.prepare(
            "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, job_type, \
             state, retries, process_definition_id, process_definition_key, created_at_ms, \
             end_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 3, ?7, ?8, ?9, ?10)",
        )?;
        // Open jobs are spread evenly through the key range so neither end of
        // a key-ordered scan finds them all at once.
        let stride = (scale.jobs / scale.open_jobs.max(1)).max(1);
        for i in 0..scale.jobs {
            let pi_key = instance_of(i, scale);
            let def = definition_of((pi_key - PI_BASE) as u64);
            let open = i % stride == 0 && i / stride < scale.open_jobs;
            let created = T0_MS + i as i64 * 20;
            job.execute(params![
                JOB_BASE + i as i64,
                pi_key,
                EI_BASE + (i % scale.element_instances.max(1)) as i64,
                format!("task-{}", i % 12),
                format!("job-type-{}", i % JOB_TYPES),
                if open { 0 } else { 4 },
                format!("process-{def}"),
                (1_000 + def).to_string(),
                created,
                if open { None } else { Some(created + 7) },
            ])?;
        }
        let mut agent = tx.prepare(
            "INSERT INTO agent_instances (agent_instance_key, element_instance_key, element_id, \
             process_instance_key, root_process_instance_key, process_definition_key, \
             process_definition_id, tenant_id, status, agent_type, system_prompt, \
             creation_date_ms, last_updated_date_ms) \
             VALUES (?1, ?2, 'agent', ?3, ?3, ?4, ?5, '<default>', ?6, 'ai-agent', ?7, ?8, ?8)",
        )?;
        for i in 0..scale.agent_instances {
            let pi_key = instance_of(i, scale);
            let def = definition_of((pi_key - PI_BASE) as u64);
            agent.execute(params![
                AGENT_BASE + i as i64,
                EI_BASE + (i % scale.element_instances.max(1)) as i64,
                pi_key,
                (1_000 + def) as i64,
                format!("process-{def}"),
                if i % 100 == 0 { "RUNNING" } else { "COMPLETED" },
                blob(i, scale.agent_blob_bytes),
                T0_MS + i as i64 * 1_000,
            ])?;
        }
        let mut hist = tx.prepare(
            "INSERT INTO agent_history (agent_history_key, agent_instance_key, \
             element_instance_key, process_instance_key, root_process_instance_key, \
             process_definition_key, process_definition_id, tenant_id, loop_iteration, role, \
             produced_at_ms, content_json, commit_status) \
             VALUES (?1, ?2, ?3, ?4, ?4, ?5, ?6, '<default>', ?7, ?8, ?9, ?10, 'COMMITTED')",
        )?;
        for i in 0..scale.agent_instances {
            let pi_key = instance_of(i, scale);
            let def = definition_of((pi_key - PI_BASE) as u64);
            for turn in 0..scale.history_turns {
                let n = i * scale.history_turns + turn;
                hist.execute(params![
                    HISTORY_BASE + n as i64,
                    AGENT_BASE + i as i64,
                    EI_BASE + (i % scale.element_instances.max(1)) as i64,
                    pi_key,
                    (1_000 + def) as i64,
                    format!("process-{def}"),
                    turn as i64 + 1,
                    if turn % 2 == 0 { "USER" } else { "ASSISTANT" },
                    T0_MS + n as i64 * 100,
                    format!("[{{\"content_type\":\"Text\",\"text\":\"turn {n}\"}}]"),
                ])?;
            }
        }
        let mut audit = tx.prepare(
            "INSERT INTO audit_logs (key, operation_type, entity_type, category, result, \
             actor_type, actor_id, tenant_id, timestamp_ms, user_task_key) \
             VALUES (?1, 'UPDATE', 'USER_TASK', 'USER_TASKS', 'SUCCESS', 'USER', 'demo', \
             '<default>', ?2, ?3)",
        )?;
        for i in 0..scale.audit_logs {
            audit.execute(params![
                AUDIT_BASE + i as i64,
                T0_MS + i as i64 * 50,
                USER_TASK_BASE + (i % scale.audited_user_tasks.max(1)) as i64,
            ])?;
        }
        // Open incidents are spread like the open jobs.
        let mut incident = tx.prepare(
            "INSERT INTO incidents (key, instance_key, element_instance_key, element_id, kind, \
             state, reason, job_key, created_at_ms, process_definition_id, \
             process_definition_key) VALUES (?1, ?2, ?3, ?4, 0, ?5, 'boom', ?6, ?7, ?8, ?9)",
        )?;
        let stride = (scale.incidents / scale.open_incidents.max(1)).max(1);
        for i in 0..scale.incidents {
            let pi_key = instance_of(i, scale);
            let def = definition_of((pi_key - PI_BASE) as u64);
            let open = i % stride == 0 && i / stride < scale.open_incidents;
            incident.execute(params![
                INCIDENT_BASE + i as i64,
                pi_key,
                EI_BASE + (i % scale.element_instances.max(1)) as i64,
                format!("task-{}", i % 12),
                if open {
                    INCIDENT_STATE_ACTIVE
                } else {
                    INCIDENT_STATE_RESOLVED
                },
                JOB_BASE + (i % scale.jobs.max(1)) as i64,
                T0_MS + i as i64 * 30,
                format!("process-{def}"),
                (1_000 + def).to_string(),
            ])?;
        }
        // Open user tasks are spread like the open incidents.
        let mut user_task = tx.prepare(
            "INSERT INTO user_tasks (key, instance_key, element_instance_key, element_id, \
             state, assignee, created_at_ms, process_definition_id, process_definition_key, \
             process_definition_version, completion_date_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 1, ?10)",
        )?;
        let stride = (scale.user_tasks / scale.open_user_tasks.max(1)).max(1);
        for i in 0..scale.user_tasks {
            let pi_key = instance_of(i, scale);
            let def = definition_of((pi_key - PI_BASE) as u64);
            let open = i % stride == 0 && i / stride < scale.open_user_tasks;
            let created = T0_MS + i as i64 * 20;
            user_task.execute(params![
                USER_TASK_BASE + i as i64,
                pi_key,
                EI_BASE + (i % scale.element_instances.max(1)) as i64,
                format!("task-{}", i % 12),
                if open {
                    USER_TASK_STATE_CREATED
                } else {
                    USER_TASK_STATE_COMPLETED
                },
                format!("user-{}", i % 50),
                created,
                format!("process-{def}"),
                (1_000 + def).to_string(),
                (!open).then_some(created + 1_000),
            ])?;
        }
        let mut msub = tx.prepare(
            "INSERT INTO message_subscriptions (business_id, subscription_key, instance_key, \
             element_instance_key, element_id, message_name, correlation_key, created_at_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )?;
        for i in 0..scale.message_subscriptions {
            let pi_key = instance_of(i, scale);
            msub.execute(params![
                if i % 4 == 0 {
                    Some(format!("biz-{i}"))
                } else {
                    None
                },
                MSUB_BASE + i as i64,
                pi_key,
                EI_BASE + (i % scale.element_instances.max(1)) as i64,
                format!("catch-{}", i % 6),
                format!("message-{}", i % MESSAGE_NAMES),
                format!("corr-{i}"),
                T0_MS + i as i64 * 500,
            ])?;
        }
        let mut corr = tx.prepare(
            "INSERT INTO correlated_message_subscriptions (business_id, message_key, \
             subscription_key, instance_key, element_instance_key, element_id, message_name, \
             correlation_key, correlation_time_ms, partition_id, subscription_business_id, \
             subscription_business_id_captured) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 1, ?1, 1)",
        )?;
        for i in 0..scale.correlated_message_subscriptions {
            let pi_key = instance_of(i, scale);
            corr.execute(params![
                if i % 4 == 0 {
                    Some(format!("biz-{i}"))
                } else {
                    None
                },
                MESSAGE_BASE + i as i64,
                MSUB_BASE + (scale.message_subscriptions + i) as i64,
                pi_key,
                EI_BASE + (i % scale.element_instances.max(1)) as i64,
                format!("catch-{}", i % 6),
                format!("message-{}", i % MESSAGE_NAMES),
                format!("corr-closed-{i}"),
                T0_MS + i as i64 * 200,
            ])?;
        }
    }
    {
        let mut var = tx.prepare(
            "INSERT INTO variables (key, instance_key, scope_key, name, value, \
             process_definition_id, process_definition_key) \
             VALUES (?1, ?2, ?2, ?3, ?4, ?5, ?6)",
        )?;
        for i in 0..scale.variables {
            let pi = i % scale.process_instances.max(1);
            let def = definition_of(pi);
            var.execute(params![
                VARIABLE_BASE + i as i64,
                PI_BASE + pi as i64,
                format!("var-{}", i / scale.process_instances.max(1)),
                format!("\"value-{i}\""),
                format!("process-{def}"),
                (1_000 + def).to_string(),
            ])?;
        }
    }
    {
        let mut pd = tx.prepare(
            "INSERT INTO process_definitions (key, process_id, version, name, xml) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
        for def in 0..DEFINITIONS {
            for v in 1..=DEFINITION_VERSIONS {
                let key = if v == 1 {
                    1_000 + def as i64
                } else {
                    DEFINITION_VERSION_BASE + (def * DEFINITION_VERSIONS + v) as i64
                };
                pd.execute(params![
                    key,
                    format!("process-{def}"),
                    v as i64,
                    format!("process {def}"),
                    format!("<definitions id=\"process-{def}-v{v}\"/>"),
                ])?;
            }
        }
    }
    {
        let mut res = tx.prepare(
            "INSERT INTO resources (resource_key, resource_id, resource_name, version, \
             version_tag, content, tenant_id, deployment_key) \
             VALUES (?1, ?2, ?3, ?4, NULL, ?5, '<default>', ?6)",
        )?;
        for i in 0..RESOURCES {
            let id = i % RESOURCE_IDS;
            res.execute(params![
                RESOURCE_BASE + i as i64,
                format!("resource-{id}"),
                format!("resource-{id}.json"),
                (1 + i / RESOURCE_IDS) as i64,
                format!("{{\"resource\": {i}}}"),
                RESOURCE_BASE + i as i64,
            ])?;
        }
    }
    {
        let mut drg = tx.prepare(
            "INSERT INTO decision_requirements (drg_id, drg_key, name, version, resource_name) \
             VALUES (?1, ?2, ?3, 1, ?4)",
        )?;
        for i in 0..DRGS {
            drg.execute(params![
                format!("drg-{i}"),
                DRG_BASE + i as i64,
                format!("drg name {i}"),
                format!("drg-{i}.dmn"),
            ])?;
        }
        let mut dec = tx.prepare(
            "INSERT INTO decision_definitions (decision_id, decision_key, name, version, \
             decision_requirements_key, decision_requirements_id, \
             decision_requirements_name, decision_requirements_version) \
             VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, 1)",
        )?;
        for i in 0..DECISIONS {
            let g = i % DRGS;
            dec.execute(params![
                format!("decision-{i}"),
                DECISION_BASE + i as i64,
                format!("decision {i}"),
                DRG_BASE + g as i64,
                format!("drg-{g}"),
                format!("drg name {g}"),
            ])?;
        }
        let mut di = tx.prepare(
            "INSERT INTO decision_instances (eval_instance_key, decision_evaluation_key, idx, \
             decision_id, decision_key, decision_name, decision_type, version, \
             decision_requirements_id, decision_requirements_key, root_decision_key, \
             instance_key, element_instance_key, state, evaluation_date_ms, result_json, \
             inputs_json, rules_json, tenant_id, decision_instance_key) \
             VALUES (?1, ?2, 1, ?3, ?4, ?5, 'DECISION_TABLE', 1, ?6, ?7, ?4, ?8, ?9, \
             'EVALUATED', 0, '1', '[]', '[]', '<default>', ?10)",
        )?;
        for i in 0..DECISION_INSTANCES {
            let d = i % DECISIONS;
            let g = d % DRGS;
            let evaluation = DECISION_BASE + (DECISIONS + i) as i64;
            di.execute(params![
                format!("{evaluation}-1"),
                evaluation,
                format!("decision-{d}"),
                DECISION_BASE + d as i64,
                format!("decision {d}"),
                format!("drg-{g}"),
                DRG_BASE + g as i64,
                PI_BASE,
                EI_BASE,
                i as i64 + 1,
            ])?;
        }
    }
    tx.commit()?;
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    drop(conn);
    ReadStore::open(Some(path))
}

/// A deterministic, non-repeating-prefix text blob of `len` bytes.
fn blob(i: u64, len: usize) -> String {
    let mut s = format!("agent {i} system prompt: ");
    let mut x = i.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    while s.len() < len {
        x = x
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        s.push(char::from(b'a' + (x >> 59) as u8 % 26));
        if x.is_multiple_of(7) {
            s.push(' ');
        }
    }
    s.truncate(len);
    s
}
