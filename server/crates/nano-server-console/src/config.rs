//! Console configuration panel backend.
//!
//! Serves two read-only config surfaces the console renders under a cog in the
//! left rail:
//!
//! * **Server config** ([`server_config`]) — the operator-facing runtime knobs.
//!   Basic mode shows a single control for the SLA mode (preserve latency ⇄
//!   preserve admission; see ADR 0013); advanced mode lists every
//!   `NANOBPMN_*` environment parameter with its category, documented default,
//!   and current value. Parameters are **read-only for now** (set on startup via
//!   the environment) — the panel surfaces them for visibility.
//!
//! * **IDE config** ([`ide_config`]) — the language-pack toolchains and the
//!   external system dependencies they need. Any missing dependency (e.g. Node
//!   for embedded workers, or `cargo` for the Rust pack) is surfaced with
//!   OS-aware install guidance, mirroring what the optimization plane does — so a user whose
//!   Node is not installed is told exactly what to install and why. Language
//!   packs can extend this panel with their own config fields
//!   ([`extensions::ConfigField`]).

use std::process::Command;

use nano_server_runtime::backpressure::SlaMode;
use serde::Serialize;

use super::extensions;

// ---------------------------------------------------------------------------
// Server config
// ---------------------------------------------------------------------------

/// A single environment-driven server parameter, surfaced read-only.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EnvParam {
    /// The `NANOBPMN_*` environment variable name.
    key: &'static str,
    /// Grouping shown in the advanced view.
    category: &'static str,
    /// Human-facing label.
    label: &'static str,
    /// What the parameter controls.
    description: &'static str,
    /// Documented default when unset.
    default: &'static str,
    /// The value currently set in the process environment, if any.
    value: Option<String>,
}

/// Static registry of the server parameters worth surfacing, grouped by concern.
/// `(key, category, label, default, description)`.
const PARAMS: &[(&str, &str, &str, &str, &str)] = &[
    // --- Admission / SLA -----------------------------------------------------
    (
        "NANOBPMN_SLA_MODE",
        "Admission & SLA",
        "SLA mode",
        "latency",
        "Behaviour at the saturation ceiling: preserve end-to-end latency (shed admission) or preserve admission (accept latency). See ADR 0013.",
    ),
    (
        "NANOBPMN_ADMISSION_MAX_BACKLOG",
        "Admission & SLA",
        "Max runnable backlog",
        "auto",
        "Per-node runnable (task-job) backlog above which creates are shed (latency mode); parked instances create no jobs and are never shed. Default `auto` runs a self-optimizing governor that tunes the cap to the throughput knee from measured latency. Set an explicit fixed cap (a few thousand/node), or 'off' to disable.",
    ),
    (
        "NANOBPMN_ADMISSION_MAX_CREATE_QUEUE",
        "Admission & SLA",
        "Max create queue",
        "adaptive",
        "Create-queue depth rail — a memory-safety guard active in every SLA mode.",
    ),
    (
        "NANOBPMN_COMMAND_MAX_QUEUE_WAIT_MS",
        "Admission & SLA",
        "Max command queue wait",
        "5000",
        "Longest a client command waits in front of the engine before it is refused with a retryable 503 (0 = off).",
    ),
    (
        "NANOBPMN_COMMAND_MAX_QUEUE_DEPTH",
        "Admission & SLA",
        "Max command queue depth",
        "0 (off)",
        "Hard per-queue depth cap for client commands; excess is refused with a retryable 503.",
    ),
    (
        "NANOBPMN_WORKER_CONCURRENCY",
        "Admission & SLA",
        "Worker concurrency governor",
        "auto",
        "Active dispatch width: how many subscribers the push dispatcher fans each job type out to per pass. Over-provisioning past the ~50-worker/node knee roughly halves throughput (activation is High-priority in the shared engine mailbox). Default `auto` runs a self-optimizing governor that converges the active width on the completion-throughput knee from measured latency; excess subscribers are parked (round-robin, never starved). Set an explicit fixed width, or 'off' for no cap. See ADR 0017.",
    ),
    (
        "NANOBPMN_BACKPRESSURE_MAX_INFLIGHT",
        "Admission & SLA",
        "Max in-flight (AIMD ceiling)",
        "adaptive",
        "Upper bound the adaptive concurrency limiter will open to before shedding.",
    ),
    (
        "NANOBPMN_STREAM_SUBMISSION_WINDOW",
        "Admission & SLA",
        "Stream submission window",
        "auto",
        "Per-connection falcon submission-credit window (create intake metering).",
    ),
    (
        "NANOBPMN_FALCON_MAX_CONNECTIONS",
        "Admission & SLA",
        "Falcon connection cap",
        "4096",
        "Global cap on open public /falcon connections; further upgrades get 503.",
    ),
    (
        "NANOBPMN_FALCON_MAX_SUBSCRIPTIONS",
        "Admission & SLA",
        "Falcon subscriptions per connection",
        "256",
        "Per-connection cap on distinct job-type subscriptions.",
    ),
    (
        "NANOBPMN_FALCON_MAX_AWAITS",
        "Admission & SLA",
        "Falcon in-flight awaits per connection",
        "1024",
        "Per-connection cap on in-flight awaitInstance / awaitCompletion waits.",
    ),
    // --- Memory & spill ------------------------------------------------------
    (
        "NANOBPMN_MEM_WATERMARK",
        "Memory & spill",
        "Memory watermark mode",
        "adaptive",
        "Resident-memory rail governing when create admission backs off. `adaptive` sizes from host RAM.",
    ),
    (
        "NANOBPMN_MEM_WATERMARK_MB",
        "Memory & spill",
        "Memory watermark (MB)",
        "(adaptive)",
        "Explicit resident-memory watermark in MB, overriding the adaptive sizing.",
    ),
    (
        "NANOBPMN_VAR_SPILL",
        "Memory & spill",
        "Variable spill mode",
        "adaptive",
        "Spill live process variables to disk under RAM pressure. `adaptive` is the default.",
    ),
    (
        "NANOBPMN_VAR_SPILL_MB",
        "Memory & spill",
        "Variable spill watermark (MB)",
        "(adaptive)",
        "Resident-variable budget before spilling begins, when not adaptive.",
    ),
    (
        "NANOBPMN_COLD_SPILL",
        "Memory & spill",
        "Cold spill mode",
        "adaptive",
        "Spill cold/idle instance state to disk under pressure.",
    ),
    (
        "NANOBPMN_PIPELINE_BYTES",
        "Memory & spill",
        "Pipeline bytes rail",
        "adaptive",
        "In-flight create payload-bytes watermark — a memory-safety rail active in every SLA mode.",
    ),
    (
        "NANOBPMN_IDLE_PURGE_MS",
        "Memory & spill",
        "Idle purge interval (ms)",
        "5000",
        "Idle tick that shrinks hot-state maps and returns freed arenas to the OS. 0 disables.",
    ),
    // --- Durability & journal ------------------------------------------------
    (
        "NANOBPMN_DURABILITY",
        "Durability & journal",
        "Durability tier",
        "default",
        "Write-path durability tier (see ADR 0003).",
    ),
    (
        "NANOBPMN_JOURNAL",
        "Durability & journal",
        "Journal mode",
        "segmented",
        "Journal implementation. `segmented` gives bounded-disk compaction.",
    ),
    (
        "NANOBPMN_JOURNAL_SEGMENT_BYTES",
        "Durability & journal",
        "Journal segment size (bytes)",
        "(default)",
        "Target size of each journal segment before rotation/compaction.",
    ),
    (
        "NANOBPMN_LEAN_SNAPSHOT",
        "Durability & journal",
        "Lean snapshots",
        "1",
        "Control-only snapshots backed by the durable var-store (Fix 1b / ADR 0012).",
    ),
    (
        "NANOBPMN_SNAPSHOT_INTERVAL_MS",
        "Durability & journal",
        "Snapshot interval (ms)",
        "(default)",
        "How often the engine snapshots control state for compaction/recovery.",
    ),
    (
        "NANOBPMN_VARSTORE_WAL_CHECKPOINT_SECS",
        "Durability & journal",
        "Var-store WAL checkpoint (s)",
        "30",
        "Interval for truncating the durable var-store WAL so its disk footprint stays bounded (ADR 0013). 0 disables.",
    ),
    // --- Exporter & read model ----------------------------------------------
    (
        "NANOBPMN_EXPORTER_QUEUE",
        "Exporter & read model",
        "Exporter queue mode",
        "adaptive",
        "Bounds the read-model exporter backlog with per-shard soft backpressure.",
    ),
    (
        "NANOBPMN_HISTORY_RETENTION",
        "Exporter & read model",
        "History retention mode",
        "off (archive when an archive dir is set)",
        "Read-model history retention (#1781): `off` never deletes history, `archive` archives evicted instances before pruning, `drop` deletes them without an archive (opt-in).",
    ),
    (
        "NANOBPMN_HISTORY_STORE",
        "Exporter & read model",
        "History store",
        "sqlite",
        "The store that searches read (#4595). Only `sqlite`, the embedded one, is built in; any other value stops startup.",
    ),
    (
        "NANOBPMN_HISTORY_SINK_ENDPOINT",
        "Exporter & read model",
        "History sink endpoint",
        "(unset)",
        "Base URL of a nano-exporter with NANO_EXPORTER_HISTORY_DIR, to which each partition's leader sends its history (#4595), authenticated with NANOBPMN_EXPORTER_SECRET. Retention keeps what it has not confirmed. A cluster also needs NANOBPMN_READ_MODEL_REPLICAS=voters. Set it on every node.",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_DIR",
        "Exporter & read model",
        "History archive directory",
        "(unset)",
        "Local or mounted directory that evicted history is archived to (gzip NDJSON segments + manifest). Setting it makes `archive` the default retention mode.",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_TIMEOUT_SECS",
        "Exporter & read model",
        "History archive append timeout (s)",
        "30",
        "Bound on one history archive write (#2304). A write that hangs past it is rolled back (nothing is deleted), eviction pauses until the target responds, and WAL reclamation continues.",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_ENDPOINT",
        "Exporter & read model",
        "History archive endpoint",
        "(unset)",
        "nano-exporter `POST /archive` URL that evicted history is archived to (#2271), authenticated with NANOBPMN_EXPORTER_SECRET. A batch is deleted only once nano-exporter acknowledges it. If an archive directory is also set, the directory wins.",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_S3_BUCKET",
        "Exporter & read model",
        "History archive S3 bucket",
        "(unset)",
        "S3-compatible bucket (S3, R2, B2, MinIO) that evicted history is archived to (#2270), as zstd NDJSON objects under `<prefix>/date=YYYY-MM-DD/processDefinitionId=<id>/`. A batch is deleted only once every object is acknowledged. Credentials: NANOBPMN_HISTORY_ARCHIVE_S3_ACCESS_KEY_ID / _SECRET_ACCESS_KEY / _SESSION_TOKEN (or the AWS_* equivalents). Precedence: archive directory, then bucket, then nano-exporter.",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_S3_ENDPOINT",
        "Exporter & read model",
        "History archive S3 endpoint",
        "https://s3.<region>.amazonaws.com",
        "Endpoint URL of the S3-compatible store (e.g. `http://minio:9000`, an R2 or B2 S3 URL).",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_S3_REGION",
        "Exporter & read model",
        "History archive S3 region",
        "us-east-1 (or AWS_REGION)",
        "SigV4 signing region (R2 uses `auto`).",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_S3_PREFIX",
        "Exporter & read model",
        "History archive S3 key prefix",
        "nanobpm-history",
        "Key prefix inside the bucket.",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_S3_PATH_STYLE",
        "Exporter & read model",
        "History archive S3 path-style URLs",
        "true",
        "`true` for path-style URLs (MinIO and most S3-compatibles), `false` for virtual-hosted style.",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_S3_MAX_ATTEMPTS",
        "Exporter & read model",
        "History archive S3 PUT attempts",
        "5",
        "Attempts per object; transport errors, 429 and 5xx are retried with exponential backoff (200 ms doubling, capped at 5 s).",
    ),
    (
        "NANOBPMN_HISTORY_ARCHIVE_MAX_BODY_BYTES",
        "Exporter & read model",
        "History archive max POST body (bytes)",
        "8388608 (8 MiB)",
        "Largest archive POST sent to nano-exporter. Must not exceed nano-exporter's NANO_EXPORTER_MAX_BODY_BYTES, or every chunk is rejected with 413.",
    ),
    (
        "NANOBPMN_HISTORY_RETENTION_MB",
        "Exporter & read model",
        "History retention budget (MB)",
        "(from free disk)",
        "Explicit read-model disk budget in MB for `archive`/`drop`. Default: min(60% of capacity, read model + free − reserve).",
    ),
    (
        "NANOBPMN_HISTORY_MAX_AGE",
        "Exporter & read model",
        "History age limit",
        "(none)",
        "Removes the history of an instance this long after it ended, e.g. `30d` or `12h`. Needs NANOBPMN_HISTORY_SPLIT=1; has no effect while retention is `off`.",
    ),
    (
        "NANOBPMN_HISTORY_RESERVE_MB",
        "Exporter & read model",
        "History disk reserve (MB)",
        "10% of disk (≥ 2 GiB)",
        "Free-disk floor kept for the journal, snapshots and OS. Below it new process instances are rejected (disk-pressure degradation). 0 disables.",
    ),
    (
        "NANOBPMN_DISK_PRESSURE_SHED",
        "Exporter & read model",
        "Disk-pressure create shedding",
        "on",
        "Reject new process instances while free disk is below the history reserve. `off` only reports the reserve.",
    ),
    (
        "NANOBPMN_READ_DB",
        "Exporter & read model",
        "Read-model database path",
        "(data dir)",
        "Location of the read-model projection store.",
    ),
    // --- Cluster & Raft ------------------------------------------------------
    (
        "NANOBPMN_NODE_ID",
        "Cluster & Raft",
        "Node id",
        "0",
        "This node's identity within the cluster.",
    ),
    (
        "NANOBPMN_NODES",
        "Cluster & Raft",
        "Cluster members",
        "(single-node)",
        "Comma-separated peer addresses forming the cluster.",
    ),
    (
        "NANOBPMN_PARTITIONS",
        "Cluster & Raft",
        "Partition count",
        "1",
        "Number of engine partitions the keyspace is sharded into.",
    ),
    (
        "NANOBPMN_RF",
        "Cluster & Raft",
        "Replication factor",
        "1",
        "How many replicas hold each partition.",
    ),
    (
        "NANOBPMN_RAFT",
        "Cluster & Raft",
        "Raft replication",
        "off",
        "Per-partition Raft replication (experimental).",
    ),
    // --- Paths & runtime -----------------------------------------------------
    (
        "NANOBPMN_DATA_DIR",
        "Paths & runtime",
        "Data directory",
        "./.data",
        "Root directory for the journal, snapshots, read model, and var stores.",
    ),
    (
        "NANOBPMN_WORKSPACE_DIR",
        "Paths & runtime",
        "Workspace directory",
        "(console default)",
        "Where console projects, workers, and installed extensions live.",
    ),
    (
        "NANOBPMN_NODE_BIN",
        "Paths & runtime",
        "Node binary",
        "node (on PATH)",
        "Node.js (>= 22.6) runtime that runs projects and workers. Auto-resolved when unset.",
    ),
];

/// A startup parameter's value as `config/server` reports it (issue #2299):
/// a credential-named parameter is fully masked, any other value has embedded
/// URL credentials redacted.
fn redact_param_value(key: &str, value: &str) -> String {
    use nano_server_runtime::secret_env::{REDACTED, name_looks_secret, redact_value};
    if name_looks_secret(key) {
        REDACTED.to_string()
    } else {
        redact_value(value)
    }
}

/// `GET /console/api/config/server` — SLA mode + the full env-parameter registry.
///
/// `current` is the live, possibly runtime-switched mode (the server passes its
/// `SharedSlaMode` value in); the env var is reported only as the seed source.
pub fn server_config_json(current: SlaMode) -> serde_json::Value {
    let raw = std::env::var("NANOBPMN_SLA_MODE").ok();
    let params: Vec<EnvParam> = PARAMS
        .iter()
        .map(|(key, category, label, default, description)| EnvParam {
            key,
            category,
            label,
            description,
            default,
            value: std::env::var(key)
                .ok()
                .filter(|v| !v.trim().is_empty())
                .map(|v| redact_param_value(key, &v)),
        })
        .collect();

    serde_json::json!({
        "slaMode": {
            "current": current.as_str(),
            "description": current.describe(),
            "source": if raw.is_some() { "NANOBPMN_SLA_MODE" } else { "default" },
            // The SLA mode can be switched live from the console; only the env
            // parameters below are startup-only.
            "switchable": true,
            "options": [
                {
                    "id": SlaMode::Latency.as_str(),
                    "label": "Reject admission",
                    "tagline": "Preserve end-to-end latency",
                    "description": SlaMode::Latency.describe(),
                },
                {
                    "id": SlaMode::Admission.as_str(),
                    "label": "Accept latency",
                    "tagline": "Preserve admission",
                    "description": SlaMode::Admission.describe(),
                },
            ],
        },
        // Read-only: parameters are set on startup via the environment. (The SLA
        // mode above is the exception — it is runtime-switchable.)
        "readOnly": true,
        "params": params,
    })
}

// ---------------------------------------------------------------------------
// IDE config: toolchain dependencies + language-pack config
// ---------------------------------------------------------------------------

const NODE_INSTALL_URL: &str = "https://nodejs.org/en/download";

/// One external toolchain the IDE needs, and whether it is available — the
/// deps-preflight shape the optimization plane uses so missing tools come with guidance.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Dependency {
    id: String,
    name: String,
    purpose: String,
    /// The binary the console will invoke (resolved from env/PATH where set).
    bin: String,
    present: bool,
    version: Option<String>,
    install_url: String,
    /// Actionable hint shown when the tool is missing (empty when present).
    hint: String,
}

/// Probe `<bin> --version`; `Some(first non-empty line)` when it spawned.
/// Presence is "did it spawn", not the exit code (some tools exit non-zero).
fn probe(bin: &str) -> Option<String> {
    let out = Command::new(bin).arg("--version").output().ok()?;
    let stream: &[u8] = if out.stdout.is_empty() {
        &out.stderr
    } else {
        &out.stdout
    };
    let line = String::from_utf8_lossy(stream)
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("")
        .to_string();
    Some(line)
}

/// The Node runtime dependency — the sole JS/TS runtime (ADR 0065 removed Deno).
/// Projects and workers run on Node (>= 22.6). Mirrors the engine's resolution
/// order (`NANOBPMN_NODE_BIN`, PATH, `~/.local/bin/node`).
fn check_node() -> Dependency {
    // Report the binary/version that the runtime **actually selects**
    // (`selected_node`), so `present: true` can never sit beside an older or
    // nonexistent pick. Only when nothing clears the floor do we fall back to a
    // mere presence probe (`find_node`) — then `present` is false but the IDE can
    // still show which Node was found and how old it is.
    let (bin, version) = match super::workers::selected_node() {
        Some((bin, version)) => (
            bin.display().to_string(),
            version
                .map(|v| v.trim().to_string())
                .filter(|s| !s.is_empty()),
        ),
        None => {
            let bin = super::workers::find_node()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "node".to_string());
            let version = probe(&bin).filter(|s| !s.is_empty());
            (bin, version)
        }
    };
    let present = super::workers::usable_node().is_some();
    Dependency {
        id: "node".into(),
        name: "Node.js".into(),
        purpose:
            "The JavaScript/TypeScript runtime. Nano runs projects and workers on Node (>= 22.6)."
                .into(),
        bin,
        present,
        version,
        install_url: NODE_INSTALL_URL.into(),
        hint: if present {
            String::new()
        } else {
            "Node >= 22.6 was not found. Install it (see the link) to run projects and workers."
                .into()
        },
    }
}

/// Toolchain dependency derived from a language pack's `detect` probe (e.g.
/// `cargo` for the Rust pack). Built-in packs with an empty toolchain are
/// reported via [`check_node`] instead.
fn check_pack_toolchain(m: &extensions::ExtManifest) -> Option<Dependency> {
    let bin = m.toolchain.detect.first()?.clone();
    let version = probe(&bin).filter(|s| !s.is_empty());
    let present = extensions::find_program(&bin).is_some();
    let install_url = m
        .toolchain
        .install_url
        .clone()
        .unwrap_or_else(|| "https://www.google.com/search?q=install+".to_string() + &bin);
    let hint = if present {
        String::new()
    } else {
        m.toolchain.install_hint.clone().unwrap_or_else(|| {
            format!(
                "`{bin}` was not found. Install the {} toolchain (see the link) so `{bin}` is on PATH.",
                m.display_name
            )
        })
    };
    Some(Dependency {
        id: format!("toolchain:{}", m.id),
        name: format!("{} toolchain ({bin})", m.display_name),
        purpose: format!("Running and compiling {} projects.", m.display_name),
        bin,
        present,
        version,
        install_url,
        hint,
    })
}

/// A language pack as shown in the IDE config panel.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LangPackConfig {
    id: String,
    display_name: String,
    builtin: bool,
    /// The probe argv (empty for the internal Node path).
    detect: Vec<String>,
    /// Whether the pack's toolchain is usable on this machine.
    available: bool,
    /// Config fields the pack contributes, resolved against the environment.
    config_fields: Vec<ResolvedConfigField>,
}

/// A pack config field with its current value resolved from the environment.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ResolvedConfigField {
    key: String,
    label: String,
    description: Option<String>,
    env: Option<String>,
    default: Option<String>,
    value: Option<String>,
}

/// The prefix a pack config field's `env` must carry for `config/ide` to read
/// and echo its value (issue #2299). A pack manifest is third-party data, so
/// without this it could name any variable (`AWS_SECRET_ACCESS_KEY`, …) and
/// have the server disclose it.
pub const IDE_ENV_PREFIX: &str = "NANOBPMN_";

/// Whether `config/ide` may read env var `name`: it must carry
/// [`IDE_ENV_PREFIX`] and must not look like one of the server's own
/// credentials (e.g. `NANOBPMN_CLUSTER_SECRET`).
///
/// The credential test is the shared classifier
/// ([`nano_server_runtime::secret_env::env_name_is_secret`]), which also
/// refuses anything inside the job secret store's prefix, so a store moved to
/// a neutral prefix (`NANOBPMN_SECRET_ENV_PREFIX=NANOBPMN_APP_`) cannot leak.
pub fn ide_env_readable(name: &str) -> bool {
    use nano_server_runtime::secret_env::{
        SECRET_ENV_PREFIX_ENV, env_name_is_secret, secret_env_prefix,
    };
    // An invalid (empty) store prefix fails closed: no env var is readable.
    let Ok(prefix) = secret_env_prefix(std::env::var(SECRET_ENV_PREFIX_ENV).ok().as_deref()) else {
        return false;
    };
    name.starts_with(IDE_ENV_PREFIX) && !env_name_is_secret(name, &prefix)
}

/// The value an IDE config field may show for env var `env`: `None` unless the
/// name passes `ide_env_readable` and the value is non-blank, and always run
/// through the shared value redactor, so an allowed name (e.g.
/// `NANOBPMN_NODES`) can never leak URL credentials embedded in its value.
fn ide_field_value(env: &str, lookup: impl Fn(&str) -> Option<String>) -> Option<String> {
    if !ide_env_readable(env) {
        return None;
    }
    lookup(env)
        .filter(|v| !v.trim().is_empty())
        .map(|v| nano_server_runtime::secret_env::redact_value(&v))
}

/// `GET /console/api/config/ide` — toolchain dependencies + language packs.
pub fn ide_config_json() -> serde_json::Value {
    let packs = extensions::all_extensions();

    // Missing-dependency guidance: the Node runtime plus each lang pack's
    // toolchain probe. This is the surface that tells a user their Node (or
    // cargo, etc.) is missing and how to install it.
    let mut deps = vec![check_node()];
    for m in &packs {
        if matches!(m.kind, extensions::ExtKind::Lang)
            && let Some(d) = check_pack_toolchain(m)
        {
            deps.push(d);
        }
    }

    let lang_packs: Vec<LangPackConfig> = packs
        .iter()
        .filter(|m| matches!(m.kind, extensions::ExtKind::Lang))
        .map(|m| LangPackConfig {
            id: m.id.clone(),
            display_name: m.display_name.clone(),
            builtin: m.builtin,
            detect: m.toolchain.detect.clone(),
            available: extensions::toolchain_available(m),
            config_fields: m
                .config_fields
                .iter()
                .map(|f| ResolvedConfigField {
                    key: f.key.clone(),
                    label: f.label.clone(),
                    description: f.description.clone(),
                    env: f.env.clone(),
                    default: f.default.clone(),
                    value: f
                        .env
                        .as_deref()
                        .and_then(|e| ide_field_value(e, |n| std::env::var(n).ok())),
                })
                .collect(),
        })
        .collect();

    serde_json::json!({
        "dependencies": deps,
        "langPacks": lang_packs,
    })
}

#[cfg(test)]
mod tests {
    use nano_server_runtime::backpressure::parse_sla_mode;

    use super::*;

    #[test]
    fn ide_field_values_redact_embedded_credentials() {
        let lookup = |_: &str| Some("http://n1:8080, http://admin:hunter2@peer:8080".to_string());
        let got = ide_field_value("NANOBPMN_NODES", lookup);
        assert_eq!(got.as_deref(), Some("http://n1:8080, http://***@peer:8080"));
        let got = ide_field_value("NANOBPMN_NODE_BIN", |_| {
            Some("https://u:pw@host/bin?token=abc".to_string())
        });
        assert_eq!(got.as_deref(), Some("https://***@host/bin?token=***"));
        assert_eq!(
            ide_field_value("NANOBPMN_NODE_BIN", |_| Some("  ".into())),
            None
        );
        assert_eq!(ide_field_value("HOME", |_| Some("/x".into())), None);
    }

    #[test]
    fn ide_env_reads_are_prefix_restricted() {
        assert!(ide_env_readable("NANOBPMN_NODE_BIN"));
        for bad in [
            "HOME",
            "AWS_SECRET_ACCESS_KEY",
            "NODE_OPTIONS",
            "NANOBPMN_CLUSTER_SECRET",
            "NANOBPMN_SECRET_TOKEN",
            "NANOBPMN_WEBHOOK_TOKEN",
            "nanobpmn_node_bin",
        ] {
            assert!(!ide_env_readable(bad), "{bad} must not be readable");
        }
    }

    /// Issue #2299: a job secret store moved to a neutral prefix is still
    /// unreadable through `config/ide`.
    #[test]
    fn ide_env_never_reads_the_secret_store() {
        use nano_server_runtime::secret_env::env_name_is_secret;
        assert!(env_name_is_secret("NANOBPMN_APP_DB", "NANOBPMN_APP_"));
        assert!(!ide_env_readable("NANOBPMN_SECRET_DB"));
    }

    /// Issue #2299: `config/server` never echoes a credential — a
    /// credential-named parameter is masked and URL credentials in any other
    /// value are redacted. Grep the output for the planted secrets.
    #[test]
    fn server_config_values_never_carry_credentials() {
        for (key, value) in [
            (
                "NANOBPMN_NODES",
                "http://admin:hunter2@n1:8080,http://n2:8080",
            ),
            (
                "NANOBPMN_READ_DB",
                "postgres://app:hunter2@db/read?password=hunter2",
            ),
            ("NANOBPMN_CLUSTER_SECRET", "hunter2"),
            ("NANOBPMN_SOME_API_KEY", "hunter2"),
        ] {
            let out = redact_param_value(key, value);
            assert!(!out.contains("hunter2"), "{key}: {out}");
        }
        assert_eq!(redact_param_value("NANOBPMN_RF", "3"), "3");
        assert_eq!(
            redact_param_value("NANOBPMN_NODES", "http://n1:8080,http://n2:8080"),
            "http://n1:8080,http://n2:8080"
        );
    }

    #[test]
    fn server_config_reports_sla_mode_and_params() {
        let v = server_config_json(parse_sla_mode(Some("admission")));
        assert_eq!(v["slaMode"]["current"], "admission");
        assert_eq!(v["slaMode"]["switchable"], true);
        assert_eq!(v["slaMode"]["options"].as_array().unwrap().len(), 2);
        let params = v["params"].as_array().unwrap();
        assert!(params.iter().any(|p| p["key"] == "NANOBPMN_SLA_MODE"));
        assert!(
            params
                .iter()
                .any(|p| p["key"] == "NANOBPMN_VARSTORE_WAL_CHECKPOINT_SECS")
        );
        assert_eq!(v["readOnly"], true);
    }

    #[test]
    fn ide_config_surfaces_node_dependency_with_guidance() {
        let v = ide_config_json();
        let deps = v["dependencies"].as_array().unwrap();
        let node = deps.iter().find(|d| d["id"] == "node").expect("node dep");
        assert!(node["installUrl"].as_str().unwrap().starts_with("https://"));
        // A missing tool always carries an actionable hint; a present one does not.
        assert_eq!(
            node["present"].as_bool().unwrap(),
            node["hint"].as_str().unwrap().is_empty()
        );
    }

    #[test]
    fn ide_config_lists_lang_packs_with_toolchains() {
        // Only Node ships in-box now; Rust/Java are externalised to installed
        // packs, so the built-in listing just needs to surface the Node runtime.
        let v = ide_config_json();
        let packs = v["langPacks"].as_array().unwrap();
        let node = packs.iter().find(|p| p["id"] == "node").expect("node pack");
        assert_eq!(node["builtin"], true);
    }

    #[test]
    fn missing_pack_toolchain_carries_install_url() {
        // A pack's toolchain maps to a Dependency that carries the pack-declared
        // install URL and a hint when the probe binary is absent. Pure unit test
        // of the mapping — no pack is installed.
        let m: extensions::ExtManifest = serde_json::from_str(
            r#"{"id":"widget","kind":"lang","displayName":"Widget",
                 "toolchain":{"detect":["widgetc","--version"],
                   "installUrl":"https://example.com/install",
                   "installHint":"`widgetc` was not found."}}"#,
        )
        .unwrap();
        let dep = check_pack_toolchain(&m).unwrap();
        assert_eq!(dep.install_url, "https://example.com/install");
        assert!(!dep.present, "widgetc is not a real binary on the machine");
        assert_eq!(dep.hint, "`widgetc` was not found.");
    }
}
