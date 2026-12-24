//! The cross-release event replay comparison (ADR 0074 section 1, #4334).
//! See `examples/event_replay_check.rs` for the inputs and the property.
//!
//! Kept as a library module so `tests/event_replay_check.rs` runs the same
//! code in process (its green and red halves) without the previous release.

use std::collections::BTreeSet;

use nanobpmn_engine_core::{Engine, EngineSnapshot, Event};

/// Event kinds the standby must carry (ADR 0074 section 2 and issue #4334),
/// by area. The check fails if the applied events contain none of an area's
/// kinds, so the corpus cannot stop exercising an area silently.
pub const REQUIRED_KINDS: &[(&str, &[&str])] = &[
    ("leased jobs", &["JobActivated", "JobLockExpired"]),
    ("timers", &["TimerCreated", "TimerTriggered"]),
    ("user tasks", &["UserTaskCreated", "UserTaskCompleted"]),
    ("messages", &["MessagePublished", "MessageCorrelated"]),
    ("incidents", &["IncidentRaised", "IncidentResolved"]),
    ("decisions", &["DecisionDeployed", "DecisionEvaluated"]),
    (
        "multi-instance",
        &["MultiInstanceActivated", "MultiInstanceChildCompleted"],
    ),
    ("identity", &["IdentityChanged"]),
    (
        "cluster variables",
        &["ClusterVariableCreated", "ClusterVariableUpdated"],
    ),
];

/// The previous release's outputs.
pub struct Input {
    /// Runner records (JSON lines): `{"i":N,"events":[…]}` per entry.
    pub records: Vec<u8>,
    /// Snapshot after entries `[0, base_at)`.
    pub base: Vec<u8>,
    pub base_at: u64,
    /// Snapshot after the whole corpus.
    pub live: Vec<u8>,
}

/// One corpus entry's recorded events, decoded by this build.
struct Recorded {
    i: u64,
    events: Vec<Event>,
}

fn read_records(bytes: &[u8]) -> Result<Vec<Recorded>, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("records: {e}"))?;
    let mut out = Vec::new();
    for (n, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let v: serde_json::Value =
            serde_json::from_str(line).map_err(|e| format!("records line {}: {e}", n + 1))?;
        if v.get("undecodable").is_some() {
            return Err(format!(
                "records line {}: the previous release could not decode its own corpus entry",
                n + 1
            ));
        }
        let Some(events) = v.get("events").and_then(|e| e.as_array()) else {
            // `err` (a rejection emits no events) or a `state` checkpoint.
            continue;
        };
        let i = v
            .get("i")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| format!("records line {}: no index", n + 1))?;
        let mut decoded = Vec::with_capacity(events.len());
        for e in events {
            // Same decoder as the server's journal reader: an unknown
            // variant is a typed rejection, never a silent skip (#1065).
            let event = nanobpmn_engine_core::decode_event_json(&e.to_string())
                .map_err(|err| format!("entry {i}: this build cannot decode an event: {err}"))?;
            decoded.push(event);
        }
        out.push(Recorded { i, events: decoded });
    }
    Ok(out)
}

fn decode_snapshot(bytes: &[u8], what: &str) -> Result<EngineSnapshot, String> {
    serde_json::from_slice(bytes).map_err(|e| format!("{what}: this build cannot decode it: {e}"))
}

/// This build's canonical encoding of an engine, with `now` masked, and the
/// key allocator high-water split out (compared by [`compare`] as `>=`).
fn projection(engine: &Engine) -> Result<(serde_json::Value, u64), String> {
    let mut v = serde_json::to_value(engine.snapshot()).map_err(|e| e.to_string())?;
    let mut next_local = 0;
    if let Some(o) = v.as_object_mut() {
        o.remove("now");
        next_local = o
            .remove("next_local")
            .and_then(|n| n.as_u64())
            .ok_or("snapshot has no next_local")?;
    }
    Ok((v, next_local))
}

/// The first `limit` JSON paths where `a` and `b` differ.
pub fn diff_paths(
    a: &serde_json::Value,
    b: &serde_json::Value,
    path: &str,
    out: &mut Vec<String>,
    limit: usize,
) {
    use serde_json::Value as J;
    if out.len() >= limit || a == b {
        return;
    }
    match (a, b) {
        (J::Object(x), J::Object(y)) => {
            let keys: BTreeSet<&String> = x.keys().chain(y.keys()).collect();
            for k in keys {
                let null = J::Null;
                diff_paths(
                    x.get(k).unwrap_or(&null),
                    y.get(k).unwrap_or(&null),
                    &format!("{path}.{k}"),
                    out,
                    limit,
                );
            }
        }
        (J::Array(x), J::Array(y)) if x.len() == y.len() => {
            for (n, (p, q)) in x.iter().zip(y).enumerate() {
                diff_paths(p, q, &format!("{path}[{n}]"), out, limit);
            }
        }
        _ => {
            let show = |v: &J| {
                let s = v.to_string();
                if s.len() > 160 {
                    format!("{}…", &s[..s.floor_char_boundary(160)])
                } else {
                    s
                }
            };
            out.push(format!("{path}: replayed {} != live {}", show(a), show(b)));
        }
    }
}

/// Compares a rebuilt engine with the live one. State must be equal. The key
/// allocator must not be BELOW the live one (that would re-mint a live key);
/// it may be above it: replay advances past every key an event names, and a
/// few events name a caller-supplied key the live engine never minted (the
/// cold-orphan quarantine incident names the orphan's instance key). A gap in
/// the key space is harmless; a reused key is not.
fn compare(
    name: &str,
    (got, got_next): &(serde_json::Value, u64),
    (live, live_next): &(serde_json::Value, u64),
) -> Result<(), String> {
    let mut diffs = Vec::new();
    if got_next < live_next {
        diffs.push(format!(
            "$.next_local: replayed {got_next} < live {live_next} (would re-mint a live key)"
        ));
    }
    diff_paths(got, live, "$", &mut diffs, 20);
    if diffs.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{name}: this build's state after applying the previous release's events \
             differs from the previous release's live state (an event's meaning changed):\n  {}",
            diffs.join("\n  ")
        ))
    }
}

fn kind(event: &Event) -> Result<String, String> {
    let v = serde_json::to_value(event).map_err(|e| e.to_string())?;
    match v {
        serde_json::Value::String(s) => Ok(s),
        serde_json::Value::Object(o) => o
            .keys()
            .next()
            .cloned()
            .ok_or_else(|| "empty event".to_string()),
        other => Err(format!("unexpected event encoding {other}")),
    }
}

/// Runs the check. `Ok` carries a one-line report.
pub fn run(input: &Input) -> Result<String, String> {
    let records = read_records(&input.records)?;
    let live = Engine::from_snapshot(decode_snapshot(&input.live, "live snapshot")?);
    let live = projection(&live)?;

    let mut kinds = BTreeSet::new();
    let mut total = 0usize;
    for r in &records {
        for e in &r.events {
            kinds.insert(kind(e)?);
            total += 1;
        }
    }
    let missing: Vec<&str> = REQUIRED_KINDS
        .iter()
        .filter(|(_, ks)| !ks.iter().all(|k| kinds.contains(*k)))
        .map(|(area, _)| *area)
        .collect();
    if !missing.is_empty() {
        return Err(format!(
            "the corpus no longer exercises: {} (required kinds: {REQUIRED_KINDS:?})",
            missing.join(", ")
        ));
    }

    // 1. Snapshot + tail: the standby path.
    let mut standby = Engine::from_snapshot(decode_snapshot(&input.base, "base snapshot")?);
    let tail: Vec<Event> = records
        .iter()
        .filter(|r| r.i >= input.base_at)
        .flat_map(|r| r.events.iter().cloned())
        .collect();
    let tail_len = tail.len();
    standby.apply_replayed_events(tail);
    compare("snapshot + tail", &projection(&standby)?, &live)?;

    // 2. Full replay from empty: the no-snapshot recovery path.
    let full = Engine::replay(records.iter().flat_map(|r| r.events.iter().cloned()));
    compare("full replay", &projection(&full)?, &live)?;

    Ok(format!(
        "event_replay_check: {total} events ({} kinds) applied; snapshot@{} + {tail_len}-event tail \
         and full replay both equal the previous release's live state",
        kinds.len(),
        input.base_at
    ))
}
