//! The cross-release event replay comparison (ADR 0074 section 1, #4334).
//! See `examples/event_replay_check.rs` for the inputs and the property.
//!
//! Kept as a library module so `tests/event_replay_check.rs` runs the same
//! code in process (its green and red halves) without the previous release.

use std::collections::BTreeSet;

use nanobpmn_engine_core::{Engine, EngineSnapshot, Event, Replay, State};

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

/// One corpus entry's recorded events, decoded by this build, and the
/// previous release's live state right after it.
struct Recorded {
    i: u64,
    events: Vec<Event>,
    /// The `state` checkpoint the previous release wrote after this entry.
    state: Option<serde_json::Value>,
}

/// Reads the runner records. Every entry (applied or rejected) must carry a
/// `state` checkpoint (the runner's `--state-every 1`): the check compares
/// after EVERY entry, so a later event (a deletion, an expiry) cannot erase a
/// wrongly applied effect before it is compared. Records without a checkpoint
/// after each entry are refused, never compared only at the end.
fn read_records(bytes: &[u8]) -> Result<Vec<Recorded>, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("records: {e}"))?;
    let mut out: Vec<Recorded> = Vec::new();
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
        let i = v
            .get("i")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| format!("records line {}: no index", n + 1))?;
        if let Some(state) = v.get("state") {
            match out.last_mut() {
                Some(r) if r.i == i && r.state.is_none() => r.state = Some(state.clone()),
                _ => {
                    return Err(format!(
                        "records line {}: state checkpoint {i} follows no entry {i}",
                        n + 1
                    ));
                }
            }
            continue;
        }
        let mut decoded = Vec::new();
        if let Some(events) = v.get("events").and_then(|e| e.as_array()) {
            for e in events {
                // Same decoder as the server's journal reader: an unknown
                // variant is a typed rejection, never a silent skip (#1065).
                let event =
                    nanobpmn_engine_core::decode_event_json(&e.to_string()).map_err(|err| {
                        format!("entry {i}: this build cannot decode an event: {err}")
                    })?;
                decoded.push(event);
            }
        } else if v.get("err").is_none() {
            return Err(format!(
                "records line {}: neither events, err nor state",
                n + 1
            ));
        }
        out.push(Recorded {
            i,
            events: decoded,
            state: None,
        });
    }
    if let Some(r) = out.iter().find(|r| r.state.is_none()) {
        return Err(format!(
            "records lack a state checkpoint after entry {} (run the previous release \
             with --state-every 1, so every intermediate state is compared)",
            r.i
        ));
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

/// The snapshot projection omits the in-memory indexes (`serde(skip)`
/// fields such as `armed_timers_by_due`), so equal projections can hide a
/// wrongly maintained index. Every replayed engine's whole `State`, indexes
/// included, must therefore equal the `State` rebuilt from its own snapshot
/// (the restore path rebuilds every index from the persisted state). Compares
/// whole states, so a new index is covered without being listed here.
pub fn check_indexes(name: &str, replayed: &State, rebuilt: &State) -> Result<(), String> {
    if replayed == rebuilt {
        return Ok(());
    }
    let a = format!("{replayed:#?}");
    let b = format!("{rebuilt:#?}");
    let (al, bl): (Vec<&str>, Vec<&str>) = (a.lines().collect(), b.lines().collect());
    let at = al
        .iter()
        .zip(&bl)
        .position(|(x, y)| x != y)
        .unwrap_or(al.len().min(bl.len()));
    // The enclosing field: the nearest less-indented line above the change.
    let indent = |l: &str| l.len() - l.trim_start().len();
    let here = al.get(at).or(bl.get(at)).copied().unwrap_or("");
    let field = al[..at.min(al.len())]
        .iter()
        .rev()
        .find(|l| indent(l) <= 4 && indent(l) < indent(here).max(1))
        .map_or("?", |l| l.trim());
    Err(format!(
        "{name}: this build's in-memory indexes after replay differ from the ones rebuilt \
         from the replayed state (an event's index maintenance changed), near `{field}`:\n  \
         replayed: {}\n  rebuilt:  {}",
        al.get(at).map_or("<end>", |l| l.trim()),
        bl.get(at).map_or("<end>", |l| l.trim()),
    ))
}

fn indexes(name: &str, engine: &Engine) -> Result<(), String> {
    let rebuilt = Engine::from_snapshot(engine.snapshot());
    check_indexes(name, engine.state(), rebuilt.state())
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

    // Every comparison point: the previous release's state after each entry,
    // decoded and re-encoded by this build like the live snapshot.
    let mut checkpoints = Vec::with_capacity(records.len());
    for r in &records {
        let state = r.state.clone().ok_or("missing checkpoint")?;
        let snap: EngineSnapshot = serde_json::from_value(state)
            .map_err(|e| format!("checkpoint {}: this build cannot decode it: {e}", r.i))?;
        checkpoints.push(projection(&Engine::from_snapshot(snap))?);
    }
    match checkpoints.last() {
        Some(last) => compare("previous release's last checkpoint", last, &live)?,
        None => return Err("records hold no corpus entries".into()),
    }

    // 1. Snapshot + tail: the standby path, compared after every tail entry.
    let mut standby = Engine::from_snapshot(decode_snapshot(&input.base, "base snapshot")?);
    let mut tail_len = 0usize;
    for (r, at) in records.iter().zip(&checkpoints) {
        if r.i < input.base_at {
            continue;
        }
        tail_len += r.events.len();
        standby.apply_replayed_events(r.events.iter().cloned());
        let name = format!("snapshot + tail, after entry {}", r.i);
        compare(&name, &projection(&standby)?, at)?;
        indexes(&name, &standby)?;
    }

    // 2. Full replay from empty: the no-snapshot recovery path, compared
    // after every entry. `Replay` is the accumulator `Engine::replay` runs,
    // advanced once per entry instead of re-applying each prefix.
    let mut full = Replay::new(0);
    for (r, at) in records.iter().zip(&checkpoints) {
        for e in &r.events {
            full.push(e);
        }
        let name = format!("full replay, after entry {}", r.i);
        let engine = full.engine();
        compare(&name, &projection(&engine)?, at)?;
        indexes(&name, &engine)?;
    }

    Ok(format!(
        "event_replay_check: {total} events ({} kinds) applied; snapshot@{} + {tail_len}-event tail \
         and full replay both equal the previous release's state after every entry",
        kinds.len(),
        input.base_at
    ))
}
