//! Fused history view (#1783): the console's instance list and detail read
//! archived (evicted) history alongside the hot read model.
//!
//! * **Get by key** falls back to the archive when the hot read model misses
//!   ([`super::instance_detail`] → [`archived_instance_detail`]); the instance
//!   carries `archived: {segment, archivedAt}`.
//! * **List** with `include=archive` ([`instances_with_archive`]) merges hot
//!   and cold rows newest first, de-duplicated by key with the hot row winning,
//!   and attaches an [`ArchiveCompletenessDto`] saying which partitions and
//!   archive-time ranges were scanned and whether the read was truncated.
//!
//! Cold reads run on a blocking thread under a [`ColdBudget`] (segments,
//! bytes, records, time), plus an outer timeout, so a slow or wedged archive
//! can never stall a request handler or the engine. Hot-only requests never
//! touch the archive.

use std::ops::ControlFlow;

use nano_server_storage::history_cold::{
    self, ArchivedAt, ColdArchive, ColdBudget, ColdSource, Coverage, Truncation,
};
use nano_server_storage::readstore::ProcessInstanceRow;
use serde::Serialize;

use super::{
    ConsoleServer, ElementInstancesDto, IncidentDto, InstanceDetailDto, InstanceDto, InstancePage,
    MAX_ELEMENT_INSTANCES, VariableDto, build_element_instances,
};

/// Renders epoch milliseconds as an ISO-8601 datetime. An out-of-range value
/// falls back to the epoch (checked conversion, never a wrapped `as` cast).
pub(crate) fn ms_to_rfc3339(ms: u64) -> String {
    i64::try_from(ms)
        .ok()
        .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis)
        .unwrap_or_default()
        .to_rfc3339()
}

/// Where an archived instance was read from.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArchiveLocationDto {
    segment: String,
    archived_at: String,
}

impl From<&ArchivedAt> for ArchiveLocationDto {
    fn from(a: &ArchivedAt) -> Self {
        Self {
            segment: a.segment.clone(),
            archived_at: ms_to_rfc3339(a.archived_at_ms),
        }
    }
}

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ArchivePartitionDto {
    partition: u64,
    segments_total: u64,
    segments_scanned: u64,
    from: Option<String>,
    to: Option<String>,
}

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
struct ArchiveUnavailableDto {
    file: String,
    reason: String,
}

/// The completeness notice of a query that included the archive.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArchiveCompletenessDto {
    complete: bool,
    available: bool,
    reason: Option<String>,
    truncated: bool,
    truncated_by: Option<String>,
    partitions: Vec<ArchivePartitionDto>,
    unavailable: Vec<ArchiveUnavailableDto>,
    corrupt_records: u64,
    /// When the archive only starts recording at a known point (an exporter
    /// archive dir created after history was already being written), the
    /// start of that coverage; anything archived earlier is missing, so the
    /// notice is never `complete` while this is set.
    coverage_starts_at: Option<String>,
}

impl ArchiveCompletenessDto {
    /// No archive could be read at all.
    fn not_available(reason: String) -> Self {
        Self {
            complete: false,
            available: false,
            reason: Some(reason),
            truncated: false,
            truncated_by: None,
            partitions: Vec::new(),
            unavailable: Vec::new(),
            corrupt_records: 0,
            coverage_starts_at: None,
        }
    }

    fn from_coverage(c: &Coverage) -> Self {
        Self {
            // Same rule as the point lookup: a coverage start means earlier
            // history may be absent, so the result is not definitive.
            complete: c.definitive_miss(),
            coverage_starts_at: c.coverage_starts_at_ms.map(ms_to_rfc3339),
            // An archive that could not be opened or listed at all is not
            // available (a partially readable one is, with gaps listed).
            available: c.archive_unreadable.is_none(),
            reason: c.archive_unreadable.clone(),
            truncated: c.truncated.is_some(),
            truncated_by: c.truncated.map(|t| t.as_str().to_string()),
            partitions: c
                .partitions
                .iter()
                .map(|p| ArchivePartitionDto {
                    partition: p.partition,
                    segments_total: u64::try_from(p.segments_total).unwrap_or(u64::MAX),
                    segments_scanned: u64::try_from(p.segments_scanned).unwrap_or(u64::MAX),
                    from: p.from_ms.map(ms_to_rfc3339),
                    to: p.to_ms.map(ms_to_rfc3339),
                })
                .collect(),
            unavailable: c
                .unavailable
                .iter()
                .map(|u| ArchiveUnavailableDto {
                    file: u.file.clone(),
                    reason: u.reason.clone(),
                })
                .collect(),
            corrupt_records: c.corrupt_records,
        }
    }
}

/// Grace on top of the budget's own timeout before the request gives up on
/// the blocking cold read (which stops itself at the budget's deadline).
const COLD_READ_GRACE: std::time::Duration = std::time::Duration::from_secs(2);

/// Cold reads allowed in flight on this node at once, unless
/// `NANOBPMN_HISTORY_COLD_READS_MAX` overrides it.
pub const DEFAULT_MAX_COLD_READS: usize = 4;

/// Upper bound for `NANOBPMN_HISTORY_COLD_READS_MAX`: well under Tokio's
/// default blocking-pool size (512), so admitted archive reads can never
/// saturate the pool that the rest of the server shares.
pub const MAX_COLD_READS_CEILING: usize = 64;

/// Parses `NANOBPMN_HISTORY_COLD_READS_MAX`. Unset, blank, unparsable or `0`
/// falls back to [`DEFAULT_MAX_COLD_READS`]; larger values are clamped to
/// [`MAX_COLD_READS_CEILING`]. Pure.
pub fn parse_max_cold_reads(v: Option<&str>) -> usize {
    match v.map(str::trim).and_then(|s| s.parse::<usize>().ok()) {
        Some(0) | None => DEFAULT_MAX_COLD_READS,
        Some(n) => n.min(MAX_COLD_READS_CEILING),
    }
}

/// Sets the node-wide cold-read admission limit (called once at startup
/// from `NANOBPMN_HISTORY_COLD_READS_MAX`). Reads already admitted keep
/// their slots; the new limit applies to the next admission.
pub fn set_max_cold_reads(max: usize) {
    COLD_READS.set_max(max);
}

/// Admission for cold reads. A slot is held by the blocking task itself and
/// released only when that task actually returns — not when the request gives
/// up waiting — so reads stalled on a wedged filesystem keep their slots and
/// further reads are rejected instead of piling up on Tokio's shared blocking
/// pool.
pub(crate) struct ColdAdmission {
    in_flight: std::sync::atomic::AtomicUsize,
    max: std::sync::atomic::AtomicUsize,
}

impl ColdAdmission {
    pub(crate) const fn new(max: usize) -> Self {
        Self {
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            max: std::sync::atomic::AtomicUsize::new(max),
        }
    }

    fn set_max(&self, max: usize) {
        self.max.store(max, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    fn in_flight(&self) -> usize {
        self.in_flight.load(std::sync::atomic::Ordering::Acquire)
    }

    fn try_acquire(&'static self) -> Option<ColdSlot> {
        use std::sync::atomic::Ordering;
        let max = self.max.load(Ordering::Acquire);
        let mut n = self.in_flight.load(Ordering::Acquire);
        loop {
            if n >= max {
                return None;
            }
            match self.in_flight.compare_exchange_weak(
                n,
                n + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(ColdSlot(self)),
                Err(now) => n = now,
            }
        }
    }
}

/// One admitted cold read; released on drop.
struct ColdSlot(&'static ColdAdmission);

impl Drop for ColdSlot {
    fn drop(&mut self) {
        self.0
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

static COLD_READS: ColdAdmission = ColdAdmission::new(DEFAULT_MAX_COLD_READS);

/// The notice served for `include=archive` while cold reads are switched off.
pub(crate) const COLD_READS_DISABLED: &str = "archive reads are disabled (experimental: deletion \
     coverage incomplete); set NANOBPMN_HISTORY_COLD_READS=1 to enable them";

/// Why a cold read produced no result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColdFailure {
    /// The admission limit's worth of reads are still running; this one was not started.
    Busy,
    /// The outer timeout fired (or the task failed).
    TimedOut,
}

impl ColdFailure {
    fn coverage(self) -> Coverage {
        Coverage {
            truncated: Some(match self {
                ColdFailure::Busy => Truncation::Busy,
                ColdFailure::TimedOut => Truncation::Timeout,
            }),
            ..Coverage::default()
        }
    }
}

/// Runs a cold read on the blocking pool under an outer timeout and the
/// node-wide [`ColdAdmission`]. A failure is reported as such by the caller,
/// never as an empty archive.
async fn run_cold<T: Send + 'static>(
    budget: ColdBudget,
    read: impl FnOnce(&ColdBudget) -> T + Send + 'static,
) -> Result<T, ColdFailure> {
    run_cold_in(&COLD_READS, budget, read).await
}

async fn run_cold_in<T: Send + 'static>(
    admission: &'static ColdAdmission,
    budget: ColdBudget,
    read: impl FnOnce(&ColdBudget) -> T + Send + 'static,
) -> Result<T, ColdFailure> {
    let slot = admission.try_acquire().ok_or(ColdFailure::Busy)?;
    let task = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        read(&budget)
    });
    match tokio::time::timeout(budget.timeout.saturating_add(COLD_READ_GRACE), task).await {
        Ok(Ok(v)) => Ok(v),
        _ => Err(ColdFailure::TimedOut),
    }
}

/// An archive lookup that could not decide whether the key exists: a needed
/// segment or manifest was unavailable, or a budget stopped the read. Served
/// as 503, never as 404 (#1783).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveLookupIncomplete(pub String);

/// Whether this node can tell what partition `p`'s archive holds: it has the
/// deletion tombstones (#2717), and the segments are where it reads them
/// ([`ConsoleServer::archive_partitions`]).
fn owns_archive(
    store: &nano_server_storage::readstore::ReadModel,
    readable: Option<&std::collections::BTreeSet<u64>>,
    p: u64,
) -> bool {
    store.owns_partition(p) && readable.is_none_or(|r| r.contains(&p))
}

/// Reports in `coverage` every partition of `partitions` that `store` covers
/// and whose archive this node cannot read (#4808). The archive itself does
/// not tell: a directory without another owner's files just lists none.
fn mark_unreadable(
    store: &nano_server_storage::readstore::ReadModel,
    readable: Option<&std::collections::BTreeSet<u64>>,
    partitions: impl IntoIterator<Item = u64>,
    coverage: &mut Coverage,
) {
    for p in partitions {
        if store.owns_partition(p) && !owns_archive(store, readable, p) {
            coverage.mark_not_owned(p);
        }
    }
}

/// Get-by-key fallback: `key` is not in the hot read model, so look it up in
/// the archive. `Ok(None)` (404) when there is no archive or a complete read
/// shows it does not hold the key; `Err` (503) when the read was incomplete,
/// so a miss is not definitive.
pub(crate) async fn archived_instance_detail(
    server: &dyn ConsoleServer,
    key: u64,
) -> Result<Option<InstanceDetailDto>, ArchiveLookupIncomplete> {
    let Some(archive) = lookup_archive(server.history_cold())? else {
        return Ok(None);
    };
    // A tombstoned key is authoritatively deleted (404) whatever the archive
    // holds, so decide it before a cold read that may be unavailable (503).
    // An unowned partition (`None`) is decided after the read (#2717).
    if server
        .store()
        .try_is_instance_history_deleted(key)
        .map_err(|e| {
            ArchiveLookupIncomplete(format!(
                "deletion tombstone lookup for instance {key} failed: {e}"
            ))
        })?
        == Some(true)
    {
        return Ok(None);
    }
    let store = server.store().clone();
    let readable = server.archive_partitions();
    // Decoding the archived child rows (per-row binding) runs on the admitted
    // blocking task under the read's deadline too, not on the async worker
    // after it (#2734).
    let (found, coverage) = run_cold(ColdBudget::default(), move |b| {
        let owned = |p| owns_archive(&store, readable.as_ref(), p);
        let (found, mut coverage) = history_cold::find_instance_in(&archive, &owned, key, b);
        let partition = nanobpmn_engine_core::partition_of(key);
        mark_unreadable(&store, readable.as_ref(), [partition], &mut coverage);
        store.record_instance_history_deletion_boundaries(&coverage.manifest_entries);
        (
            found.map(|(rec, at)| (decode_archived(key, &rec, &at), at)),
            coverage,
        )
    })
    .await
    .unwrap_or_else(|f| (None, f.coverage()));
    if !coverage.complete() {
        tracing::warn!(key, ?coverage, "archive lookup incomplete");
    }
    let Some((decoded, at)) = lookup_verdict(found, &coverage)? else {
        return Ok(None);
    };
    // The archive is append-only: explicitly deleted history (#1948) stays in
    // its segments, so the read model's deletion tombstone decides (#1783).
    if instance_history_deleted(server.store(), key, &at).map_err(ArchiveLookupIncomplete)? {
        return Ok(None);
    }
    let (row, variables, incidents, element_instances) = decoded?;
    let mut instance = InstanceDto::from(&row);
    instance.archived = Some(ArchiveLocationDto::from(&at));
    Ok(Some(InstanceDetailDto {
        instance,
        variables,
        // An archived instance is terminal: no live jobs or token positions.
        jobs: Vec::new(),
        incidents,
        active_elements: Vec::new(),
        called_instances: Vec::new(),
        element_instances,
    }))
}

/// An archived record decoded for the detail view: its instance row,
/// variables, incidents and element instances. Runs inside the admitted cold
/// read. Element instances only label variable scopes, so rows that do not
/// decode leave them out (`None`) instead of failing the lookup.
type DecodedArchived = (
    ProcessInstanceRow,
    Vec<VariableDto>,
    Vec<IncidentDto>,
    Option<ElementInstancesDto>,
);

fn decode_archived(
    key: u64,
    rec: &nanobpmn_read_model::ArchivedInstance,
    at: &ArchivedAt,
) -> Result<DecodedArchived, ArchiveLookupIncomplete> {
    let Some(row) = rec.process_instance_row() else {
        return Err(ArchiveLookupIncomplete(format!(
            "archived record for instance {key} in {} has no readable process instance row",
            at.segment
        )));
    };
    let undecodable = |e: nanobpmn_read_model::UndecodableRows| {
        ArchiveLookupIncomplete(format!(
            "archived record for instance {key} in {} has {} unreadable {} row(s)",
            at.segment, e.skipped, e.table
        ))
    };
    let variables: Vec<VariableDto> = rec
        .variable_rows()
        .map_err(undecodable)?
        .into_iter()
        .map(|v| VariableDto {
            name: v.name,
            value: v.value,
            scope_key: v.scope_key.to_string(),
        })
        .collect();
    let incidents = rec
        .incident_rows()
        .map_err(undecodable)?
        .into_iter()
        .map(|i| IncidentDto::from(&i))
        .collect();
    // A record without the table predates it or never had runs; either way
    // there is no map to offer, which is not the same as "no element ran".
    let element_instances = match rec.element_instance_rows() {
        Ok(rows) if rows.is_empty() => None,
        Ok(rows) => Some(build_element_instances(
            rows,
            &variables,
            MAX_ELEMENT_INSTANCES,
        )),
        Err(e) => {
            tracing::warn!(
                key,
                skipped = e.skipped,
                "archived element instances unreadable"
            );
            None
        }
    };
    Ok((row, variables, incidents, element_instances))
}

/// Whether the archived record of `key`, archived `at`, is explicitly
/// deleted history (#1783). Every cold read path goes through this
/// one check, so deleted history cannot reappear from the append-only archive
/// on any of them. `Err` when it cannot be decided: the tombstone lookup
/// failed, or the record predates the store's deletion coverage (archived
/// before a v31->v32 upgrade, whose earlier deletions left no tombstone,
/// #2715; decided by the record's manifest position, #3046) — callers report
/// such a record as unavailable, never serve it.
fn instance_history_deleted(
    store: &nano_server_storage::readstore::ReadModel,
    key: u64,
    at: &ArchivedAt,
) -> Result<bool, String> {
    match store.try_is_instance_history_deleted(key) {
        Ok(Some(true)) => return Ok(true),
        Ok(Some(false)) => {}
        // Another node owns the key's partition: its tombstone is not here,
        // so "not deleted" cannot be claimed (#2717).
        Ok(None) => {
            return Err(format!(
                "instance {key}'s partition is not owned by this node; its deletion state is unknown"
            ));
        }
        Err(e) => {
            return Err(format!(
                "deletion tombstone lookup for instance {key} failed: {e}"
            ));
        }
    }
    let covered = store
        .try_instance_history_deletion_covers(key, at.archived_seq)
        .map_err(|e| format!("deletion coverage lookup for instance {key} failed: {e}"))?;
    if !covered {
        return Err(format!(
            "instance {key} was archived before this read model recorded deletions \
             (a v31->v32 upgrade); whether its history was deleted cannot be verified"
        ));
    }
    Ok(false)
}

/// Where a get-by-key fallback reads: `Ok(None)` when no archive is
/// configured (a definitive 404); `Err` when an archive exists but this node
/// cannot read it — a hot miss then says nothing about the archive. Pure.
fn lookup_archive(source: ColdSource) -> Result<Option<ColdArchive>, ArchiveLookupIncomplete> {
    match source {
        // Disabled: hot-only, exactly as with no archive (#1783).
        ColdSource::Off | ColdSource::Disabled => Ok(None),
        ColdSource::Unreadable(reason) => Err(ArchiveLookupIncomplete(reason)),
        readable @ (ColdSource::Dir(_) | ColdSource::Exporter(_)) => Ok(readable.archive()),
    }
}

/// A point lookup's answer is authoritative only on complete coverage — a
/// hit as much as a miss: with a newer segment unread or a budget stop inside
/// a segment, the copy found may be stale. Pure.
fn lookup_verdict<T>(
    found: Option<T>,
    coverage: &Coverage,
) -> Result<Option<T>, ArchiveLookupIncomplete> {
    if !coverage.complete() {
        return Err(ArchiveLookupIncomplete(incomplete_reason(coverage)));
    }
    match (found, coverage.coverage_starts_at_ms) {
        // The archive covers only records from `from` on (#2678): a miss
        // may be an instance archived earlier, held only downstream.
        (None, Some(from)) if !coverage.definitive_miss() => Err(ArchiveLookupIncomplete(format!(
            "the readable history archive covers only records archived from {from} (unix ms); \
             the instance may have been archived before that, outside it"
        ))),
        (found, _) => Ok(found),
    }
}

/// Deferred cold rows (hot-held at scan time) that rejoin the cold side
/// because the hot side no longer holds them. A row pruned after the scan's
/// check is in the cold scan's deferred set; whether the hot fetch's snapshot
/// (window *and* total) still counted it is decided from the window alone:
/// a key inside the window's key range, newer than a window that starts at
/// the top, or older than a window that reached the end was not in the
/// snapshot, so it rejoins. Otherwise the fetch may have counted it before the
/// prune — it is left out and counted as `ambiguous`, so the caller reports
/// the page as possibly off rather than double-count it. `window` is the hot
/// rows' keys newest first, from `hot_start`, asked for `requested` rows.
/// Pure.
fn rejoin_pruned<T>(
    deferred: Vec<(ProcessInstanceRow, T)>,
    hot_holds: impl Fn(u64) -> bool,
    window: &[u64],
    hot_start: usize,
    requested: usize,
) -> (Vec<(ProcessInstanceRow, T)>, usize) {
    let at_top = hot_start == 0;
    let at_end = window.len() < requested;
    let mut back = Vec::new();
    let mut ambiguous = 0usize;
    for (r, t) in deferred {
        if window.contains(&r.key) || hot_holds(r.key) {
            continue;
        }
        let decided = match (window.first(), window.last()) {
            (Some(&max), Some(&min)) => {
                (min <= r.key && r.key <= max) || (r.key > max && at_top) || (r.key < min && at_end)
            }
            _ => at_top,
        };
        if decided {
            back.push((r, t));
        } else {
            ambiguous += 1;
        }
    }
    (back, ambiguous)
}

/// One line for a 503 body: why an archive lookup could not decide.
fn incomplete_reason(c: &Coverage) -> String {
    let mut parts = Vec::new();
    if let Some(t) = c.truncated {
        parts.push(format!("archive read stopped by its {} budget", t.as_str()));
    }
    for u in c.unavailable.iter().take(3) {
        parts.push(format!("{} unavailable: {}", u.file, u.reason));
    }
    if c.corrupt_records > 0 {
        parts.push(format!("{} corrupt archive record(s)", c.corrupt_records));
    }
    format!(
        "the history archive could not be fully read, so the instance may exist: {}",
        parts.join("; ")
    )
}

/// Whether an archived row passes the console list filter. `state` is the
/// already-validated console state name (what [`InstanceDto`] shows), so the
/// cold side filters on exactly what the user sees.
fn cold_row_matches(
    row: &ProcessInstanceRow,
    state: Option<&str>,
    has_incident: Option<bool>,
) -> bool {
    if let Some(want) = has_incident
        && row.has_incident != want
    {
        return false;
    }
    match state {
        Some(s) => InstanceDto::from(row).state == s,
        None => true,
    }
}

/// The hot rows a merged page can need, as `(start, len)` of the hot side's
/// newest-first order. A hot row at hot index `i` sits at merged position
/// `i + (cold rows newer than it)`, so it is in `[offset, offset + limit)` only
/// if `offset - cold_len <= i < offset + limit`: the window is bounded by
/// `limit + cold_len` (and `cold_len` by the cold budget), whatever the page
/// number. Pure, for unit tests.
fn hot_window(offset: usize, limit: usize, cold_len: usize) -> (usize, usize) {
    let start = offset.saturating_sub(cold_len);
    let end = offset.saturating_add(limit);
    (start, end.saturating_sub(start))
}

/// Merges one page of hot and cold rows, newest (highest key) first. `hot` is
/// the hot side's rows `[hot_start, hot_start + hot.len())` as planned by
/// [`hot_window`], `hot_total` its filtered total; `cold` must already exclude
/// keys the hot side holds. Each row's merged position is computed exactly
/// (hot index plus newer cold rows; cold index plus newer hot rows, counting
/// the `hot_start` rows before the window as newer — any cold row that is in
/// truth newer than some of them lands before `offset` either way). Pure, for
/// unit tests.
fn merge_page(
    offset: usize,
    limit: usize,
    hot_start: usize,
    hot: Vec<ProcessInstanceRow>,
    hot_total: usize,
    mut cold: Vec<(ProcessInstanceRow, ArchivedAt)>,
) -> (Vec<InstanceDto>, usize) {
    let total = hot_total.saturating_add(cold.len());
    cold.sort_by_key(|(r, _)| std::cmp::Reverse(r.key));
    let end = offset.saturating_add(limit);
    let mut all: Vec<(usize, InstanceDto)> = Vec::new();
    // Both sides are newest first, so each "newer rows on the other side"
    // count only grows: one pointer per side keeps the merge linear (#2734).
    let mut newer_cold = 0usize;
    for (w, r) in hot.iter().enumerate() {
        while newer_cold < cold.len() && cold[newer_cold].0.key > r.key {
            newer_cold += 1;
        }
        let pos = hot_start.saturating_add(w).saturating_add(newer_cold);
        if pos >= offset && pos < end {
            all.push((pos, InstanceDto::from(r)));
        }
    }
    let mut newer_hot = 0usize;
    for (j, (r, at)) in cold.iter().enumerate() {
        while newer_hot < hot.len() && hot[newer_hot].key > r.key {
            newer_hot += 1;
        }
        let pos = j.saturating_add(hot_start).saturating_add(newer_hot);
        if pos >= offset && pos < end {
            let mut dto = InstanceDto::from(r);
            dto.archived = Some(ArchiveLocationDto::from(at));
            all.push((pos, dto));
        }
    }
    all.sort_by_key(|e| e.0);
    (all.into_iter().map(|(_, d)| d).collect(), total)
}

/// Whether the archive may have changed between two
/// [`history_cold::archive_generation`] snapshots. An unreadable snapshot is
/// treated as a change (fail closed).
fn archive_moved(before: Option<&Vec<(String, u64)>>, after: Option<&Vec<(String, u64)>>) -> bool {
    match (before, after) {
        (Some(b), Some(a)) => b != a,
        _ => true,
    }
}

/// `GET /console/api/instances?include=archive` — one page over hot and
/// archived history, with a completeness notice. `state` must already be a
/// recognized console state (or `None` for no constraint). `definition` is the
/// process-definition matcher (#2874) applied to archived rows: the caller
/// passes the same matcher the hot side's search uses
/// (`nanobpmn_search::process_instance::match_process_instance_definition`),
/// so a definition filter is never silently ignored on the cold side.
pub async fn instances_with_archive<E>(
    server: &dyn ConsoleServer,
    page: i64,
    page_size: i64,
    state: Option<String>,
    has_incident: Option<bool>,
    definition: impl Fn(&ProcessInstanceRow) -> bool + Send + 'static,
    fetch: impl FnOnce(usize, usize) -> Result<(Vec<ProcessInstanceRow>, usize), E>,
) -> Result<InstancePage, E> {
    let (page, page_size, offset, limit) = crate::page_window(page, page_size);
    // Cold first: its (budget-bounded) size bounds the hot window.
    let cold = match server.history_cold() {
        ColdSource::Off => (
            Vec::new(),
            Vec::new(),
            ArchiveCompletenessDto::not_available(
                "no history archive is configured (NANOBPMN_HISTORY_ARCHIVE_DIR)".to_string(),
            ),
            None,
        ),
        ColdSource::Disabled => (
            Vec::new(),
            Vec::new(),
            ArchiveCompletenessDto::not_available(COLD_READS_DISABLED.to_string()),
            None,
        ),
        ColdSource::Unreadable(reason) => (
            Vec::new(),
            Vec::new(),
            ArchiveCompletenessDto::not_available(reason),
            None,
        ),
        readable @ (ColdSource::Dir(_) | ColdSource::Exporter(_)) => match readable.archive() {
            None => (
                Vec::new(),
                Vec::new(),
                ArchiveCompletenessDto::not_available("no readable history archive".to_string()),
                None,
            ),
            Some(dir) => {
                let store = server.store().clone();
                let readable = server.archive_partitions();
                let gen_dir = dir.clone();
                let read = run_cold(ColdBudget::default(), move |b| {
                    let mut rows = Vec::new();
                    let mut deferred = Vec::new();
                    let mut undecodable = 0u64;
                    let owned = |p| owns_archive(&store, readable.as_ref(), p);
                    // The generation is taken before the scan, under the scan's
                    // own deadline (one listing for an exporter): compared after
                    // the hot fetch below.
                    let (mut coverage, generation) =
                        history_cold::scan_in_with_generation(&dir, &owned, b, |rec, at| {
                            match rec.process_instance_row() {
                                Some(row) => {
                                    match instance_history_deleted(&store, row.key, &at) {
                                        // Deleted history (#1948) is not archive history.
                                        Ok(true) => {}
                                        // Unknown: never show it; count it as unreadable so
                                        // the notice reports the page as incomplete.
                                        Err(_) => undecodable += 1,
                                        Ok(false) => {
                                            if cold_row_matches(
                                                &row,
                                                state.as_deref(),
                                                has_incident,
                                            ) && definition(&row)
                                            {
                                                // Hot wins: the two overlap until pruning commits.
                                                // A hot-held row is deferred, not dropped: pruning
                                                // can delete it before the hot fetch below.
                                                if store.process_instance(row.key).is_none() {
                                                    rows.push((row, at));
                                                } else {
                                                    deferred.push((row, at));
                                                }
                                            }
                                        }
                                    }
                                }
                                None => undecodable += 1,
                            }
                            ControlFlow::Continue(())
                        });
                    let partitions = store.shards().into_iter().map(|(p, _)| p);
                    mark_unreadable(&store, readable.as_ref(), partitions, &mut coverage);
                    coverage.corrupt_records = coverage.corrupt_records.saturating_add(undecodable);
                    store.record_instance_history_deletion_boundaries(&coverage.manifest_entries);
                    (rows, deferred, coverage, generation)
                })
                .await;
                let (rows, deferred, coverage, generation) =
                    read.unwrap_or_else(|f| (Vec::new(), Vec::new(), f.coverage(), None));
                (
                    rows,
                    deferred,
                    ArchiveCompletenessDto::from_coverage(&coverage),
                    Some((gen_dir, generation)),
                )
            }
        },
    };
    let (mut cold, deferred, notice, handoff) = cold;
    // The window is sized for every cold row that may join the page (deferred
    // ones included); a wider window is safe, merge positions are exact.
    let (hot_start, hot_len) = hot_window(offset, limit, cold.len().saturating_add(deferred.len()));
    let (hot, hot_total) = fetch(hot_start, hot_len)?;
    // Re-check deferred rows after the hot read: one pruned in between is in
    // neither the scan's rows nor `hot_total`, so it rejoins the cold side.
    let store = server.store();
    let window: Vec<u64> = hot.iter().map(|r| r.key).collect();
    let (back, ambiguous) = rejoin_pruned(
        deferred,
        |k| store.process_instance(k).is_some(),
        &window,
        hot_start,
        hot_len,
    );
    // A deferred row's history may have been deleted after the scan: it then
    // left the hot store, but must not rejoin from the archive (#1783).
    let (kept, unknown) = filter_deleted(back, |k, at| instance_history_deleted(store, k, at));
    cold.extend(kept);
    let mut notice = notice;
    if unknown > 0 {
        notice.complete = false;
        notice.reason.get_or_insert_with(|| {
            format!(
                "{unknown} instance(s) could not be checked for deleted history; \
                 they are hidden and the page and total may be off by that many"
            )
        });
    }
    if ambiguous > 0 {
        notice.complete = false;
        notice.reason = Some(format!(
            "{ambiguous} instance(s) moved from the hot store to the archive during this read; \
             the page and total may be off by that many"
        ));
    }
    // An instance archived and pruned after the scan but before the hot fetch
    // is in neither read. Retention appends to a manifest before it prunes,
    // so an unchanged generation proves no such move happened.
    if let Some((dir, before)) = handoff {
        // Same admitted, timed path as the scan: a wedged mount must not hang
        // the request. A failed snapshot reads as a move (incomplete).
        let after = run_cold(ColdBudget::default(), move |b| {
            history_cold::archive_generation_in(&dir, b.timeout)
        })
        .await
        .ok()
        .flatten();
        if archive_moved(before.as_ref(), after.as_ref()) {
            notice.complete = false;
            notice.reason.get_or_insert_with(|| {
                "the history archive was appended to during this read; instances moved \
                 from the hot store to the archive meanwhile may be missing from the page \
                 and total"
                    .to_string()
            });
        }
    }
    // Hot wins: a captured hot row may have been evicted (and archived) before
    // the cold scan checked hot membership.
    let hot_keys: std::collections::BTreeSet<u64> = hot.iter().map(|r| r.key).collect();
    let cold: Vec<_> = cold
        .into_iter()
        .filter(|(r, _)| !hot_keys.contains(&r.key))
        .collect();
    let (items, total) = merge_page(offset, limit, hot_start, hot, hot_total, cold);
    Ok(InstancePage {
        items,
        total: i64::try_from(total).unwrap_or(i64::MAX),
        page,
        page_size,
        archive: Some(notice),
    })
}

/// Drops rows whose history was deleted. A row whose tombstone lookup fails
/// is hidden too, but counted, so the caller can mark the page incomplete
/// rather than silently under-report (#1783).
fn filter_deleted<T, E>(
    rows: Vec<(ProcessInstanceRow, T)>,
    mut deleted: impl FnMut(u64, &T) -> Result<bool, E>,
) -> (Vec<(ProcessInstanceRow, T)>, u64) {
    let mut kept = Vec::with_capacity(rows.len());
    let mut unknown = 0u64;
    for (row, at) in rows {
        match deleted(row.key, &at) {
            Ok(false) => kept.push((row, at)),
            Ok(true) => {}
            Err(_) => unknown = unknown.saturating_add(1),
        }
    }
    (kept, unknown)
}

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::ProcessInstanceState;

    use super::*;

    fn row(key: u64, state: ProcessInstanceState, has_incident: bool) -> ProcessInstanceRow {
        ProcessInstanceRow {
            key,
            process_id: "p".into(),
            process_definition_id: "p".into(),
            process_definition_key: "1".into(),
            version: 1,
            state,
            start_date_ms: 0,
            has_incident,
            tags: vec![],
            business_id: None,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
            suspended_date_ms: None,
            end_date_ms: None,
        }
    }

    /// A read of every partition's store must not call an archive complete for
    /// partitions whose segments another node holds (#4808).
    #[test]
    fn an_archive_is_owned_only_where_its_segments_are_readable() {
        let store = nano_server_storage::readstore::ReadModel::in_memory_partitions(&[0, 1]);
        let own = std::collections::BTreeSet::from([1, 2]);
        let owned = |readable| [0, 1, 2].map(|p| owns_archive(&store, readable, p));
        assert_eq!(owned(None), [true, true, false]);
        assert_eq!(owned(Some(&own)), [false, true, false]);
    }

    fn at(ms: u64) -> ArchivedAt {
        ArchivedAt {
            segment: "history-p1-20231114-0000.ndjson.gz".into(),
            archived_at_ms: ms,
            archived_seq: 1,
        }
    }

    #[test]
    fn merge_orders_newest_first_marks_cold_rows_and_counts_both_sides() {
        let hot = vec![
            row(9, ProcessInstanceState::Active, false),
            row(5, ProcessInstanceState::Completed, false),
        ];
        let cold = vec![
            (
                row(7, ProcessInstanceState::Completed, false),
                at(1_700_000_000_000),
            ),
            (
                row(1, ProcessInstanceState::Terminated, false),
                at(1_700_000_000_000),
            ),
        ];
        let (items, total) = merge_page(0, 3, 0, hot, 2, cold);
        assert_eq!(total, 4);
        let keys: Vec<&str> = items.iter().map(|d| d.key.as_str()).collect();
        assert_eq!(keys, vec!["9", "7", "5"]);
        assert!(items[0].archived.is_none());
        let a = items[1].archived.as_ref().unwrap();
        assert_eq!(a.archived_at, "2023-11-14T22:13:20+00:00");
        let json = serde_json::to_value(&items[1]).unwrap();
        assert_eq!(json["archived"]["archivedAt"], "2023-11-14T22:13:20+00:00");
        // A hot row carries no `archived` key at all.
        assert!(
            serde_json::to_value(&items[0])
                .unwrap()
                .get("archived")
                .is_none()
        );
    }

    #[test]
    fn an_unreadable_archive_makes_a_hot_miss_inconclusive_not_404() {
        assert_eq!(lookup_archive(ColdSource::Off), Ok(None));
        assert_eq!(
            lookup_archive(ColdSource::Unreadable("held by exporter".into())),
            Err(ArchiveLookupIncomplete("held by exporter".into()))
        );
        // An exporter-held archive is read, not reported unreadable (#2678).
        let source = history_cold::ExporterSource {
            endpoint: "http://exporter:9700/archive".into(),
            secret: None,
        };
        assert_eq!(
            lookup_archive(ColdSource::Exporter(source.clone())),
            Ok(Some(ColdArchive::Exporter(source)))
        );
    }

    #[test]
    fn a_hit_on_incomplete_coverage_is_inconclusive_like_a_miss() {
        let complete = Coverage::default();
        assert_eq!(lookup_verdict(Some(1), &complete), Ok(Some(1)));
        assert_eq!(lookup_verdict::<u8>(None, &complete), Ok(None));
        let budget_stop = Coverage {
            truncated: Some(Truncation::Records),
            ..Coverage::default()
        };
        let newer_gone = Coverage {
            unavailable: vec![nano_server_storage::history_cold::Unavailable {
                file: "history-p1-x.ndjson.gz".into(),
                reason: "gone".into(),
            }],
            ..Coverage::default()
        };
        for c in [&budget_stop, &newer_gone] {
            assert!(lookup_verdict(Some(1), c).is_err());
            assert!(lookup_verdict::<u8>(None, c).is_err());
        }
    }

    /// #2678: an archive whose coverage starts late (an exporter archive dir
    /// enabled after history already reached Elasticsearch) still serves a
    /// hit, but a miss is unavailable (503), never a definitive 404.
    #[test]
    fn a_miss_before_the_archive_coverage_start_is_inconclusive() {
        let late = Coverage {
            coverage_starts_at_ms: Some(1_700_000_000_000),
            ..Coverage::default()
        };
        assert!(!late.definitive_miss());
        assert_eq!(lookup_verdict(Some(1), &late), Ok(Some(1)));
        let miss = lookup_verdict::<u8>(None, &late).unwrap_err();
        assert!(miss.0.contains("1700000000000"), "{}", miss.0);
    }

    #[test]
    fn a_row_pruned_between_scan_and_hot_fetch_rejoins_the_cold_side() {
        let deferred = vec![
            (row(1, ProcessInstanceState::Completed, false), ()),
            (row(2, ProcessInstanceState::Completed, false), ()),
        ];
        // Key 1 was pruned after the scan; key 2 is still hot. The window
        // reached the end of the hot side, so 1 was not in its snapshot.
        let (back, ambiguous) = rejoin_pruned(deferred, |k| k == 2, &[5, 3], 0, 10);
        let back: Vec<u64> = back.into_iter().map(|(r, _)| r.key).collect();
        assert_eq!(back, vec![1]);
        assert_eq!(ambiguous, 0);
    }

    /// The reviewer's case: hot [9,8,7,6,5], page offset 3 limit 1, deferred
    /// key 9 pruned after the fetch. 9 sits before the window, so the fetch's
    /// total may have counted it: it must not rejoin (which would shift the
    /// page and inflate the total) — it is reported instead.
    #[test]
    fn a_row_pruned_outside_the_window_is_ambiguous_not_double_counted() {
        let deferred = vec![(row(9, ProcessInstanceState::Completed, false), ())];
        let (back, ambiguous) = rejoin_pruned(deferred, |_| false, &[7, 6], 2, 2);
        assert!(back.is_empty());
        assert_eq!(ambiguous, 1);
        // Older than a full window: also undecidable.
        let deferred = vec![(row(1, ProcessInstanceState::Completed, false), ())];
        let (back, ambiguous) = rejoin_pruned(deferred, |_| false, &[7, 6], 0, 2);
        assert!(back.is_empty());
        assert_eq!(ambiguous, 1);
        // Inside the window's key range but absent: decided, rejoins.
        let deferred = vec![(row(7, ProcessInstanceState::Completed, false), ())];
        let (back, ambiguous) = rejoin_pruned(deferred, |_| false, &[8, 6], 2, 2);
        assert_eq!(back.len(), 1);
        assert_eq!(ambiguous, 0);
        // Empty window past the start: undecidable; at the start: decided.
        let d = || vec![(row(4, ProcessInstanceState::Completed, false), ())];
        assert_eq!(rejoin_pruned(d(), |_| false, &[], 3, 2).1, 1);
        assert_eq!(rejoin_pruned(d(), |_| false, &[], 0, 2).0.len(), 1);
    }

    #[test]
    fn merge_pages_past_the_hot_rows() {
        let hot = vec![row(9, ProcessInstanceState::Active, false)];
        let cold = vec![(row(3, ProcessInstanceState::Completed, false), at(0))];
        let (items, total) = merge_page(1, 1, 0, hot, 1, cold);
        assert_eq!(total, 2);
        assert_eq!(items[0].key, "3");
    }

    #[test]
    fn cold_filter_applies_the_state_the_console_shows_and_incident_flag() {
        let r = row(1, ProcessInstanceState::Completed, true);
        assert!(cold_row_matches(&r, None, None));
        assert!(cold_row_matches(&r, Some("Completed"), Some(true)));
        assert!(!cold_row_matches(&r, Some("Terminated"), None));
        assert!(!cold_row_matches(&r, None, Some(false)));
    }

    #[test]
    fn completeness_notice_reports_truncation_and_unavailability() {
        let c = Coverage {
            partitions: vec![history_cold::PartitionCoverage {
                partition: 2,
                segments_total: 3,
                segments_scanned: 1,
                from_ms: Some(1_700_000_000_000),
                to_ms: Some(1_700_000_000_000),
            }],
            unavailable: vec![history_cold::Unavailable {
                file: "history-p2-20231114-0001.ndjson.gz".into(),
                reason: "gone".into(),
            }],
            truncated: Some(Truncation::Bytes),
            corrupt_records: 0,
            archive_unreadable: None,
            coverage_starts_at_ms: None,
            manifest_entries: Default::default(),
        };
        let json = serde_json::to_value(ArchiveCompletenessDto::from_coverage(&c)).unwrap();
        assert_eq!(json["complete"], false);
        assert_eq!(json["available"], true);
        assert_eq!(json["truncated"], true);
        assert_eq!(json["truncatedBy"], "bytes");
        assert_eq!(json["partitions"][0]["segmentsScanned"], 1);
        assert_eq!(json["partitions"][0]["from"], "2023-11-14T22:13:20+00:00");
        assert_eq!(json["unavailable"][0]["reason"], "gone");

        // An archive that could not be listed at all (e.g. an exporter
        // answering 501/401, or unreachable) is not available.
        let unlisted = Coverage {
            archive_unreadable: Some("archive listing unavailable: 501".into()),
            ..Coverage::default()
        };
        let json = serde_json::to_value(ArchiveCompletenessDto::from_coverage(&unlisted)).unwrap();
        assert_eq!(json["available"], false);
        assert_eq!(json["reason"], "archive listing unavailable: 501");

        let off = serde_json::to_value(ArchiveCompletenessDto::not_available("x".into())).unwrap();
        assert_eq!(off["available"], false);
        assert_eq!(off["complete"], false);
        assert!(off["truncatedBy"].is_null());

        // A late-created archive (coverage starts at a marker) is not
        // complete even when every segment read cleanly.
        let late = Coverage {
            coverage_starts_at_ms: Some(1_700_000_000_000),
            ..Coverage::default()
        };
        let json = serde_json::to_value(ArchiveCompletenessDto::from_coverage(&late)).unwrap();
        assert_eq!(json["complete"], false);
        assert_eq!(json["coverageStartsAt"], "2023-11-14T22:13:20+00:00");
        let clean =
            serde_json::to_value(ArchiveCompletenessDto::from_coverage(&Coverage::default()))
                .unwrap();
        assert_eq!(clean["complete"], true);
        assert!(clean["coverageStartsAt"].is_null());
    }

    #[test]
    fn the_hot_cold_handoff_is_complete_only_for_an_unchanged_archive() {
        let g = |n: u64| vec![("manifest-p1.ndjson".to_string(), n)];
        assert!(!archive_moved(Some(&g(10)), Some(&g(10))));
        // Retention appended (archived, then may have pruned) in between.
        assert!(archive_moved(Some(&g(10)), Some(&g(20))));
        // A new partition's manifest appeared.
        let mut two = g(10);
        two.push(("manifest-p2.ndjson".to_string(), 5));
        assert!(archive_moved(Some(&g(10)), Some(&two)));
        // Unreadable either side: fail closed.
        assert!(archive_moved(None, Some(&g(10))));
        assert!(archive_moved(Some(&g(10)), None));
    }

    #[tokio::test]
    async fn a_cold_read_past_its_outer_timeout_is_reported_not_awaited_forever() {
        let budget = ColdBudget {
            timeout: std::time::Duration::ZERO,
            ..ColdBudget::default()
        };
        let started = std::time::Instant::now();
        let r = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_cold(budget, |_| {
                std::thread::sleep(std::time::Duration::from_secs(4))
            }),
        )
        .await
        .unwrap();
        assert_eq!(r.err(), Some(ColdFailure::TimedOut));
        assert!(started.elapsed() < std::time::Duration::from_secs(4));
    }

    #[tokio::test]
    async fn an_oversized_manifest_line_ends_the_read_within_its_deadline_and_frees_the_slot() {
        static ADMISSION: ColdAdmission = ColdAdmission::new(1);
        let dir = std::env::temp_dir().join(format!(
            "nano-cold-oversized-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        // A 4 GiB (sparse) manifest "line" with no newline.
        let f = std::fs::File::create(dir.join("manifest-p1.ndjson")).unwrap();
        f.set_len(4 * 1024 * 1024 * 1024).unwrap();
        drop(f);
        let budget = ColdBudget {
            timeout: std::time::Duration::from_millis(200),
            ..ColdBudget::default()
        };
        let started = std::time::Instant::now();
        let scan_dir = dir.clone();
        let cov = run_cold_in(&ADMISSION, budget, move |b| {
            nano_server_storage::history_cold::scan(&scan_dir, &|_| true, b, |_, _| {
                std::ops::ControlFlow::Continue(())
            })
        })
        .await
        .unwrap();
        assert!(
            started.elapsed() < budget.timeout,
            "took {:?}",
            started.elapsed()
        );
        assert!(
            cov.unavailable.iter().any(|u| u.reason.contains("exceeds")),
            "{cov:?}"
        );
        // The blocking task returned, so its slot is free for the next read.
        assert_eq!(
            ADMISSION
                .in_flight
                .load(std::sync::atomic::Ordering::Acquire),
            0
        );
        assert!(run_cold_in(&ADMISSION, budget, |_| ()).await.is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_stalled_cold_read_keeps_its_slot_until_it_actually_finishes() {
        static ADMISSION: ColdAdmission = ColdAdmission::new(1);
        let budget = ColdBudget {
            timeout: std::time::Duration::ZERO,
            ..ColdBudget::default()
        };
        let (release, wait) = std::sync::mpsc::channel::<()>();
        // The request gives up on the wedged read…
        let r = run_cold_in(&ADMISSION, budget, move |_| {
            let _ = wait.recv();
        })
        .await;
        assert_eq!(r.err(), Some(ColdFailure::TimedOut));
        // …but the read still occupies its slot, so the next one is refused.
        let r = run_cold_in(&ADMISSION, budget, |_| ()).await;
        assert_eq!(r.err(), Some(ColdFailure::Busy));
        assert_eq!(
            ColdFailure::Busy.coverage().truncated,
            Some(Truncation::Busy)
        );
        // Once it returns, the slot is free again.
        release.send(()).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let ok = run_cold_in(&ADMISSION, ColdBudget::default(), |_| ()).await;
            if ok.is_ok() {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "slot never released");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn the_cold_read_limit_parses_with_a_safe_default_and_ceiling() {
        for v in [None, Some(""), Some("  "), Some("x"), Some("-1"), Some("0")] {
            assert_eq!(parse_max_cold_reads(v), DEFAULT_MAX_COLD_READS, "{v:?}");
        }
        assert_eq!(parse_max_cold_reads(Some(" 9 ")), 9);
        assert_eq!(parse_max_cold_reads(Some("1")), 1);
        assert_eq!(parse_max_cold_reads(Some("100000")), MAX_COLD_READS_CEILING);
    }

    /// Load test (#2734): many concurrent reads against a small limit. The
    /// in-flight count never exceeds the limit, the overflow is refused as
    /// `Busy` (surfaced as the `busy` truncation), and every slot is
    /// released once the reads return.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_cold_reads_are_capped_and_overflow_is_busy() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static ADMISSION: ColdAdmission = ColdAdmission::new(64);
        const LIMIT: usize = 3;
        ADMISSION.set_max(LIMIT);
        static PEAK: AtomicUsize = AtomicUsize::new(0);
        // Per-task release channels (#3159), not a shared barrier: if an
        // assertion below panics before the release, unwinding drops
        // `releases`, every blocked read's `recv` returns `Err`, and the
        // blocking tasks exit — so runtime shutdown cannot hang.
        let mut releases = Vec::new();
        let mut tasks = Vec::new();
        for _ in 0..LIMIT {
            let (release, gate) = std::sync::mpsc::channel::<()>();
            releases.push(release);
            tasks.push(tokio::spawn(run_cold_in(
                &ADMISSION,
                ColdBudget::default(),
                move |_| {
                    PEAK.fetch_max(ADMISSION.in_flight(), Ordering::AcqRel);
                    let _ = gate.recv();
                },
            )));
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while ADMISSION.in_flight() < LIMIT {
            assert!(std::time::Instant::now() < deadline, "reads never admitted");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // Every further read under contention is refused, not queued.
        let overflow: Vec<_> = (0..32)
            .map(|_| tokio::spawn(run_cold_in(&ADMISSION, ColdBudget::default(), |_| ())))
            .collect();
        for t in overflow {
            let err = t.await.unwrap().unwrap_err();
            assert_eq!(err, ColdFailure::Busy);
            let notice = ArchiveCompletenessDto::from_coverage(&err.coverage());
            assert!(!notice.complete);
            assert_eq!(
                err.coverage().truncated.map(|t| t.as_str()),
                Some(Truncation::Busy.as_str())
            );
        }
        drop(releases);
        for t in tasks {
            assert!(t.await.unwrap().is_ok());
        }
        assert!(PEAK.load(Ordering::Acquire) <= LIMIT);
        assert_eq!(ADMISSION.in_flight(), 0);
        assert!(
            run_cold_in(&ADMISSION, ColdBudget::default(), |_| ())
                .await
                .is_ok()
        );
    }

    /// #2734: a read that outlives the request's outer timeout returns
    /// `TimedOut`, and its slot comes back as soon as the read returns.
    #[tokio::test]
    async fn a_slot_is_released_after_an_outer_timeout_once_the_read_returns() {
        static ADMISSION: ColdAdmission = ColdAdmission::new(1);
        let budget = ColdBudget {
            timeout: std::time::Duration::ZERO,
            ..ColdBudget::default()
        };
        // Held on a channel until the timeout is observed, so the outcome
        // does not depend on scheduling.
        let (release, held) = std::sync::mpsc::channel::<()>();
        let res = run_cold_in(&ADMISSION, budget, move |_| {
            let _ = held.recv();
        })
        .await;
        assert_eq!(res.unwrap_err(), ColdFailure::TimedOut);
        assert_eq!(ADMISSION.in_flight(), 1, "slot held while the read runs");
        drop(release);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while ADMISSION.in_flight() != 0 {
            assert!(std::time::Instant::now() < deadline, "slot never released");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(run_cold_in(&ADMISSION, budget, |_| ()).await.is_ok());
    }

    /// Where an instance is when a `include=archive` page is served (#2734).
    #[derive(Clone, Copy, Debug)]
    enum Where {
        /// Hot only, never archived.
        Hot,
        /// Archived but not yet pruned: a duplicate key on both sides.
        Both,
        /// Archived and pruned before the cold scan.
        Cold,
        /// Archived; pruned between the scan and the hot fetch.
        PrunedBeforeFetch,
        /// Archived; pruned after the hot fetch, before the rejoin check.
        PrunedAfterFetch,
    }

    /// Runs the pure half of [`instances_with_archive`] for one placement.
    fn simulate(
        placement: &[(u64, Where)],
        offset: usize,
        limit: usize,
    ) -> (Vec<u64>, usize, usize) {
        let cold: Vec<(ProcessInstanceRow, ArchivedAt)> = placement
            .iter()
            .filter(|(_, w)| matches!(w, Where::Cold))
            .map(|&(k, _)| (row(k, ProcessInstanceState::Completed, false), at(0)))
            .collect();
        let deferred: Vec<(ProcessInstanceRow, ArchivedAt)> = placement
            .iter()
            .filter(|(_, w)| {
                matches!(
                    w,
                    Where::Both | Where::PrunedBeforeFetch | Where::PrunedAfterFetch
                )
            })
            .map(|&(k, _)| (row(k, ProcessInstanceState::Completed, false), at(0)))
            .collect();
        let mut hot_at_fetch: Vec<u64> = placement
            .iter()
            .filter(|(_, w)| matches!(w, Where::Hot | Where::Both | Where::PrunedAfterFetch))
            .map(|&(k, _)| k)
            .collect();
        hot_at_fetch.sort_unstable_by(|a, b| b.cmp(a));
        let hot_after: Vec<u64> = placement
            .iter()
            .filter(|(_, w)| matches!(w, Where::Hot | Where::Both))
            .map(|&(k, _)| k)
            .collect();
        let (start, len) = hot_window(offset, limit, cold.len() + deferred.len());
        let window: Vec<u64> = hot_at_fetch.iter().copied().skip(start).take(len).collect();
        let (back, ambiguous) =
            rejoin_pruned(deferred, |k| hot_after.contains(&k), &window, start, len);
        let mut cold = cold;
        cold.extend(back);
        cold.retain(|(r, _)| !window.contains(&r.key));
        let hot: Vec<ProcessInstanceRow> = window
            .iter()
            .map(|&k| row(k, ProcessInstanceState::Active, false))
            .collect();
        let (items, total) = merge_page(offset, limit, start, hot, hot_at_fetch.len(), cold);
        let keys = items.into_iter().map(|d| d.key.parse().unwrap()).collect();
        (keys, total, ambiguous)
    }

    /// Exhaustive over every placement of up to 5 instances across the hot
    /// store, the archive, both (duplicates) and both prune races, and every
    /// page: pages are newest first with no duplicates, and whenever the
    /// read reports nothing ambiguous the page and total are exactly the
    /// truth (no gaps, no double counts) and consecutive pages tile it.
    #[test]
    fn hot_cold_paging_is_exact_across_prunes_and_duplicates_exhaustively() {
        const WHERE: [Where; 5] = [
            Where::Hot,
            Where::Both,
            Where::Cold,
            Where::PrunedBeforeFetch,
            Where::PrunedAfterFetch,
        ];
        for n in 0..=5u32 {
            for code in 0..WHERE.len().pow(n) {
                let mut c = code;
                let placement: Vec<(u64, Where)> = (1..=u64::from(n))
                    .map(|k| {
                        let w = WHERE[c % WHERE.len()];
                        c /= WHERE.len();
                        (k, w)
                    })
                    .collect();
                let truth: Vec<u64> = (1..=u64::from(n)).rev().collect();
                for limit in 1..=(n as usize + 1) {
                    for offset in 0..=(n as usize + 1) {
                        let (got, total, ambiguous) = simulate(&placement, offset, limit);
                        assert!(
                            got.windows(2).all(|w| w[0] > w[1]),
                            "not strictly newest first: {got:?} {placement:?}"
                        );
                        assert!(got.len() <= limit);
                        if ambiguous == 0 {
                            let want: Vec<u64> =
                                truth.iter().copied().skip(offset).take(limit).collect();
                            assert_eq!(got, want, "{placement:?} offset {offset} limit {limit}");
                            assert_eq!(total, n as usize, "{placement:?} offset {offset}");
                        }
                    }
                }
            }
        }
    }

    /// The windowed merge equals a naive merge of every hot and cold row, for
    /// every split of up to 7 keys into hot/cold and every page.
    #[test]
    fn windowed_merge_matches_a_full_merge_exhaustively() {
        const N: u64 = 7;
        for mask in 0u32..(1 << N) {
            let keys: Vec<u64> = (1..=N).rev().collect();
            let hot_keys: Vec<u64> = keys
                .iter()
                .copied()
                .filter(|&k| mask & (1 << (k - 1)) != 0)
                .collect();
            let cold_keys: Vec<u64> = keys
                .iter()
                .copied()
                .filter(|&k| mask & (1 << (k - 1)) == 0)
                .collect();
            let cold = || -> Vec<(ProcessInstanceRow, ArchivedAt)> {
                cold_keys
                    .iter()
                    .map(|&k| (row(k, ProcessInstanceState::Completed, false), at(0)))
                    .collect()
            };
            for offset in 0..=(N as usize + 1) {
                for limit in 1..=(N as usize + 1) {
                    let want: Vec<String> = keys
                        .iter()
                        .skip(offset)
                        .take(limit)
                        .map(|k| k.to_string())
                        .collect();
                    let (start, len) = hot_window(offset, limit, cold_keys.len());
                    assert!(len <= limit + cold_keys.len());
                    let window: Vec<ProcessInstanceRow> = hot_keys
                        .iter()
                        .skip(start)
                        .take(len)
                        .map(|&k| row(k, ProcessInstanceState::Completed, false))
                        .collect();
                    let (items, total) =
                        merge_page(offset, limit, start, window, hot_keys.len(), cold());
                    let got: Vec<String> = items.into_iter().map(|d| d.key).collect();
                    assert_eq!(got, want, "mask {mask:b} offset {offset} limit {limit}");
                    assert_eq!(total, N as usize);
                }
            }
        }
    }

    #[test]
    fn a_deep_page_fetches_a_bounded_hot_window() {
        let (start, len) = hot_window(1_000_000_000, 50, 10);
        assert_eq!((start, len), (999_999_990, 60));
        // No cold rows: exactly the plain hot page.
        assert_eq!(hot_window(500, 50, 0), (500, 50));
    }

    /// #2717: a key whose partition another node owns has an unknown
    /// deletion state here — never "not deleted".
    #[test]
    fn an_unowned_partitions_deletion_state_is_unknown_not_live() {
        let store = nano_server_storage::readstore::ReadModel::in_memory_partitions(&[1]);
        let owned = nanobpmn_engine_core::compose_key(1, 7);
        let foreign = nanobpmn_engine_core::compose_key(2, 7);
        assert_eq!(nanobpmn_engine_core::partition_of(foreign), 2);
        assert_eq!(
            instance_history_deleted(&store, owned, &at(u64::MAX)),
            Ok(false)
        );
        let err = instance_history_deleted(&store, foreign, &at(u64::MAX)).unwrap_err();
        assert!(err.contains("not owned"), "{err}");
    }

    #[test]
    fn filter_deleted_counts_failed_tombstone_lookups() {
        let rows = vec![
            (row(1, ProcessInstanceState::Completed, false), ()),
            (row(2, ProcessInstanceState::Completed, false), ()),
            (row(3, ProcessInstanceState::Completed, false), ()),
        ];
        let (kept, unknown) = filter_deleted(rows, |k, _| match k {
            1 => Ok(false),
            2 => Ok(true),
            _ => Err("io"),
        });
        assert_eq!(kept.iter().map(|(r, _)| r.key).collect::<Vec<_>>(), vec![1]);
        assert_eq!(unknown, 1);
    }
}
