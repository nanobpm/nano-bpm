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
    self, ArchivedAt, ColdBudget, ColdSource, Coverage, Truncation,
};
use nano_server_storage::readstore::ProcessInstanceRow;
use serde::Serialize;

use super::{
    ConsoleServer, IncidentDto, InstanceDetailDto, InstanceDto, InstancePage, VariableDto,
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
        }
    }

    fn from_coverage(c: &Coverage) -> Self {
        Self {
            complete: c.complete(),
            available: true,
            reason: None,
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

/// Cold reads allowed in flight on this node at once.
const MAX_COLD_READS: usize = 4;

/// Admission for cold reads. A slot is held by the blocking task itself and
/// released only when that task actually returns — not when the request gives
/// up waiting — so reads stalled on a wedged filesystem keep their slots and
/// further reads are rejected instead of piling up on Tokio's shared blocking
/// pool.
pub(crate) struct ColdAdmission {
    in_flight: std::sync::atomic::AtomicUsize,
    max: usize,
}

impl ColdAdmission {
    pub(crate) const fn new(max: usize) -> Self {
        Self {
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            max,
        }
    }

    fn try_acquire(&'static self) -> Option<ColdSlot> {
        use std::sync::atomic::Ordering;
        let mut n = self.in_flight.load(Ordering::Acquire);
        loop {
            if n >= self.max {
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

static COLD_READS: ColdAdmission = ColdAdmission::new(MAX_COLD_READS);

/// The notice served for `include=archive` while cold reads are switched off.
pub(crate) const COLD_READS_DISABLED: &str = "archive reads are disabled (experimental: deletion \
     coverage incomplete); set NANOBPMN_HISTORY_COLD_READS=1 to enable them";

/// Why a cold read produced no result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColdFailure {
    /// [`MAX_COLD_READS`] reads are still running; this one was not started.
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

/// Get-by-key fallback: `key` is not in the hot read model, so look it up in
/// the archive. `Ok(None)` (404) when there is no archive or a complete read
/// shows it does not hold the key; `Err` (503) when the read was incomplete,
/// so a miss is not definitive.
pub(crate) async fn archived_instance_detail(
    server: &dyn ConsoleServer,
    key: u64,
) -> Result<Option<InstanceDetailDto>, ArchiveLookupIncomplete> {
    let Some(dir) = lookup_dir(server.history_cold())? else {
        return Ok(None);
    };
    // The archive is append-only: explicitly deleted history (#1948) stays in
    // its segments, so the read model's deletion tombstone decides (#1783).
    if instance_history_deleted(server.store(), key).map_err(|e| {
        ArchiveLookupIncomplete(format!(
            "deletion tombstone lookup for instance {key} failed: {e}"
        ))
    })? {
        return Ok(None);
    }
    let store = server.store().clone();
    let (found, coverage) = run_cold(ColdBudget::default(), move |b| {
        history_cold::find_instance(&dir, &|p| store.owns_partition(p), key, b)
    })
    .await
    .unwrap_or_else(|f| (None, f.coverage()));
    if !coverage.complete() {
        tracing::warn!(key, ?coverage, "archive lookup incomplete");
    }
    let Some((rec, at)) = lookup_verdict(found, &coverage)? else {
        return Ok(None);
    };
    let Some(row) = rec.process_instance_row() else {
        return Err(ArchiveLookupIncomplete(format!(
            "archived record for instance {key} in {} has no readable process instance row",
            at.segment
        )));
    };
    let mut instance = InstanceDto::from(&row);
    instance.archived = Some(ArchiveLocationDto::from(&at));
    let undecodable = |e: nanobpmn_read_model::UndecodableRows| {
        ArchiveLookupIncomplete(format!(
            "archived record for instance {key} in {} has {} unreadable {} row(s)",
            at.segment, e.skipped, e.table
        ))
    };
    let variables = rec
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
    Ok(Some(InstanceDetailDto {
        instance,
        variables,
        // An archived instance is terminal: no live jobs or token positions.
        jobs: Vec::new(),
        incidents,
        active_elements: Vec::new(),
        called_instances: Vec::new(),
    }))
}

/// Whether `key`'s history was explicitly deleted (#1783). Every cold read
/// path goes through this one check, so deleted history cannot reappear from
/// the append-only archive on any of them.
fn instance_history_deleted(
    store: &nano_server_storage::readstore::ReadModel,
    key: u64,
) -> Result<bool, String> {
    match store.try_is_instance_history_deleted(key) {
        Ok(Some(deleted)) => Ok(deleted),
        // Another node owns the key's partition: its tombstone is not here,
        // so "not deleted" cannot be claimed (#2717).
        Ok(None) => Err(format!(
            "instance {key}'s partition is not owned by this node; its deletion state is unknown"
        )),
        Err(e) => Err(e.to_string()),
    }
}

/// Where a get-by-key fallback reads: `Ok(None)` when no archive is
/// configured (a definitive 404); `Err` when an archive exists but this node
/// cannot read it — a hot miss then says nothing about the archive. Pure.
fn lookup_dir(source: ColdSource) -> Result<Option<std::path::PathBuf>, ArchiveLookupIncomplete> {
    match source {
        // Disabled: hot-only, exactly as with no archive (#1783).
        ColdSource::Off | ColdSource::Disabled => Ok(None),
        ColdSource::Unreadable(reason) => Err(ArchiveLookupIncomplete(reason)),
        ColdSource::Dir(dir) => Ok(Some(dir)),
    }
}

/// A point lookup's answer is authoritative only on complete coverage — a
/// hit as much as a miss: with a newer segment unread or a budget stop inside
/// a segment, the copy found may be stale. Pure.
fn lookup_verdict<T>(
    found: Option<T>,
    coverage: &Coverage,
) -> Result<Option<T>, ArchiveLookupIncomplete> {
    if coverage.complete() {
        Ok(found)
    } else {
        Err(ArchiveLookupIncomplete(incomplete_reason(coverage)))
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
    for (w, r) in hot.iter().enumerate() {
        let newer_cold = cold.iter().take_while(|(c, _)| c.key > r.key).count();
        let pos = hot_start.saturating_add(w).saturating_add(newer_cold);
        if pos >= offset && pos < end {
            all.push((pos, InstanceDto::from(r)));
        }
    }
    for (j, (r, at)) in cold.iter().enumerate() {
        let newer_hot = hot.iter().take_while(|h| h.key > r.key).count();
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
pub async fn instances_with_archive(
    server: &dyn ConsoleServer,
    page: i64,
    page_size: i64,
    state: Option<String>,
    has_incident: Option<bool>,
    definition: impl Fn(&ProcessInstanceRow) -> bool + Send + 'static,
    fetch: impl FnOnce(usize, usize) -> (Vec<ProcessInstanceRow>, usize),
) -> InstancePage {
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
        ColdSource::Dir(dir) => {
            let store = server.store().clone();
            let gen_dir = dir.clone();
            let read = run_cold(ColdBudget::default(), move |b| {
                // Taken before the scan: compared after the hot fetch below.
                let generation = history_cold::archive_generation(&dir);
                let mut rows = Vec::new();
                let mut deferred = Vec::new();
                let mut undecodable = 0u64;
                let owned = |p| store.owns_partition(p);
                let mut coverage = history_cold::scan(&dir, &owned, b, |rec, at| {
                    match rec.process_instance_row() {
                        Some(row) => match instance_history_deleted(&store, row.key) {
                            // Deleted history (#1948) is not archive history.
                            Ok(true) => {}
                            // Unknown: never show it; count it as unreadable so
                            // the notice reports the page as incomplete.
                            Err(_) => undecodable += 1,
                            Ok(false) => {
                                if cold_row_matches(&row, state.as_deref(), has_incident)
                                    && definition(&row)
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
                        },
                        None => undecodable += 1,
                    }
                    ControlFlow::Continue(())
                });
                coverage.corrupt_records = coverage.corrupt_records.saturating_add(undecodable);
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
    };
    let (mut cold, deferred, notice, handoff) = cold;
    // The window is sized for every cold row that may join the page (deferred
    // ones included); a wider window is safe, merge positions are exact.
    let (hot_start, hot_len) = hot_window(offset, limit, cold.len().saturating_add(deferred.len()));
    let (hot, hot_total) = fetch(hot_start, hot_len);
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
    let (kept, unknown) = filter_deleted(back, |k| instance_history_deleted(store, k));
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
        let after = run_cold(ColdBudget::default(), move |_| {
            history_cold::archive_generation(&dir)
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
    InstancePage {
        items,
        total: i64::try_from(total).unwrap_or(i64::MAX),
        page,
        page_size,
        archive: Some(notice),
    }
}

/// Drops rows whose history was deleted. A row whose tombstone lookup fails
/// is hidden too, but counted, so the caller can mark the page incomplete
/// rather than silently under-report (#1783).
fn filter_deleted<T, E>(
    rows: Vec<(ProcessInstanceRow, T)>,
    mut deleted: impl FnMut(u64) -> Result<bool, E>,
) -> (Vec<(ProcessInstanceRow, T)>, u64) {
    let mut kept = Vec::with_capacity(rows.len());
    let mut unknown = 0u64;
    for (row, at) in rows {
        match deleted(row.key) {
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
        }
    }

    fn at(ms: u64) -> ArchivedAt {
        ArchivedAt {
            segment: "history-p1-20231114-0000.ndjson.gz".into(),
            archived_at_ms: ms,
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
        assert_eq!(lookup_dir(ColdSource::Off), Ok(None));
        assert_eq!(
            lookup_dir(ColdSource::Unreadable("held by exporter".into())),
            Err(ArchiveLookupIncomplete("held by exporter".into()))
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
        };
        let json = serde_json::to_value(ArchiveCompletenessDto::from_coverage(&c)).unwrap();
        assert_eq!(json["complete"], false);
        assert_eq!(json["available"], true);
        assert_eq!(json["truncated"], true);
        assert_eq!(json["truncatedBy"], "bytes");
        assert_eq!(json["partitions"][0]["segmentsScanned"], 1);
        assert_eq!(json["partitions"][0]["from"], "2023-11-14T22:13:20+00:00");
        assert_eq!(json["unavailable"][0]["reason"], "gone");

        let off = serde_json::to_value(ArchiveCompletenessDto::not_available("x".into())).unwrap();
        assert_eq!(off["available"], false);
        assert_eq!(off["complete"], false);
        assert!(off["truncatedBy"].is_null());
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
        assert_eq!(instance_history_deleted(&store, owned), Ok(false));
        let err = instance_history_deleted(&store, foreign).unwrap_err();
        assert!(err.contains("not owned"), "{err}");
    }

    #[test]
    fn filter_deleted_counts_failed_tombstone_lookups() {
        let rows = vec![
            (row(1, ProcessInstanceState::Completed, false), ()),
            (row(2, ProcessInstanceState::Completed, false), ()),
            (row(3, ProcessInstanceState::Completed, false), ()),
        ];
        let (kept, unknown) = filter_deleted(rows, |k| match k {
            1 => Ok(false),
            2 => Ok(true),
            _ => Err("io"),
        });
        assert_eq!(kept.iter().map(|(r, _)| r.key).collect::<Vec<_>>(), vec![1]);
        assert_eq!(unknown, 1);
    }
}
