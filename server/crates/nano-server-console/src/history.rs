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

/// Runs a cold read on the blocking pool under an outer timeout. `None` when
/// the outer timeout fired (or the task failed): the caller reports it as a
/// timeout, never as an empty archive.
async fn run_cold<T: Send + 'static>(
    budget: ColdBudget,
    read: impl FnOnce(&ColdBudget) -> T + Send + 'static,
) -> Option<T> {
    let task = tokio::task::spawn_blocking(move || read(&budget));
    match tokio::time::timeout(budget.timeout.saturating_add(COLD_READ_GRACE), task).await {
        Ok(Ok(v)) => Some(v),
        _ => None,
    }
}

fn timed_out() -> Coverage {
    Coverage {
        truncated: Some(Truncation::Timeout),
        ..Coverage::default()
    }
}

/// Get-by-key fallback: `key` is not in the hot read model, so look it up in
/// the archive. `None` (404) when there is no archive or it does not hold the
/// key.
pub(crate) async fn archived_instance_detail(
    server: &dyn ConsoleServer,
    key: u64,
) -> Option<InstanceDetailDto> {
    let ColdSource::Dir(dir) = server.history_cold() else {
        return None;
    };
    let (found, coverage) = run_cold(ColdBudget::default(), move |b| {
        history_cold::find_instance(&dir, key, b)
    })
    .await
    .unwrap_or_else(|| (None, timed_out()));
    let Some((rec, at)) = found else {
        if !coverage.complete() {
            tracing::warn!(
                key,
                ?coverage,
                "archive lookup incomplete; reporting the instance as not found"
            );
        }
        return None;
    };
    let row = rec.process_instance_row()?;
    let mut instance = InstanceDto::from(&row);
    instance.archived = Some(ArchiveLocationDto::from(&at));
    let variables = rec
        .variable_rows()
        .into_iter()
        .map(|v| VariableDto {
            name: v.name,
            value: v.value,
            scope_key: v.scope_key.to_string(),
        })
        .collect();
    let incidents = rec
        .incident_rows()
        .into_iter()
        .map(|i| IncidentDto::from(&i))
        .collect();
    Some(InstanceDetailDto {
        instance,
        variables,
        // An archived instance is terminal: no live jobs or token positions.
        jobs: Vec::new(),
        incidents,
        active_elements: Vec::new(),
        called_instances: Vec::new(),
    })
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

/// Merges one page of hot and cold rows, newest (highest key) first. `hot` is
/// the hot side's first `offset + limit` rows (so every row of the page is
/// among them or among `cold`), `hot_total` its filtered total; `cold` must
/// already exclude keys the hot side holds. Pure, for unit tests.
fn merge_page(
    offset: usize,
    limit: usize,
    hot: Vec<ProcessInstanceRow>,
    hot_total: usize,
    cold: Vec<(ProcessInstanceRow, ArchivedAt)>,
) -> (Vec<InstanceDto>, usize) {
    let total = hot_total.saturating_add(cold.len());
    let mut all: Vec<(u64, InstanceDto)> = hot
        .iter()
        .map(|r| (r.key, InstanceDto::from(r)))
        .chain(cold.iter().map(|(r, at)| {
            let mut dto = InstanceDto::from(r);
            dto.archived = Some(ArchiveLocationDto::from(at));
            (r.key, dto)
        }))
        .collect();
    all.sort_by_key(|e| std::cmp::Reverse(e.0));
    let items = all
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|(_, d)| d)
        .collect();
    (items, total)
}

/// `GET /console/api/instances?include=archive` — one page over hot and
/// archived history, with a completeness notice. `state` must already be a
/// recognized console state (or `None` for no constraint).
pub async fn instances_with_archive(
    server: &dyn ConsoleServer,
    page: i64,
    page_size: i64,
    state: Option<String>,
    has_incident: Option<bool>,
    fetch: impl FnOnce(usize, usize) -> (Vec<ProcessInstanceRow>, usize),
) -> InstancePage {
    let page = page.max(0);
    let page_size = page_size.clamp(1, 500);
    let offset = usize::try_from(page.saturating_mul(page_size)).unwrap_or(usize::MAX);
    let limit = usize::try_from(page_size).unwrap_or(0);
    let (hot, hot_total) = fetch(0, offset.saturating_add(limit));
    let (cold, notice) = match server.history_cold() {
        ColdSource::Off => (
            Vec::new(),
            ArchiveCompletenessDto::not_available(
                "no history archive is configured (NANOBPMN_HISTORY_ARCHIVE_DIR)".to_string(),
            ),
        ),
        ColdSource::Unreadable(reason) => {
            (Vec::new(), ArchiveCompletenessDto::not_available(reason))
        }
        ColdSource::Dir(dir) => {
            let store = server.store().clone();
            let read = run_cold(ColdBudget::default(), move |b| {
                let mut rows = Vec::new();
                let mut undecodable = 0u64;
                let mut coverage = history_cold::scan(&dir, b, |rec, at| {
                    match rec.process_instance_row() {
                        Some(row) => {
                            if cold_row_matches(&row, state.as_deref(), has_incident)
                                // Hot wins: the two overlap until pruning commits.
                                && store.process_instance(row.key).is_none()
                            {
                                rows.push((row, at));
                            }
                        }
                        None => undecodable += 1,
                    }
                    ControlFlow::Continue(())
                });
                coverage.corrupt_records = coverage.corrupt_records.saturating_add(undecodable);
                (rows, coverage)
            })
            .await;
            let (rows, coverage) = read.unwrap_or_else(|| (Vec::new(), timed_out()));
            (rows, ArchiveCompletenessDto::from_coverage(&coverage))
        }
    };
    let (items, total) = merge_page(offset, limit, hot, hot_total, cold);
    InstancePage {
        items,
        total: i64::try_from(total).unwrap_or(i64::MAX),
        page,
        page_size,
        archive: Some(notice),
    }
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
        let (items, total) = merge_page(0, 3, hot, 2, cold);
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
    fn merge_pages_past_the_hot_rows() {
        let hot = vec![row(9, ProcessInstanceState::Active, false)];
        let cold = vec![(row(3, ProcessInstanceState::Completed, false), at(0))];
        let (items, total) = merge_page(1, 1, hot, 1, cold);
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
        assert!(r.is_none());
        assert!(started.elapsed() < std::time::Duration::from_secs(4));
    }
}
