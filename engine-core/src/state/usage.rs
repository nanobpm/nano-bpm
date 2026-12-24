//! The **usage ledger** (#3278): durable, timestamped usage records behind
//! `GET /v2/system/usage-metrics`.
//!
//! Zeebe counts three usage metrics: started **root** process instances
//! (RPI), evaluated decision instances (EDI) and distinct task users (TU, the
//! assignees of user tasks). It derives them from persisted usage records, so
//! the counts survive retention and pruning of the instances themselves. This
//! ledger does the same: the applier folds the [`crate::Event`]s that create
//! usage into per-interval buckets that live in [`super::State`]. The buckets
//! are carried by every snapshot and rebuilt by journal replay, and nothing
//! that deletes instance history (`ProcessInstanceHistoryDeleted`,
//! `DecisionInstanceDeleted`, retention) touches them.
//!
//! Records are aggregated per [`USAGE_BUCKET_MS`] interval (one minute) and
//! per tenant, so the ledger grows with elapsed time and distinct assignees,
//! not with the instance count. A query selects every bucket whose interval
//! **start** lies within the inclusive `[start, end]` window: the window's
//! edges are effectively rounded to the minute, the documented granularity of
//! `getUsageMetrics` (Zeebe itself aggregates per export interval).
//!
//! **Coverage.** The ledger records where its history is complete
//! ([`UsageLedger::coverage_starts_at`]). Usage that happened before it cannot
//! be counted: it was folded by a pre-#3278 release (an older snapshot carries
//! no ledger, and recovery replays only the journal suffix after it), or it is
//! an assignment journalled without a timestamp (`assigned_at` `0`, a legacy
//! record or one written during a rolling upgrade). Logical time may roll
//! back, so the instant of such missing usage is unbounded and coverage then
//! stays unknown for good. A window starting before
//! the coverage start is still answered, but flagged
//! [`UsageTotals::incomplete`]; there is no journal backfill.
//!
//! Each partition keeps its own ledger. The gateway merges the partitions'
//! [`UsageTotals`] cluster-wide: counts add, and assignee sets union, so a
//! user assigned on two partitions counts once.

use std::collections::{BTreeMap, BTreeSet};

use crate::shared_map::SharedMap;

/// Width of one ledger interval, in milliseconds (1 minute): the granularity
/// of a `getUsageMetrics` window, and the bound on the ledger's memory.
pub const USAGE_BUCKET_MS: u64 = 60 * 1000;

/// [`UsageLedger::coverage_starts_at`] when no instant is known from which the
/// ledger is complete: every window is then incomplete.
pub const COVERAGE_UNKNOWN: u64 = u64::MAX;

/// The usage recorded for one tenant in one interval.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct UsageBucket {
    /// Root process instances started (RPI).
    #[cfg_attr(feature = "serde", serde(default))]
    pub process_instances: u64,
    /// Decision instances evaluated successfully (EDI).
    #[cfg_attr(feature = "serde", serde(default))]
    pub decision_instances: u64,
    /// Distinct user-task assignees (TU).
    #[cfg_attr(feature = "serde", serde(default))]
    pub assignees: BTreeSet<String>,
}

/// One partition's usage ledger: interval start (ms) → tenant → usage.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct UsageLedger {
    /// Structurally shared (#3357 review): the ledger is never pruned, so a
    /// snapshot capture clones it in O(1) instead of deep-copying every
    /// retained bucket. Serializes exactly like a `BTreeMap`.
    pub buckets: SharedMap<u64, BTreeMap<String, UsageBucket>>,
    /// The bucket-aligned instant (ms) from which this ledger holds every
    /// usage record: `0` for a ledger that saw its partition's whole history,
    /// [`COVERAGE_UNKNOWN`] while no such instant is known. Only moves
    /// forward (see the module docs).
    #[cfg_attr(feature = "serde", serde(default))]
    pub coverage_starts_at: u64,
    /// An untimed record was folded: some usage has no known instant, so
    /// coverage stays [`COVERAGE_UNKNOWN`] (see [`Self::record`]).
    #[cfg_attr(feature = "serde", serde(default))]
    pub untimed_gap: bool,
}

impl Default for UsageLedger {
    /// A fresh partition's ledger: it sees every event from the start, so its
    /// coverage starts at `0`.
    fn default() -> Self {
        Self {
            buckets: SharedMap::default(),
            coverage_starts_at: 0,
            untimed_gap: false,
        }
    }
}

/// The kind of usage one event records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UsageRecord {
    /// A root process instance started.
    ProcessInstance,
    /// A decision instance was evaluated.
    DecisionInstance,
    /// A user task was assigned to this user.
    Assignee(String),
}

impl UsageLedger {
    /// The ledger a snapshot without one restores (a pre-#3278 snapshot):
    /// the history it summarises was never recorded and nothing bounds its
    /// instants, so coverage stays unknown for good (see [`Self::record`]).
    pub fn unknown_coverage() -> Self {
        Self {
            buckets: SharedMap::default(),
            coverage_starts_at: COVERAGE_UNKNOWN,
            untimed_gap: false,
        }
    }

    /// The start of the interval `at` falls in.
    pub fn bucket_of(at: u64) -> u64 {
        at - at % USAGE_BUCKET_MS
    }

    /// Records one usage `record` for `tenant` at logical instant `at`.
    ///
    /// `at == None` is an **untimed** record (a legacy assignment journalled
    /// without `assigned_at`): it cannot be placed in a bucket, so it is not
    /// counted and coverage becomes [`COVERAGE_UNKNOWN`]. `Some(0)` is a valid
    /// instant (a fresh engine's clock starts at 0) and is counted (#3357).
    ///
    /// [`COVERAGE_UNKNOWN`] is **permanent** (#3357 review): logical time may
    /// roll back (`plan_command_at` permits decreasing timestamps), so no
    /// later timed record bounds the instant of usage the ledger is missing,
    /// whether that is an untimed assignment or the unrecorded history of a
    /// pre-ledger snapshot ([`Self::unknown_coverage`]). A minute-2 start
    /// after a missing minute-100 start must not make minute 100 look
    /// complete. New usage is still counted; only the complete flag is lost.
    pub fn record(&mut self, at: Option<u64>, tenant: &str, record: UsageRecord) {
        let Some(at) = at else {
            self.coverage_starts_at = COVERAGE_UNKNOWN;
            self.untimed_gap = true;
            return;
        };
        let bucket = self
            .buckets
            .entry(Self::bucket_of(at))
            .or_default()
            .entry(tenant.to_string())
            .or_default();
        match record {
            UsageRecord::ProcessInstance => {
                bucket.process_instances = bucket.process_instances.saturating_add(1)
            }
            UsageRecord::DecisionInstance => {
                bucket.decision_instances = bucket.decision_instances.saturating_add(1)
            }
            UsageRecord::Assignee(user) => {
                bucket.assignees.insert(user);
            }
        }
    }

    /// The usage of every interval starting within the inclusive window
    /// `[start, end]`, per tenant, flagged [`UsageTotals::incomplete`] when the
    /// window starts before this ledger's coverage. Empty (and complete) when
    /// `start > end`.
    pub fn totals(&self, start: u64, end: u64) -> UsageTotals {
        let mut totals = UsageTotals::default();
        if start > end {
            return totals;
        }
        totals.coverage_starts_at = self.coverage_starts_at;
        totals.incomplete = start < self.coverage_starts_at;
        for tenants in self.buckets.range(start..=end).map(|(_, t)| t) {
            for (tenant, bucket) in tenants {
                totals.add(tenant, bucket);
            }
        }
        totals
    }
}

/// Usage totals per tenant over a window, mergeable across partitions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct UsageTotals {
    pub tenants: BTreeMap<String, UsageBucket>,
    /// The window reaches into history some merged ledger cannot count (see
    /// the module docs): the counts may be too small.
    #[cfg_attr(feature = "serde", serde(default))]
    pub incomplete: bool,
    /// The latest coverage start of the merged ledgers: from this instant on
    /// every one of them is complete ([`COVERAGE_UNKNOWN`] when one has no
    /// known coverage).
    #[cfg_attr(feature = "serde", serde(default))]
    pub coverage_starts_at: u64,
}

impl UsageTotals {
    /// Folds one tenant's `bucket` in: counts add, assignees union.
    pub fn add(&mut self, tenant: &str, bucket: &UsageBucket) {
        let into = self.tenants.entry(tenant.to_string()).or_default();
        into.process_instances = into
            .process_instances
            .saturating_add(bucket.process_instances);
        into.decision_instances = into
            .decision_instances
            .saturating_add(bucket.decision_instances);
        into.assignees.extend(bucket.assignees.iter().cloned());
    }

    /// Merges another partition's (or node's) totals into these.
    pub fn merge(&mut self, other: &UsageTotals) {
        self.incomplete |= other.incomplete;
        self.coverage_starts_at = self.coverage_starts_at.max(other.coverage_starts_at);
        for (tenant, bucket) in &other.tenants {
            self.add(tenant, bucket);
        }
    }

    /// Restricts the totals to one tenant (the REST `tenantId` filter).
    pub fn retain_tenant(&mut self, tenant: &str) {
        self.tenants.retain(|t, _| t == tenant);
    }

    /// The cluster-wide total over every tenant: assignees are distinct across
    /// tenants, as Zeebe's TU count is.
    pub fn overall(&self) -> UsageBucket {
        let mut all = UsageBucket::default();
        for bucket in self.tenants.values() {
            all.process_instances = all
                .process_instances
                .saturating_add(bucket.process_instances);
            all.decision_instances = all
                .decision_instances
                .saturating_add(bucket.decision_instances);
            all.assignees.extend(bucket.assignees.iter().cloned());
        }
        all
    }

    /// The number of tenants with any recorded usage (`activeTenants`).
    pub fn active_tenants(&self) -> u64 {
        self.tenants
            .values()
            .filter(|b| {
                b.process_instances > 0 || b.decision_instances > 0 || !b.assignees.is_empty()
            })
            .count() as u64
    }

    /// One page of these totals for a transport-bounded peer reply (#3357
    /// review). Every page carries the coverage flags; tenants and their
    /// assignees are paged together by one `(tenant, assignee)` cursor, so
    /// neither many tenants nor many assignees can outgrow a page.
    ///
    /// A tenant's counts travel on the page that first opens it, together
    /// with at least its first assignee (if it has any), so the cursor always
    /// names the last item sent: `(tenant, assignee)`, or `(tenant, "")` for a
    /// tenant without assignees whose counts were sent. A page resumed at the
    /// cursor's tenant never re-sends its counts.
    ///
    /// The budget is charged with the **complete encoded page**: the exact
    /// JSON-escaped size of every string ([`json_str_len`]), the per-tenant
    /// and envelope overhead, and the cursor the page will return. A page
    /// fills up to `budget_bytes`; its first item may take it up to
    /// `hard_limit_bytes` (so paging always progresses), and a page that
    /// cannot carry even one item within `hard_limit_bytes` is an
    /// [`OversizedUsagePage`] error, never an oversized reply. Skipping the
    /// already-sent prefix is a B-tree range seek, not a rescan.
    ///
    /// Returns the page and the cursor of the next one (`None` once
    /// everything was sent). [`Self::merge`]-ing every page in order rebuilds
    /// `self` exactly: each tenant's counts are sent once, and the coverage
    /// fields merge idempotently.
    pub fn assignee_page(
        &self,
        after: Option<&(String, String)>,
        budget_bytes: usize,
        hard_limit_bytes: usize,
    ) -> Result<(UsageTotals, Option<(String, String)>), OversizedUsagePage> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let mut page = UsageTotals {
            tenants: BTreeMap::new(),
            incomplete: self.incomplete,
            coverage_starts_at: self.coverage_starts_at,
        };
        let mut used = PAGE_ENVELOPE_BYTES;
        let mut sent_any = false;
        let mut last: Option<(String, String)> = None;
        let tenant_lo = match after {
            Some((t, _)) => Included(t.as_str()),
            None => Unbounded,
        };
        for (tenant, bucket) in self.tenants.range::<str, _>((tenant_lo, Unbounded)) {
            // Counts were already sent for the cursor's own tenant.
            let resumed = matches!(after, Some((t, _)) if t == tenant);
            let mut assignees = match after {
                Some((t, a)) if t == tenant => bucket
                    .assignees
                    .range::<str, _>((Excluded(a.as_str()), Unbounded)),
                _ => bucket.assignees.range::<str, _>((Unbounded, Unbounded)),
            };
            let mut next_assignee = assignees.next();
            if resumed && next_assignee.is_none() {
                continue;
            }
            loop {
                // The item: the tenant entry if this page opens it, plus the
                // next assignee if any; and the cursor if the page ends here.
                let opens_tenant = !page.tenants.contains_key(tenant);
                let mut cost = 0usize;
                if opens_tenant {
                    cost = tenant_entry_cost(tenant);
                }
                let assignee_str = next_assignee.map_or("", |a| a.as_str());
                if next_assignee.is_some() {
                    cost = cost
                        .saturating_add(json_str_len(assignee_str))
                        .saturating_add(1);
                } else if !opens_tenant {
                    break;
                }
                let cursor = json_str_len(tenant)
                    .saturating_add(json_str_len(assignee_str))
                    .saturating_add(CURSOR_OVERHEAD_BYTES);
                let total = used.saturating_add(cost).saturating_add(cursor);
                let limit = if sent_any {
                    budget_bytes
                } else {
                    hard_limit_bytes
                };
                if total > limit {
                    if !sent_any {
                        return Err(OversizedUsagePage { bytes: total });
                    }
                    return Ok((page, last));
                }
                used = used.saturating_add(cost);
                sent_any = true;
                let into = page.tenants.entry(tenant.clone()).or_default();
                if opens_tenant && !resumed {
                    into.process_instances = bucket.process_instances;
                    into.decision_instances = bucket.decision_instances;
                }
                last = Some((tenant.clone(), assignee_str.to_owned()));
                match next_assignee {
                    Some(a) => {
                        into.assignees.insert(a.clone());
                        next_assignee = assignees.next();
                        if next_assignee.is_none() {
                            break;
                        }
                    }
                    None => break,
                }
            }
        }
        Ok((page, None))
    }
}

/// A usage page that cannot carry even one item within the transport's hard
/// limit (#3357 review): reported as an error, never sent oversized.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OversizedUsagePage {
    /// The encoded size the smallest possible page would have had.
    pub bytes: usize,
}

impl std::fmt::Display for OversizedUsagePage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a usage page needs {} encoded bytes, over the transport limit",
            self.bytes
        )
    }
}

/// Encoded bytes of a page outside its tenants: the `tenants` / `incomplete`
/// / `coverage_starts_at` keys and values, the `next` key, braces.
const PAGE_ENVELOPE_BYTES: usize = 128;
/// Encoded bytes of the cursor around its two strings (`[ , ]`, `null`).
const CURSOR_OVERHEAD_BYTES: usize = 8;

/// Encoded bytes of one tenant entry around its assignees: the key, the
/// `process_instances` / `decision_instances` keys with 20-digit values, the
/// `assignees` key and the brackets and separators.
fn tenant_entry_cost(tenant: &str) -> usize {
    json_str_len(tenant).saturating_add(128)
}

/// The exact length of `s` as a JSON string literal, quotes included, under
/// serde_json's escaping: `"` `\\` and the short escapes take 2 bytes, every
/// other control character `\u00XX` 6, anything else its UTF-8 length.
pub fn json_str_len(s: &str) -> usize {
    let mut n = 2usize;
    for c in s.chars() {
        let w = match c {
            '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
            c if (c as u32) < 0x20 => 6,
            c => c.len_utf8(),
        };
        n = n.saturating_add(w);
    }
    n
}

#[cfg(test)]
mod tests {
    /// #3357 review: a pre-ledger snapshot's missing history (say a root
    /// start at minute 100) is unbounded under clock rollback, so a new start
    /// at minute 2 must not make a minute-100 window look complete.
    #[test]
    fn legacy_snapshot_then_rollback_never_reports_complete() {
        use super::*;
        let mut ledger = UsageLedger::unknown_coverage();
        ledger.record(
            Some(2 * USAGE_BUCKET_MS + 5),
            "t",
            UsageRecord::ProcessInstance,
        );
        let minute_100 = ledger.totals(100 * USAGE_BUCKET_MS, 101 * USAGE_BUCKET_MS);
        assert!(minute_100.incomplete, "zero starts reported as complete");
        assert_eq!(ledger.coverage_starts_at, COVERAGE_UNKNOWN);
        assert_eq!(
            ledger.totals(0, u64::MAX - 1).overall().process_instances,
            1,
            "new usage is still counted"
        );
    }

    /// #3357 review: a timed record after a clock rollback must not mark the
    /// untimed assignment's (unknown, possibly later) minute as complete.
    #[test]
    fn untimed_assignment_then_rollback_never_reports_complete() {
        let mut ledger = UsageLedger::default();
        ledger.record(Some(USAGE_BUCKET_MS), "t", UsageRecord::ProcessInstance);
        // Assigned (really) at minute 100, journalled untimed.
        ledger.record(None, "t", UsageRecord::Assignee("ann".into()));
        // Next timed record rolls the clock back to minute 2.
        ledger.record(Some(2 * USAGE_BUCKET_MS), "t", UsageRecord::ProcessInstance);
        let minute_100 = ledger.totals(100 * USAGE_BUCKET_MS, 101 * USAGE_BUCKET_MS);
        assert!(minute_100.incomplete, "zero assignees reported as complete");
        assert_eq!(ledger.coverage_starts_at, COVERAGE_UNKNOWN);
    }

    use super::*;

    /// Pages every assignee of `totals` under (`budget`, `hard`), checking
    /// each page progresses and fits, and returns the merge of every page.
    fn page_all(totals: &UsageTotals, budget: usize, hard: usize) -> UsageTotals {
        let mut merged = UsageTotals::default();
        let mut after: Option<(String, String)> = None;
        let mut pages = 0;
        loop {
            let (page, next) = totals
                .assignee_page(after.as_ref(), budget, hard)
                .expect("every assignee fits the hard limit");
            let sent = page
                .tenants
                .values()
                .map(|b| b.assignees.len().max(1))
                .sum::<usize>();
            assert!(sent >= 1 || next.is_none(), "every page progresses");
            #[cfg(feature = "serde")]
            {
                // The complete encoded frame (page + cursor) fits the limit.
                let wire = serde_json::json!({ "totals": page, "next": next });
                let bytes = serde_json::to_string(&wire).expect("encodes").len();
                let limit = if sent <= 1 { hard } else { budget };
                assert!(bytes <= limit, "page of {bytes} bytes over {limit}");
            }
            merged.merge(&page);
            pages += 1;
            assert!(pages <= 20_000, "paging terminates");
            match next {
                Some(c) => after = Some(c),
                None => return merged,
            }
        }
    }

    /// #3357 review: paging the assignees under a byte budget, then merging
    /// every page, rebuilds the totals exactly; each page stays within the
    /// budget and only the first carries counts.
    #[test]
    fn assignee_pages_merge_back_to_the_totals() {
        let mut ledger = UsageLedger::default();
        for i in 0..500 {
            let tenant = if i % 3 == 0 { "t1" } else { "<default>" };
            ledger.record(
                Some(1),
                tenant,
                UsageRecord::Assignee(format!("user-{i:04}")),
            );
        }
        ledger.record(Some(1), "t2", UsageRecord::ProcessInstance);
        ledger.record(Some(1), "t1", UsageRecord::DecisionInstance);
        let totals = ledger.totals(0, u64::MAX);
        for budget in [0usize, 1, 40, 1000, 1 << 20] {
            assert_eq!(
                page_all(&totals, budget, 1 << 20),
                totals,
                "budget {budget}"
            );
        }
    }

    /// #3357 review: the budget charges the JSON-escaped size, not the raw
    /// length — control characters expand six-fold — and the cursor.
    #[test]
    fn escaped_assignees_are_budgeted_by_encoded_size() {
        let mut ledger = UsageLedger::default();
        for i in 0..3 {
            let name = format!("{}{i}", "\u{1}".repeat(2000));
            ledger.record(Some(1), "<default>", UsageRecord::Assignee(name));
            ledger.record(
                Some(1),
                "t\"\\",
                UsageRecord::Assignee(format!("q\"{i}\\\n")),
            );
        }
        let totals = ledger.totals(0, u64::MAX);
        for budget in [0usize, 4096, 12_500, 30_000, 1 << 20] {
            assert_eq!(page_all(&totals, budget, 40_000), totals, "budget {budget}");
        }
    }

    /// #3357 review: an assignee too large for the hard limit fails the page
    /// explicitly instead of producing an oversized reply.
    #[test]
    fn an_oversized_assignee_is_an_error_not_an_oversized_page() {
        let mut ledger = UsageLedger::default();
        ledger.record(Some(1), "<default>", UsageRecord::Assignee("a".into()));
        ledger.record(
            Some(1),
            "<default>",
            UsageRecord::Assignee(format!("b{}", "\u{1}".repeat(1000))),
        );
        let totals = ledger.totals(0, u64::MAX);
        let (first, next) = totals.assignee_page(None, 0, 4000).expect("small first");
        assert_eq!(first.overall().assignees.len(), 1);
        let err = totals
            .assignee_page(next.as_ref(), 0, 4000)
            .expect_err("6 KB escaped assignee over a 4 KB limit");
        assert!(err.bytes > 4000);
    }

    /// #3357 adversarial review: tenant counts are paged by the same cursor,
    /// so a node with many (or long-named) tenants still answers under a
    /// small hard limit, and every tenant's counts arrive exactly once.
    #[test]
    fn many_tenants_page_under_a_small_hard_limit() {
        let mut ledger = UsageLedger::default();
        for i in 0..3000 {
            let tenant = format!("tenant-{i:05}-{}", "x".repeat(i % 50));
            ledger.record(Some(1), &tenant, UsageRecord::ProcessInstance);
            if i % 4 == 0 {
                ledger.record(Some(1), &tenant, UsageRecord::Assignee(format!("u{i}")));
                ledger.record(Some(1), &tenant, UsageRecord::Assignee(format!("v{i}")));
            }
            if i % 7 == 0 {
                ledger.record(Some(1), &tenant, UsageRecord::DecisionInstance);
            }
        }
        let totals = ledger.totals(0, u64::MAX);
        assert!(totals.assignee_page(None, 0, 4096).is_ok());
        for budget in [0usize, 600, 4096] {
            assert_eq!(page_all(&totals, budget, 4096), totals, "budget {budget}");
        }
    }

    #[test]
    fn json_str_len_matches_serde_json() {
        for s in [
            "",
            "plain",
            "\"\\",
            "\u{1}\u{1f}\u{8}\u{c}\n\r\t",
            "é€😀",
            "\u{7f}",
        ] {
            assert_eq!(
                json_str_len(s),
                serde_json::to_string(s).expect("encodes").len(),
                "{s:?}"
            );
        }
    }

    #[test]
    fn records_aggregate_per_interval_and_window_is_inclusive() {
        let mut ledger = UsageLedger::default();
        ledger.record(Some(1), "<default>", UsageRecord::ProcessInstance);
        ledger.record(
            Some(USAGE_BUCKET_MS - 1),
            "<default>",
            UsageRecord::ProcessInstance,
        );
        ledger.record(
            Some(USAGE_BUCKET_MS),
            "<default>",
            UsageRecord::DecisionInstance,
        );
        ledger.record(
            Some(USAGE_BUCKET_MS),
            "t1",
            UsageRecord::Assignee("ann".into()),
        );
        ledger.record(
            Some(2 * USAGE_BUCKET_MS),
            "t1",
            UsageRecord::Assignee("ann".into()),
        );
        assert_eq!(ledger.buckets.len(), 3);

        let all = ledger.totals(0, 2 * USAGE_BUCKET_MS);
        assert_eq!(all.tenants["<default>"].process_instances, 2);
        assert_eq!(all.tenants["<default>"].decision_instances, 1);
        assert_eq!(
            all.tenants["t1"].assignees.len(),
            1,
            "assignees are distinct"
        );
        assert_eq!(all.active_tenants(), 2);

        let first = ledger.totals(0, USAGE_BUCKET_MS - 1);
        assert_eq!(first.overall().process_instances, 2);
        assert_eq!(first.overall().decision_instances, 0);
        let edge = ledger.totals(USAGE_BUCKET_MS, USAGE_BUCKET_MS);
        assert_eq!(edge.overall().decision_instances, 1, "end is inclusive");
        assert!(
            ledger.totals(5, 1).tenants.is_empty(),
            "inverted window is empty"
        );
    }

    #[test]
    fn merge_adds_counts_and_unions_assignees() {
        let mut a = UsageLedger::default();
        a.record(Some(1), "<default>", UsageRecord::ProcessInstance);
        a.record(Some(1), "<default>", UsageRecord::Assignee("ann".into()));
        let mut b = UsageLedger::default();
        b.record(Some(1), "<default>", UsageRecord::ProcessInstance);
        b.record(Some(1), "<default>", UsageRecord::Assignee("ann".into()));
        b.record(Some(1), "t2", UsageRecord::Assignee("bob".into()));
        let mut totals = a.totals(0, u64::MAX);
        totals.merge(&b.totals(0, u64::MAX));
        let overall = totals.overall();
        assert_eq!(overall.process_instances, 2);
        assert_eq!(overall.assignees.len(), 2, "ann counts once cluster-wide");
        totals.retain_tenant("t2");
        assert_eq!(totals.overall().process_instances, 0);
        assert_eq!(totals.overall().assignees.len(), 1);
        assert!(!totals.incomplete, "fresh ledgers cover everything");
    }

    #[test]
    fn buckets_are_one_minute_and_window_edges_round_to_the_minute() {
        assert_eq!(USAGE_BUCKET_MS, 60_000);
        let mut ledger = UsageLedger::default();
        ledger.record(Some(3_000_007), "<default>", UsageRecord::ProcessInstance);
        assert_eq!(UsageLedger::bucket_of(3_000_007), 3_000_000);
        let bucket = UsageLedger::bucket_of(3_000_007);
        // Documented granularity: a window selects buckets by their start.
        assert_eq!(ledger.totals(bucket, bucket).overall().process_instances, 1);
        assert_eq!(
            ledger
                .totals(bucket + 1, bucket + USAGE_BUCKET_MS - 1)
                .overall()
                .process_instances,
            0
        );
    }

    #[test]
    fn restored_pre_ledger_snapshot_stays_incomplete_after_new_usage() {
        let mut ledger = UsageLedger::unknown_coverage();
        assert!(ledger.totals(0, u64::MAX - 1).incomplete);
        ledger.record(
            Some(5 * USAGE_BUCKET_MS + 7),
            "<default>",
            UsageRecord::ProcessInstance,
        );
        assert_eq!(ledger.coverage_starts_at, COVERAGE_UNKNOWN);
        let after = ledger.totals(6 * USAGE_BUCKET_MS, u64::MAX - 1);
        assert!(after.incomplete);
        assert_eq!(after.coverage_starts_at, COVERAGE_UNKNOWN);
    }

    #[test]
    fn untimed_assignment_is_not_counted_and_moves_coverage_forward() {
        let mut ledger = UsageLedger::default();
        ledger.record(
            Some(USAGE_BUCKET_MS),
            "<default>",
            UsageRecord::ProcessInstance,
        );
        ledger.record(None, "<default>", UsageRecord::Assignee("ann".into()));
        assert_eq!(ledger.coverage_starts_at, COVERAGE_UNKNOWN);
        let window = ledger.totals(0, u64::MAX - 1);
        assert!(window.incomplete);
        assert!(
            window.overall().assignees.is_empty(),
            "never placed in 1970"
        );
        ledger.record(
            Some(3 * USAGE_BUCKET_MS),
            "<default>",
            UsageRecord::Assignee("bob".into()),
        );
        // The untimed assignee's instant is unbounded: coverage stays unknown.
        assert_eq!(ledger.coverage_starts_at, COVERAGE_UNKNOWN);
        assert!(ledger.totals(4 * USAGE_BUCKET_MS, u64::MAX).incomplete);
    }

    #[test]
    fn merge_is_incomplete_if_any_part_is_and_takes_the_latest_coverage() {
        let fresh = UsageLedger::default().totals(0, 10);
        let mut later = UsageLedger {
            coverage_starts_at: 2 * USAGE_BUCKET_MS,
            ..UsageLedger::default()
        };
        later.record(
            Some(USAGE_BUCKET_MS),
            "<default>",
            UsageRecord::ProcessInstance,
        );
        let mut merged = fresh.clone();
        merged.merge(&later.totals(0, 10));
        assert!(merged.incomplete);
        assert_eq!(merged.coverage_starts_at, 2 * USAGE_BUCKET_MS);
        let mut complete = fresh.clone();
        complete.merge(&later.totals(2 * USAGE_BUCKET_MS, 3 * USAGE_BUCKET_MS));
        assert!(!complete.incomplete);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn a_state_without_a_ledger_restores_with_unknown_coverage() {
        #[derive(serde::Deserialize)]
        struct Holder {
            #[serde(default = "UsageLedger::unknown_coverage")]
            usage: UsageLedger,
        }
        let h: Holder = serde_json::from_str("{}").unwrap();
        assert_eq!(h.usage.coverage_starts_at, COVERAGE_UNKNOWN);
    }
}
