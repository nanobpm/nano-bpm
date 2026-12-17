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
//! record or one written during a rolling upgrade). A window starting before
//! the coverage start is still answered, but flagged
//! [`UsageTotals::incomplete`]; there is no journal backfill.
//!
//! Each partition keeps its own ledger. The gateway merges the partitions'
//! [`UsageTotals`] cluster-wide: counts add, and assignee sets union, so a
//! user assigned on two partitions counts once.

use std::collections::{BTreeMap, BTreeSet};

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
    pub buckets: BTreeMap<u64, BTreeMap<String, UsageBucket>>,
    /// The bucket-aligned instant (ms) from which this ledger holds every
    /// usage record: `0` for a ledger that saw its partition's whole history,
    /// [`COVERAGE_UNKNOWN`] while no such instant is known. Only moves
    /// forward (see the module docs).
    #[cfg_attr(feature = "serde", serde(default))]
    pub coverage_starts_at: u64,
}

impl Default for UsageLedger {
    /// A fresh partition's ledger: it sees every event from the start, so its
    /// coverage starts at `0`.
    fn default() -> Self {
        Self {
            buckets: BTreeMap::new(),
            coverage_starts_at: 0,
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
    /// the history it summarises was never recorded, so coverage is unknown
    /// until the next recorded usage.
    pub fn unknown_coverage() -> Self {
        Self {
            buckets: BTreeMap::new(),
            coverage_starts_at: COVERAGE_UNKNOWN,
        }
    }

    /// The start of the interval `at` falls in.
    pub fn bucket_of(at: u64) -> u64 {
        at - at % USAGE_BUCKET_MS
    }

    /// Records one usage `record` for `tenant` at logical instant `at`.
    ///
    /// `at == 0` is an **untimed** record (an assignment journalled without
    /// `assigned_at`): it cannot be placed in a bucket, so it is not counted
    /// and the coverage becomes unknown. The next timed record re-establishes
    /// coverage after its own bucket (the untimed one may share that bucket).
    pub fn record(&mut self, at: u64, tenant: &str, record: UsageRecord) {
        if at == 0 {
            self.coverage_starts_at = COVERAGE_UNKNOWN;
            return;
        }
        if self.coverage_starts_at == COVERAGE_UNKNOWN {
            self.coverage_starts_at = Self::bucket_of(at).saturating_add(USAGE_BUCKET_MS);
        }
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
    /// review). The first page (`after == None`) carries every tenant's counts
    /// plus the coverage flags; every page carries the assignees strictly
    /// after the `(tenant, assignee)` cursor, in order, until their encoded
    /// size would pass `budget_bytes` (at least one per page, so paging always
    /// progresses). Returns the page and the cursor of the next one (`None`
    /// once every assignee was sent). [`Self::merge`]-ing every page in order
    /// rebuilds `self` exactly: later pages add no counts, and the coverage
    /// fields merge idempotently.
    pub fn assignee_page(
        &self,
        after: Option<&(String, String)>,
        budget_bytes: usize,
    ) -> (UsageTotals, Option<(String, String)>) {
        let mut page = UsageTotals {
            tenants: BTreeMap::new(),
            incomplete: self.incomplete,
            coverage_starts_at: self.coverage_starts_at,
        };
        if after.is_none() {
            for (tenant, bucket) in &self.tenants {
                let into = page.tenants.entry(tenant.clone()).or_default();
                into.process_instances = bucket.process_instances;
                into.decision_instances = bucket.decision_instances;
            }
        }
        let mut used = 0usize;
        let mut last: Option<(String, String)> = None;
        for (tenant, bucket) in &self.tenants {
            if after.is_some_and(|(t, _)| tenant < t) {
                continue;
            }
            for assignee in &bucket.assignees {
                if after.is_some_and(|(t, a)| tenant == t && assignee <= a) {
                    continue;
                }
                // JSON quoting + separator, and the tenant key it may open.
                let cost = assignee
                    .len()
                    .saturating_add(tenant.len())
                    .saturating_add(16);
                if last.is_some() && used.saturating_add(cost) > budget_bytes {
                    return (page, last);
                }
                used = used.saturating_add(cost);
                page.tenants
                    .entry(tenant.clone())
                    .or_default()
                    .assignees
                    .insert(assignee.clone());
                last = Some((tenant.clone(), assignee.clone()));
            }
        }
        (page, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #3357 review: paging the assignees under a byte budget, then merging
    /// every page, rebuilds the totals exactly; each page stays near the
    /// budget and only the first carries counts.
    #[test]
    fn assignee_pages_merge_back_to_the_totals() {
        let mut ledger = UsageLedger::default();
        for i in 0..500 {
            let tenant = if i % 3 == 0 { "t1" } else { "<default>" };
            ledger.record(1, tenant, UsageRecord::Assignee(format!("user-{i:04}")));
        }
        ledger.record(1, "t2", UsageRecord::ProcessInstance);
        ledger.record(1, "t1", UsageRecord::DecisionInstance);
        let totals = ledger.totals(0, u64::MAX);
        for budget in [0usize, 1, 40, 1000, 1 << 20] {
            let mut merged = UsageTotals::default();
            let mut after = None;
            let mut pages = 0;
            loop {
                let (page, next) = totals.assignee_page(after.as_ref(), budget);
                if pages > 0 {
                    assert_eq!(page.overall().process_instances, 0);
                    assert_eq!(page.overall().decision_instances, 0);
                }
                let sent = page.overall().assignees.len();
                assert!(sent >= 1 || next.is_none(), "every page progresses");
                assert!(sent <= 1 || sent * 27 <= budget, "page stays in budget");
                merged.merge(&page);
                pages += 1;
                assert!(pages <= 501, "paging terminates");
                match next {
                    Some(c) => after = Some(c),
                    None => break,
                }
            }
            assert_eq!(merged, totals, "budget {budget}");
        }
    }

    #[test]
    fn records_aggregate_per_interval_and_window_is_inclusive() {
        let mut ledger = UsageLedger::default();
        ledger.record(1, "<default>", UsageRecord::ProcessInstance);
        ledger.record(
            USAGE_BUCKET_MS - 1,
            "<default>",
            UsageRecord::ProcessInstance,
        );
        ledger.record(USAGE_BUCKET_MS, "<default>", UsageRecord::DecisionInstance);
        ledger.record(USAGE_BUCKET_MS, "t1", UsageRecord::Assignee("ann".into()));
        ledger.record(
            2 * USAGE_BUCKET_MS,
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
        a.record(1, "<default>", UsageRecord::ProcessInstance);
        a.record(1, "<default>", UsageRecord::Assignee("ann".into()));
        let mut b = UsageLedger::default();
        b.record(1, "<default>", UsageRecord::ProcessInstance);
        b.record(1, "<default>", UsageRecord::Assignee("ann".into()));
        b.record(1, "t2", UsageRecord::Assignee("bob".into()));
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
        ledger.record(3_000_007, "<default>", UsageRecord::ProcessInstance);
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
    fn restored_pre_ledger_snapshot_is_incomplete_until_new_usage() {
        let mut ledger = UsageLedger::unknown_coverage();
        assert!(ledger.totals(0, u64::MAX - 1).incomplete);
        ledger.record(
            5 * USAGE_BUCKET_MS + 7,
            "<default>",
            UsageRecord::ProcessInstance,
        );
        assert_eq!(ledger.coverage_starts_at, 6 * USAGE_BUCKET_MS);
        assert!(ledger.totals(5 * USAGE_BUCKET_MS, u64::MAX).incomplete);
        let after = ledger.totals(6 * USAGE_BUCKET_MS, u64::MAX);
        assert!(!after.incomplete);
        assert_eq!(after.coverage_starts_at, 6 * USAGE_BUCKET_MS);
    }

    #[test]
    fn untimed_assignment_is_not_counted_and_moves_coverage_forward() {
        let mut ledger = UsageLedger::default();
        ledger.record(USAGE_BUCKET_MS, "<default>", UsageRecord::ProcessInstance);
        ledger.record(0, "<default>", UsageRecord::Assignee("ann".into()));
        assert_eq!(ledger.coverage_starts_at, COVERAGE_UNKNOWN);
        let window = ledger.totals(0, u64::MAX - 1);
        assert!(window.incomplete);
        assert!(
            window.overall().assignees.is_empty(),
            "never placed in 1970"
        );
        ledger.record(
            3 * USAGE_BUCKET_MS,
            "<default>",
            UsageRecord::Assignee("bob".into()),
        );
        assert_eq!(ledger.coverage_starts_at, 4 * USAGE_BUCKET_MS);
        assert!(ledger.totals(USAGE_BUCKET_MS, u64::MAX).incomplete);
        assert!(!ledger.totals(4 * USAGE_BUCKET_MS, u64::MAX).incomplete);
    }

    #[test]
    fn merge_is_incomplete_if_any_part_is_and_takes_the_latest_coverage() {
        let fresh = UsageLedger::default().totals(0, 10);
        let mut restored = UsageLedger::unknown_coverage();
        restored.record(USAGE_BUCKET_MS, "<default>", UsageRecord::ProcessInstance);
        let mut merged = fresh.clone();
        merged.merge(&restored.totals(0, 10));
        assert!(merged.incomplete);
        assert_eq!(merged.coverage_starts_at, 2 * USAGE_BUCKET_MS);
        let mut complete = fresh.clone();
        complete.merge(&restored.totals(2 * USAGE_BUCKET_MS, 3 * USAGE_BUCKET_MS));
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
