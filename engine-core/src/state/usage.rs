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
//! Records are aggregated per [`USAGE_BUCKET_MS`] interval (Zeebe's default
//! usage-metrics export interval, `PT5M`) and per tenant, so the ledger grows
//! with elapsed time and distinct assignees, not with the instance count. A
//! query selects every bucket whose interval **start** lies within the
//! inclusive `[start, end]` window.
//!
//! Each partition keeps its own ledger. The gateway merges the partitions'
//! [`UsageTotals`] cluster-wide: counts add, and assignee sets union, so a
//! user assigned on two partitions counts once.

use std::collections::{BTreeMap, BTreeSet};

/// Width of one ledger interval, in milliseconds (5 minutes, Zeebe's default
/// `camunda.usage-metrics.export-interval`).
pub const USAGE_BUCKET_MS: u64 = 5 * 60 * 1000;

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
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct UsageLedger {
    pub buckets: BTreeMap<u64, BTreeMap<String, UsageBucket>>,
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
    /// Whether nothing was ever recorded (the snapshot then omits the ledger,
    /// so a usage-free snapshot keeps its exact pre-#3278 shape).
    pub fn is_empty(&self) -> bool {
        self.buckets.is_empty()
    }

    /// The start of the interval `at` falls in.
    pub fn bucket_of(at: u64) -> u64 {
        at - at % USAGE_BUCKET_MS
    }

    /// Records one usage `record` for `tenant` at logical instant `at`.
    pub fn record(&mut self, at: u64, tenant: &str, record: UsageRecord) {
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
    /// `[start, end]`, per tenant. Empty when `start > end`.
    pub fn totals(&self, start: u64, end: u64) -> UsageTotals {
        let mut totals = UsageTotals::default();
        if start > end {
            return totals;
        }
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_aggregate_per_interval_and_window_is_inclusive() {
        let mut ledger = UsageLedger::default();
        ledger.record(0, "<default>", UsageRecord::ProcessInstance);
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
        a.record(0, "<default>", UsageRecord::ProcessInstance);
        a.record(0, "<default>", UsageRecord::Assignee("ann".into()));
        let mut b = UsageLedger::default();
        b.record(0, "<default>", UsageRecord::ProcessInstance);
        b.record(0, "<default>", UsageRecord::Assignee("ann".into()));
        b.record(0, "t2", UsageRecord::Assignee("bob".into()));
        let mut totals = a.totals(0, u64::MAX);
        totals.merge(&b.totals(0, u64::MAX));
        let overall = totals.overall();
        assert_eq!(overall.process_instances, 2);
        assert_eq!(overall.assignees.len(), 2, "ann counts once cluster-wide");
        totals.retain_tenant("t2");
        assert_eq!(totals.overall().process_instances, 0);
        assert_eq!(totals.overall().assignees.len(), 1);
    }
}
