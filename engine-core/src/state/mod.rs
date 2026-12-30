//! Engine working state, split into the data model ([`types`]) and the applier
//! ([`apply`]). This split breaks the `event ↔ state` cycle: [`crate::event`]
//! may depend on [`types`] but never on [`apply`]. Re-exports keep every
//! existing `crate::state::…` path resolving.

pub(crate) mod announce_count;
mod apply;
pub(crate) mod element_index;
pub(crate) mod ended_elements;
#[cfg(any(test, kani))]
mod kani_model;
#[cfg(kani)]
mod kani_proofs;
pub use apply::staged_output;
pub(crate) mod start_dispatch_dedup;
pub(crate) mod types;
pub mod usage;

pub use apply::{apply, apply_reporting};
pub use ended_elements::{EndedElement, EndedElements, RaftEntryId, ENDED_ELEMENTS_CAP};
pub use types::*;
pub use usage::{
    coverage_bound, json_str_len, OversizedUsagePage, UsageBucket, UsageLedger, UsageRecord,
    UsageTotals, COVERAGE_UNKNOWN, USAGE_BUCKET_MS, USAGE_METRICS_CAPABILITY,
};
