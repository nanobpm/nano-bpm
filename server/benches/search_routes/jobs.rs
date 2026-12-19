//! `jobs` family routes (handlers in `server/src/search/jobs.rs`); see `mod.rs`.
//!
//! Unmigrated probes run the unbounded loader(s) the handler reads today.

use super::{SEARCH_BUDGET_MS, SearchRoute, full_load};

pub const ROUTES: &[SearchRoute] = &[SearchRoute {
    operation_id: "searchJobs",
    method: "POST",
    path: "/jobs/search",
    budget_ms: SEARCH_BUDGET_MS,
    expected_over_budget: true,
    probe: |s| full_load(s.jobs().len()),
}];
