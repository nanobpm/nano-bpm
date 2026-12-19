//! `message_subscriptions` family routes (handlers in `server/src/search/message_subscriptions.rs`); see `mod.rs`.
//!
//! Unmigrated probes run the unbounded loader(s) the handler reads today.

use super::{SEARCH_BUDGET_MS, SearchRoute, outcome};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchCorrelatedMessageSubscriptions",
        method: "POST",
        path: "/correlated-message-subscriptions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| {
            let matched = s.correlated_message_subscriptions().len();
            outcome(matched + s.process_instances().len(), matched)
        },
    },
    SearchRoute {
        operation_id: "searchMessageSubscriptions",
        method: "POST",
        path: "/message-subscriptions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| {
            let matched = s.message_subscriptions().len();
            outcome(matched + s.process_instances().len(), matched)
        },
    },
];
