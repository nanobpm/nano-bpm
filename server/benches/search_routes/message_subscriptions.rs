//! `message_subscriptions` family routes (handlers in `server/src/search/message_subscriptions.rs`); see `mod.rs`.
//!
//! Unmigrated probes run the unbounded loader(s) the handler reads today.

use super::{SEARCH_BUDGET_MS, SearchRoute, full_load};

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchCorrelatedMessageSubscriptions",
        method: "POST",
        path: "/correlated-message-subscriptions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| {
            full_load(s.correlated_message_subscriptions().len() + s.process_instances().len())
        },
    },
    SearchRoute {
        operation_id: "searchMessageSubscriptions",
        method: "POST",
        path: "/message-subscriptions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        probe: |s| full_load(s.message_subscriptions().len() + s.process_instances().len()),
    },
];
