//! `message_subscriptions` family routes (handlers in `server/src/search/message_subscriptions.rs`); see `mod.rs`.
//!
//! Probes run the query-layer read(s) the handler issues: the equality
//! filters pushed into SQL under the handler's candidate row budget (an
//! unfiltered search here, the widest the handler admits), then each
//! candidate's owning instance by primary key.

use nanobpmn_read_model::query::resources::message_subscriptions as layer;

use super::{SEARCH_BUDGET_MS, SearchRoute, outcome};

/// The handler's per-shard candidate budget (`CANDIDATE_BUDGET` in
/// `server/src/search/message_subscriptions.rs`).
const CANDIDATE_BUDGET: usize = 100_000;

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchCorrelatedMessageSubscriptions",
        method: "POST",
        path: "/correlated-message-subscriptions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: |s| {
            // A failing read must fail the benchmark, never pass as "no rows".
            let rows = s
                .with_read_conn(|c| layer::correlations(c, Vec::new(), CANDIDATE_BUDGET, false))
                .expect("correlated message subscriptions read");
            let joined = rows
                .iter()
                .filter(|r| s.process_instance(r.instance_key).is_some())
                .count();
            outcome(rows.len() + joined, joined)
        },
    },
    SearchRoute {
        operation_id: "searchMessageSubscriptions",
        method: "POST",
        path: "/message-subscriptions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: |s| {
            let open = s
                .with_read_conn(|c| layer::open_subscriptions(c, Vec::new(), CANDIDATE_BUDGET))
                .expect("message subscriptions read");
            let joined = open
                .rows
                .iter()
                .filter(|r| open.instances.contains_key(&r.instance_key))
                .count();
            outcome(open.rows.len() + joined, joined)
        },
    },
];
