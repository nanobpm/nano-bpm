//! The search-route registry (epic #3641, ADR 0073 seam (e)).
//!
//! One file per handler family (the same seven names as `server/src/search/`)
//! lists every search/list route the family serves, with its latency budget
//! at nwf scale and an `expected_over_budget` flag. It is shared by path
//! (`#[path]`) between:
//!
//! * the benchmark runner `server/benches/search_routes.rs`, which runs each
//!   route's [`SearchRoute::probe`] against the nwf-scale fixture and fails on
//!   a route over budget unless it is `expected_over_budget`; and
//! * the parity test `server/tests/search_route_registry.rs`, which asserts the
//!   registered routes equal the server's search route set: the OpenAPI
//!   operations (`spec/*.yaml`, the source the generated router is built from)
//!   whose `*_impl` handler lives in a `server/src/search/` family module.
//!
//! A family migration edits only its own file here: it replaces the route's
//! probe with the query-layer read its handler now issues and flips
//! `expected_over_budget` to `false`.
#![allow(dead_code, reason = "each consumer uses a different subset")]

pub mod agent_wait;
pub mod decisions;
pub mod element_instances;
pub mod jobs;
pub mod message_subscriptions;
pub mod process;
pub mod remaining;

use nanobpmn_read_model::ReadStore;

/// The page size every probe returns (the REST default).
pub const PAGE: u64 = 100;

/// Budget of a paged search route at nwf scale.
pub const SEARCH_BUDGET_MS: u64 = 250;

/// What one probe run cost.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProbeOutcome {
    pub rows_scanned: u64,
    pub rows_returned: u64,
}

/// One registered search/list route.
#[derive(Clone, Copy, Debug)]
pub struct SearchRoute {
    /// OpenAPI `operationId`; also the `route` label of the per-route metrics.
    pub operation_id: &'static str,
    pub method: &'static str,
    /// OpenAPI path (without the `/v2` prefix).
    pub path: &'static str,
    /// Latency budget of one call at nwf scale.
    pub budget_ms: u64,
    /// The route still reads through an unbounded loader: its result is
    /// tracked, not failing. Its family migration flips this off.
    pub expected_over_budget: bool,
    /// The read the route's handler issues, run against the fixture.
    pub probe: fn(&ReadStore) -> ProbeOutcome,
}

/// A family's registry file.
pub struct Family {
    /// The `server/src/search/<name>.rs` module the routes' handlers live in.
    pub name: &'static str,
    pub routes: &'static [SearchRoute],
}

/// Every family, in module order.
pub const FAMILIES: &[Family] = &[
    Family {
        name: "agent_wait",
        routes: agent_wait::ROUTES,
    },
    Family {
        name: "decisions",
        routes: decisions::ROUTES,
    },
    Family {
        name: "element_instances",
        routes: element_instances::ROUTES,
    },
    Family {
        name: "jobs",
        routes: jobs::ROUTES,
    },
    Family {
        name: "message_subscriptions",
        routes: message_subscriptions::ROUTES,
    },
    Family {
        name: "process",
        routes: process::ROUTES,
    },
    Family {
        name: "remaining",
        routes: remaining::ROUTES,
    },
];

/// The outcome of an unmigrated route: its handler loads the whole table
/// (`rows` rows) and pages in memory.
pub fn full_load(rows: usize) -> ProbeOutcome {
    let rows = rows as u64;
    ProbeOutcome {
        rows_scanned: rows,
        rows_returned: rows.min(PAGE),
    }
}
