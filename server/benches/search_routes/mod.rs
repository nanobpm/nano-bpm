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
//! A probe that returns no rows (an unpopulated fixture table, or a handler
//! read the `ReadStore`-only fixture cannot reach: see [`unbenchmarked`]) is
//! reported as unbenchmarked, not as a budget result.
//!
//! A family migration edits only its own file here: it replaces the route's
//! probe with the query-layer read its handler now issues and flips
//! `expected_over_budget` to `false`.
#![allow(dead_code, reason = "each consumer uses a different subset")]

/// The nwf-scale fixture the probes run against, owned here so the probes'
/// keys derive from it (shared by path, as the read-model smoke test does).
#[path = "../../../read-model/benches/fixture/mod.rs"]
pub mod fixture;

/// The fixture rows the scoped probes address, derived from [`fixture`].
pub mod fixture_keys {
    use super::fixture;

    /// Process instance 0: element instances `i` with `i % process_instances == 0`.
    pub const PROCESS_INSTANCE: u64 = fixture::PI_BASE as u64;
    /// The definition key process instance 0 references (version 1 of
    /// definition 0).
    pub const PROCESS_DEFINITION: u64 = fixture::DEFINITION_KEY_BASE;
    /// Agent instance 0, with `history_turns` committed history turns.
    pub const AGENT_INSTANCE: u64 = fixture::AGENT_BASE as u64;
    /// The first audited user task.
    pub const USER_TASK: u64 = fixture::USER_TASK_BASE as u64;
}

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

/// The outcome of a route whose handler read `scanned` rows (every table it
/// touched, auxiliary lookups included) to produce `matched` result rows,
/// paged to [`PAGE`]. The two are kept apart: an auxiliary read (e.g. the
/// process instances a subscription search joins against) is cost, never
/// result.
pub fn outcome(scanned: usize, matched: usize) -> ProbeOutcome {
    ProbeOutcome {
        rows_scanned: scanned as u64,
        rows_returned: (matched as u64).min(PAGE),
    }
}

/// An unmigrated route whose handler loads its whole result table (`rows`)
/// and pages in memory.
pub fn full_load(rows: usize) -> ProbeOutcome {
    outcome(rows, rows)
}

/// The probe of a route this `ReadStore`-only fixture cannot exercise (its
/// handler reads a store the fixture does not build). It returns no rows, so
/// the runner reports the route as unbenchmarked rather than as in budget.
pub fn unbenchmarked(_: &ReadStore) -> ProbeOutcome {
    ProbeOutcome::default()
}

impl ProbeOutcome {
    /// A probe that returned no rows ran against an empty (unpopulated)
    /// fixture table or could not reach the handler's read: its latency says
    /// nothing about the route, so it is reported as unbenchmarked, never as a
    /// latency-budget result, and never chosen as the concurrent-load route.
    pub fn is_benchmarked(&self) -> bool {
        self.rows_returned > 0
    }
}
