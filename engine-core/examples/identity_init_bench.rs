//! Identity initialization benchmark (#2823): times
//! `IdentityCommand::Initialize` over 2.5k–20k configured grants on partition
//! 0. Initialization must stay linear in the number of grants (it once
//! rescanned every authorization per grant), so the per-grant cost should
//! stay flat as the grant count doubles; the run fails if 20k grants cost
//! more than 4x per grant what 2.5k grants cost.
//!
//! ```text
//! cargo run --release --example identity_init_bench
//! ```
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]
#![allow(
    clippy::disallowed_methods,
    reason = "non-production target: the apply-path purity lint (#1663) does not govern benchmark timing"
)]

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use nanobpmn_engine_core::identity::{
    AuthorizationResourceType, AuthorizationSpec, IdentityCommand, IdentityInitialization,
    IdentityState, OwnerType, PermissionType, ResourceMatcher,
};

fn init(grants: usize) -> IdentityInitialization {
    IdentityInitialization {
        authorizations: (0..grants)
            .map(|i| AuthorizationSpec {
                owner_type: OwnerType::Client,
                owner_id: format!("client-{}", i % 100),
                resource_type: AuthorizationResourceType::ProcessDefinition,
                resource: ResourceMatcher::Id(format!("process-{i}")),
                permissions: BTreeSet::from([PermissionType::ReadProcessDefinition]),
            })
            .collect(),
        ..Default::default()
    }
}

fn time(grants: usize) -> Duration {
    let command = IdentityCommand::Initialize(init(grants));
    let state = IdentityState::default();
    let mut best = Duration::MAX;
    for _ in 0..3 {
        let mut next = 0;
        let mut mint = || {
            next += 1;
            next
        };
        let start = Instant::now();
        let records = state
            .decide(&command, false, &mut mint)
            .expect("initialize");
        best = best.min(start.elapsed());
        assert!(records.len() > grants);
    }
    best
}

fn main() {
    let mut per_grant = Vec::new();
    for grants in [2_500, 5_000, 10_000, 20_000] {
        let t = time(grants);
        let ns = t.as_nanos() as f64 / grants as f64;
        println!("{grants:>6} grants: {t:>10.2?} ({ns:.0} ns/grant)");
        per_grant.push(ns);
    }
    let ratio = per_grant[3] / per_grant[0];
    println!("per-grant cost 20k / 2.5k: {ratio:.2}x");
    assert!(
        ratio < 4.0,
        "identity initialization is not linear: {ratio:.2}x"
    );
}
