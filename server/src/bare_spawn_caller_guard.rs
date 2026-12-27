//! #2801 regression guard: a bare `tokio::spawn` does not inherit the
//! request's caller scope (ADR 0071), so a request-owned detached task that
//! uses one silently drops the caller's audit attribution. Request-owned work
//! spawns through `nano_server_storage::caller_scope::spawn`; this test pins
//! the production functions still allowed a bare `tokio::spawn`, each because
//! its task is internal work (routing, distribution, background loops) that
//! must run with NO caller, or because it carries the caller explicitly.

use super::no_direct_engine_apply_guard::offending_sites;

const ALLOWED: &[&str] = &[
    // Cross-partition routing pump, its supervision and re-drive: cluster
    // work a committed command triggers, never the requester's command.
    "ServerImpl::drive_subscription_routing",
    "ServerImpl::supervise_subscription_routing",
    "ServerImpl::redrive_failed_opens",
    "ServerImpl::spawn_failed_open_redrive",
    "ServerImpl::spawn_routing_if_needed",
    "ServerImpl::route_after_durable",
    // Resource deletion: the owner captures the caller and scopes only the
    // deciding `DeleteResource` with it (#2705); the attempt, fences, abort and
    // partition copies stay unattributed.
    "ServerImpl::delete_resource_local",
    "ServerImpl::abort_resource_deletion",
    "ServerImpl::distribute_resource_deletion_copy",
    // Identity commands: the caller is captured and scoped onto the
    // authoritative apply only; partition copies stay unattributed.
    "ServerImpl::apply_identity_command_local",
    // Deployment distribution received from a peer (no requester here).
    "ServerImpl::install_replicated_deployment",
    // Background loops and bootstrap: no request, so no caller.
    "ServerImpl::spawn_identity_bootstrap",
    // Start-up engine enforcement reconcile (#4083): no request, no caller.
    "ServerImpl::spawn_engine_enforcement",
    // Strict-mode watch (#4092): background loop, no caller.
    "ServerImpl::spawn_engine_enforcement_watch",
    "ServerImpl::spawn_seed_broadcast",
    // Non-Raft identity delivery pump (#2805): cluster work, no caller.
    "ServerImpl::request_identity_sync",
    "ServerImpl::spawn_raft_bootstrap",
    "ServerImpl::spawn_leader_durable_recovery",
    "ServerImpl::spawn_observer_learner_reconcile",
    "ServerImpl::spawn_promoted_observer_fence",
    "ServerImpl::spawn_observer_reconcile_loop",
    "ServerImpl::spawn_observer_definition_mirror",
    "ServerImpl::spawn_pressure_gossip",
    "ServerImpl::spawn_background_reconcilers",
    "ServerImpl::spawn_background_reconcilers_with",
    "ServerImpl::spawn_release_retry_loop",
    "ServerImpl::signal_jobs_available_in",
    "spawn_storage_usage_sampler",
    "main",
    // A test inside a nested `#[cfg(test)]` module the scan does not skip.
    "second_pending_request_is_refused_not_parked",
];

fn is_bare_spawn(line: &str) -> bool {
    line.contains("tokio::spawn(") && !line.contains("caller_scope::spawn(")
}

#[test]
fn request_owned_tasks_spawn_through_the_caller_scope() {
    let offenders = {
        let mut offenders = offending_sites(include_str!("main.rs"), is_bare_spawn, ALLOWED);
        for (_, src) in crate::search::FAMILY_SOURCES
            .iter()
            .chain(crate::rest::AREA_SOURCES)
            .chain(&[("signal_broadcast.rs", include_str!("signal_broadcast.rs"))])
        {
            offenders.extend(offending_sites(src, is_bare_spawn, ALLOWED));
        }
        offenders
    };
    assert!(
        offenders.is_empty(),
        "bare `tokio::spawn` in non-allowlisted production function(s): {offenders:?}. \
         A task spawned on a request's behalf must use \
         `nano_server_storage::caller_scope::spawn` so its commands keep the caller \
         (#2801, ADR 0071). If the task is internal work that must run with no caller \
         (routing, distribution, a background loop), add the function to ALLOWED with \
         a reason."
    );
}

#[test]
fn bare_spawn_matcher_ignores_the_caller_scoped_helper() {
    assert!(is_bare_spawn("        tokio::spawn(async move {"));
    assert!(is_bare_spawn("let t = tokio::spawn(fut);"));
    assert!(!is_bare_spawn(
        "nano_server_storage::caller_scope::spawn(async move {"
    ));
}
