//! REST handlers split out of `main.rs` by API area (#3380, ADR 0064). Each
//! area module holds that area's `impl ServerImpl` handlers (the `*_impl`
//! methods the generated `stub_impls` delegate to) and their area-only
//! helpers; `main.rs` keeps wiring only. Tests for an area go in a sibling
//! `<area>_tests.rs` file, never inline.

mod batch_operations;
mod cluster_admin;
mod decisions;
mod elements;
mod incidents;
mod jobs;
mod messaging;
mod process_definitions;
mod process_instances;
mod resources;
mod user_tasks;

#[cfg(test)]
pub(crate) use cluster_admin::{
    CLUSTER_VARIABLE_MAX_METADATA_BYTES, EXPORTING_REVISION_REMINT_ATTEMPTS, PartitionLeaderHealth,
    PeerUsageError, cluster_status_up_decision, cluster_variable_internal, cluster_variable_result,
    collect_peer_usage_pages, exporting_fanout_remints, first_confirmed_probe,
    next_exporting_revision, parse_host_port, parse_stale_exporting_revision, status_probe_targets,
    unix_millis_now, usage_metrics_page_from_peer, usage_metrics_response,
};
#[cfg(test)]
pub(crate) use incidents::java_string_hash;
pub(crate) use jobs::JobChanges;
#[cfg(test)]
pub(crate) use jobs::{BEFORE_LOCK_END, BEFORE_PROJECTION, JobPark};
#[cfg(test)]
pub(crate) use messaging::conditional_start_instances;
#[cfg(test)]
pub(crate) use process_definitions::select_definition_versions;
#[cfg(test)]
pub(crate) use process_instances::{
    CallHierarchyNode, MigrateInstanceOutcome, ModifyInstanceOutcome, batch_state_filter_rejection,
    call_hierarchy_node_from_owner, modify_instructions_from_rest,
};
#[cfg(test)]
pub(crate) use resources::{
    DEPLOY_MODEL_CAPABILITY_UNAVAILABLE, DEPLOY_OWNERS_SATURATED, DEPLOY_RECEIVE_TASK_UNAVAILABLE,
    check_replication_event_sizes, deploy_error_status, deploy_error_title, deploy_problem,
    forward_deploy_response, tests::eventually,
};

#[cfg(test)]
mod tests;

/// Every area module's source, for the source-scanning guards
/// (`bare_spawn_caller_guard`, `no_direct_engine_apply_guard`): handler code
/// moved out of `main.rs` must stay under the same guards.
#[cfg(test)]
pub(crate) const AREA_SOURCES: &[(&str, &str)] = &[
    ("batch_operations.rs", include_str!("batch_operations.rs")),
    ("cluster_admin.rs", include_str!("cluster_admin.rs")),
    ("decisions.rs", include_str!("decisions.rs")),
    ("elements.rs", include_str!("elements.rs")),
    ("incidents.rs", include_str!("incidents.rs")),
    ("jobs.rs", include_str!("jobs.rs")),
    ("messaging.rs", include_str!("messaging.rs")),
    (
        "process_definitions.rs",
        include_str!("process_definitions.rs"),
    ),
    ("process_instances.rs", include_str!("process_instances.rs")),
    ("resources.rs", include_str!("resources.rs")),
    ("user_tasks.rs", include_str!("user_tasks.rs")),
];
