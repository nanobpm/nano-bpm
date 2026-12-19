//! Per-family search route handlers (ADR 0073, epic #3641).
//!
//! Every search/list REST handler lives in exactly one family module below, so
//! a family's migration onto the read-model query layer
//! (`nanobpmn_read_model::query`) edits only its own module and never
//! `main.rs`. `main.rs` declares this module and the generated API trait impl
//! (`stub_impls.rs`) dispatches to the `*_impl` methods, which are inherent
//! `impl ServerImpl` blocks defined here.
//!
//! Handler-to-family table (the authoritative copy is ADR 0073,
//! `docs/adr/0073-declarative-read-model-query-layer.md`; keep them in step):
//!
//! | module | handlers |
//! |---|---|
//! | [`jobs`] | `search_jobs_impl` |
//! | [`message_subscriptions`] | `search_message_subscriptions_impl`, `search_correlated_message_subscriptions_impl`, `matched_message_subscriptions` |
//! | [`decisions`] | `search_decision_instances_impl`, `search_decision_definitions_impl`, `search_decision_requirements_impl` |
//! | [`process`] | `search_process_instances_impl`, `search_process_definitions_impl` |
//! | [`element_instances`] | `search_element_instances_impl`, `search_element_instance_incidents_impl` (all cfg variants), `get_process_definition_statistics_impl`, `get_process_instance_statistics_impl` (flow-node statistics) |
//! | [`remaining`] | `search_incidents_impl`, `search_user_tasks_impl`, `search_variables_impl`, `search_resources_impl`, `search_cluster_variables_impl`, `search_audit_logs_impl`, `search_user_task_audit_logs_impl`, `search_agent_instance_history_impl`, `search_batch_operations_impl`, `search_batch_operation_items_impl` |
//! | [`agent_wait`] | `search_agent_instances_impl`, `search_element_instance_wait_states_impl`, `collect_wait_states` |
//!
//! Non-search loader callers (batch operations, instance collection,
//! get-by-key, incident resolution, the job/process statistics routes other
//! than the flow-node ones) deliberately stay where they are.

pub(crate) mod agent_wait;
pub(crate) mod decisions;
pub(crate) mod element_instances;
pub(crate) mod jobs;
pub(crate) mod message_subscriptions;
pub(crate) mod process;
pub(crate) mod remaining;

/// Every family module's source, for the source-scanning guards
/// (`bare_spawn_caller_guard`, `no_direct_engine_apply_guard`): handler code
/// moved out of `main.rs` must stay under the same guards.
#[cfg(test)]
pub(crate) const FAMILY_SOURCES: &[(&str, &str)] = &[
    ("agent_wait.rs", include_str!("agent_wait.rs")),
    ("decisions.rs", include_str!("decisions.rs")),
    ("element_instances.rs", include_str!("element_instances.rs")),
    ("jobs.rs", include_str!("jobs.rs")),
    (
        "message_subscriptions.rs",
        include_str!("message_subscriptions.rs"),
    ),
    ("process.rs", include_str!("process.rs")),
    ("remaining.rs", include_str!("remaining.rs")),
];

#[cfg(test)]
mod tests {
    /// `FAMILY_SOURCES` lists exactly the modules on disk, so a new family
    /// file cannot slip past the source-scanning guards.
    #[test]
    fn family_sources_cover_every_module_file() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/search");
        let mut on_disk: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".rs") && n != "mod.rs")
            .collect();
        on_disk.sort();
        let listed: Vec<String> = super::FAMILY_SOURCES
            .iter()
            .map(|(n, _)| (*n).to_owned())
            .collect();
        assert_eq!(listed, on_disk);
    }
}
