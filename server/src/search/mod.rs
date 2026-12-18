//! Per-family search route handlers (ADR 0072, epic #3641).
//!
//! Every search/list REST handler lives in exactly one family module below, so
//! a family's migration onto the read-model query layer
//! (`nanobpmn_read_model::query`) edits only its own module and never
//! `main.rs`. `main.rs` declares this module and the generated API trait impl
//! (`stub_impls.rs`) dispatches to the `*_impl` methods, which are inherent
//! `impl ServerImpl` blocks defined here.
//!
//! Handler-to-family table (the authoritative copy is ADR 0072,
//! `docs/adr/0072-declarative-read-model-query-layer.md`; keep them in step):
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
