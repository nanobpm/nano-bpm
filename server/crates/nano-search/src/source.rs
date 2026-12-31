//! The read-model row source a search pipeline reads from.
//!
//! The gateway answers from a sharded `nano-server-storage::ReadModel` (rows
//! concatenated across partitions); `engine-wasm` answers from its single
//! in-memory [`ReadStore`]. Both expose the same row queries, abstracted here so
//! every pipeline in this crate has ONE implementation over either store.

use nanobpmn_engine_core::Key;
use nanobpmn_read_model::query;
use nanobpmn_read_model::{
    AuditLogRow, ElementInstanceRow, FormRow, IncidentRow, JobRow, ProcessInstanceRow, ReadStore,
    ResourceMetaRow, RowPushdown, UserTaskRow, VariablePushdown, VariableRow,
};

/// The read-model queries the shared search/get pipelines need.
pub trait ReadSource {
    fn process_instance(&self, key: Key) -> Option<ProcessInstanceRow>;
    /// Total number of process instances (unfiltered), and whether there may be
    /// more: only a split store (ADR 0075) stops counting. Never waits for the
    /// writer: while it is busy this is the last committed export's count (#4392).
    fn instance_total(&self) -> (usize, bool);
    /// Whether the history is in files of its own (ADR 0075), so that a read
    /// can cost more than its page.
    fn is_split(&self) -> bool;
    /// Makes every read on this thread see one snapshot per split store until
    /// the guard is dropped (ADR 0075, Q5). Nothing on a store in one file.
    fn pin(&self) -> query::conn::Pins;
    /// [`Self::pin`] for a request that may read a whole table: it takes no
    /// connection an indexed read needs (#4392).
    fn pin_scan(&self) -> query::conn::Pins;
    /// Unfiltered newest-first (`key DESC`) page, bounded in the store.
    fn newest_process_instances(&self, offset: usize, limit: usize) -> Vec<ProcessInstanceRow>;
    /// Unfiltered oldest-first (`key ASC`) page, bounded in the store (#3103).
    fn oldest_process_instances(&self, offset: usize, limit: usize) -> Vec<ProcessInstanceRow>;
    /// The subset of `keys` whose instance's derived state is `Suspended`.
    fn suspended_among(&self, keys: &[Key]) -> Vec<Key>;
    fn variables_matching(&self, pushdown: &VariablePushdown) -> Vec<VariableRow>;
    /// Indexed candidate rows for a search (#1890): a superset of the rows the
    /// spec matcher admits, narrowed by `pushdown`'s equality predicates. The
    /// default (empty) pushdown admits every row; there is deliberately no
    /// separate full-table method (#4311).
    fn process_instances_matching(&self, pushdown: &RowPushdown) -> Vec<ProcessInstanceRow>;
    fn element_instances_matching(&self, pushdown: &RowPushdown) -> Vec<ElementInstanceRow>;
    fn jobs_matching(&self, pushdown: &RowPushdown) -> Vec<JobRow>;
    fn incidents_matching(&self, pushdown: &RowPushdown) -> Vec<IncidentRow>;
    fn user_tasks_matching(&self, pushdown: &RowPushdown) -> Vec<UserTaskRow>;
    /// The audit-log entries of `keys` (as the store's audit-log listing keys
    /// them), in no particular order; a key without an entry is skipped. The
    /// fetch phase of the audit-log searches on the query layer (#4138).
    fn audit_logs_by_keys(&self, keys: &[Key]) -> Vec<AuditLogRow>;
    /// The generic-resource metadata of `keys`, in no particular order; a
    /// key without a row is skipped. The fetch phase of `searchResources` on
    /// the query layer (#4139).
    fn resources_meta_by_keys(&self, keys: &[Key]) -> Vec<ResourceMetaRow>;
    fn form_by_key(&self, key: Key) -> Option<FormRow>;
    fn resource_by_key_meta(&self, key: Key) -> Option<ResourceMetaRow>;
    /// Phase 1 of a declarative search (ADR 0073): the page's keys in sort
    /// order under an explicit row budget, pushed down to SQL on every store
    /// (sharded gateway read model and engine-wasm's in-memory store alike).
    fn select_keys(
        &self,
        resource: &query::ResourceDecl,
        spec: &query::QuerySpec,
        opts: query::ReadOptions,
        residual: &mut query::conn::ResidualFn<'_>,
    ) -> Result<(query::Page<i64>, query::QueryStats), query::ReadModelError>;
}

/// Implements [`ReadSource`] for `$ty` by delegating each query to the
/// identically named inherent method of `$inner` (an expression over `$s`, the
/// `&self` binding). Exported so the gateway can implement it for a local
/// newtype over its sharded read model without restating the method list.
#[macro_export]
macro_rules! impl_read_source {
    ($ty:ty, |$s:ident| $inner:expr) => {
        impl $crate::source::ReadSource for $ty {
            fn process_instance(&self, key: u64) -> Option<$crate::readstore::ProcessInstanceRow> {
                let $s = self;
                $inner.process_instance(key)
            }
            fn instance_total(&self) -> (usize, bool) {
                let $s = self;
                $inner.instance_total()
            }
            fn is_split(&self) -> bool {
                let $s = self;
                $inner.is_split()
            }
            fn pin(&self) -> $crate::readstore::query::conn::Pins {
                let $s = self;
                $inner.pin()
            }
            fn pin_scan(&self) -> $crate::readstore::query::conn::Pins {
                let $s = self;
                $inner.pin_scan()
            }
            fn newest_process_instances(
                &self,
                offset: usize,
                limit: usize,
            ) -> Vec<$crate::readstore::ProcessInstanceRow> {
                let $s = self;
                $inner.newest_process_instances(offset, limit)
            }
            fn oldest_process_instances(
                &self,
                offset: usize,
                limit: usize,
            ) -> Vec<$crate::readstore::ProcessInstanceRow> {
                let $s = self;
                $inner.oldest_process_instances(offset, limit)
            }
            fn suspended_among(&self, keys: &[u64]) -> Vec<u64> {
                let $s = self;
                $inner.suspended_among(keys)
            }
            fn variables_matching(
                &self,
                pushdown: &$crate::readstore::VariablePushdown,
            ) -> Vec<$crate::readstore::VariableRow> {
                let $s = self;
                $inner.variables_matching(pushdown)
            }
            fn process_instances_matching(
                &self,
                pushdown: &$crate::readstore::RowPushdown,
            ) -> Vec<$crate::readstore::ProcessInstanceRow> {
                let $s = self;
                $inner.process_instances_matching(pushdown)
            }
            fn element_instances_matching(
                &self,
                pushdown: &$crate::readstore::RowPushdown,
            ) -> Vec<$crate::readstore::ElementInstanceRow> {
                let $s = self;
                $inner.element_instances_matching(pushdown)
            }
            fn jobs_matching(
                &self,
                pushdown: &$crate::readstore::RowPushdown,
            ) -> Vec<$crate::readstore::JobRow> {
                let $s = self;
                $inner.jobs_matching(pushdown)
            }
            fn incidents_matching(
                &self,
                pushdown: &$crate::readstore::RowPushdown,
            ) -> Vec<$crate::readstore::IncidentRow> {
                let $s = self;
                $inner.incidents_matching(pushdown)
            }
            fn user_tasks_matching(
                &self,
                pushdown: &$crate::readstore::RowPushdown,
            ) -> Vec<$crate::readstore::UserTaskRow> {
                let $s = self;
                $inner.user_tasks_matching(pushdown)
            }
            fn audit_logs_by_keys(&self, keys: &[u64]) -> Vec<$crate::readstore::AuditLogRow> {
                let $s = self;
                $inner.audit_logs_by_keys(keys)
            }
            fn resources_meta_by_keys(
                &self,
                keys: &[u64],
            ) -> Vec<$crate::readstore::ResourceMetaRow> {
                let $s = self;
                $inner.resources_meta_by_keys(keys)
            }
            fn form_by_key(&self, key: u64) -> Option<$crate::readstore::FormRow> {
                let $s = self;
                $inner.form_by_key(key)
            }
            fn resource_by_key_meta(&self, key: u64) -> Option<$crate::readstore::ResourceMetaRow> {
                let $s = self;
                $inner.resource_by_key_meta(key)
            }
            fn select_keys(
                &self,
                resource: &$crate::readstore::query::ResourceDecl,
                spec: &$crate::readstore::query::QuerySpec,
                opts: $crate::readstore::query::ReadOptions,
                residual: &mut $crate::readstore::query::conn::ResidualFn<'_>,
            ) -> Result<
                (
                    $crate::readstore::query::Page<i64>,
                    $crate::readstore::query::QueryStats,
                ),
                $crate::readstore::query::ReadModelError,
            > {
                let $s = self;
                $inner.select_keys(resource, spec, opts, residual)
            }
        }
    };
}

impl_read_source!(ReadStore, |s| s);

#[cfg(test)]
mod tests {
    use nanobpmn_read_model::query::{
        ColumnType, FieldDecl, Op, QuerySpec, ReadOptions, ResourceDecl, RowBudget,
    };

    use super::*;

    const JOBS_BY_KEY: ResourceDecl = ResourceDecl {
        name: "jobs",
        table: "jobs",
        key_column: "key",
        identity: &[],
        fields: &[FieldDecl {
            name: "jobKey",
            column: "key",
            ty: ColumnType::Key,
            ops: &[Op::Eq],
            sortable: true,
        }],
        prefix_guards: &[],
        seeds: &[],
        guards: &[],
    };

    /// The ADR 0073 phase-1 read is reachable through the shared source
    /// abstraction (the seam engine-wasm and the gateway both implement).
    fn keys_via_source(src: &dyn ReadSource) -> Vec<i64> {
        let spec = QuerySpec {
            limit: 10,
            ..QuerySpec::default()
        };
        let opts = ReadOptions {
            budget: RowBudget(100),
            explain: false,
            split: None,
        };
        let (page, stats) = src
            .select_keys(&JOBS_BY_KEY, &spec, opts, &mut |_, _, _| Ok(true))
            .unwrap();
        assert_eq!(stats.statements, 1);
        page.items
    }

    #[test]
    fn select_keys_runs_through_the_read_source() {
        let store = ReadStore::open(None).unwrap();
        assert!(keys_via_source(&store).is_empty());
    }
}
