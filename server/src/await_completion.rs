//! The `awaitCompletion` wait of a create, on REST and on the stream. Kept out
//! of `main.rs` per the line ratchet (#3380).
//!
//! A member that has a read-model shard of the instance's partition observes
//! that shard. A member that has none, e.g. a voter that took the partition
//! over from its preferred leader (#4716), observes its replica engine.

use std::collections::{BTreeMap, HashMap};

use nano_server_storage::ended_watch::{Ended, EndedWatch, EndsHold};

use crate::*;

/// How long one wait may sleep before it looks again at which source serves the
/// partition: a promotion adds a shard, and a rebuilt or re-based replica may
/// never report an end that it skipped.
const RECHECK: Duration = Duration::from_secs(2);

/// Holds on the instance ends of the partitions this node replicates without a
/// read-model shard, by partition. Taken before an awaited create is proposed:
/// the instance can end, among any number of others, before the caller knows
/// the key to watch.
#[derive(Default)]
pub(crate) struct HeldEnds(BTreeMap<u64, EndsHold>);

impl ServerImpl {
    /// Takes the [`HeldEnds`] of an awaited create; none when it is not awaited.
    pub(crate) fn hold_instance_ends(&self, await_completion: bool) -> HeldEnds {
        if !await_completion {
            return HeldEnds::default();
        }
        HeldEnds(
            self.raft
                .all()
                .iter()
                .filter(|part| !self.store.owns_partition(part.partition_id))
                .map(|part| (part.partition_id, part.sm_engine().hold_instance_ends()))
                .collect(),
        )
    }

    /// Waits for a created instance to reach a terminal state, returning its
    /// root-scope variables (filtered by `fetch_variables` when non-empty) and
    /// whether it completed. On timeout it returns `(empty, false)`: the caller
    /// still gets a 200 with the key. An instance whose completion is known but
    /// whose variables are not is reported the same way, never as completed
    /// without variables. `held` was taken before the create, and is released
    /// once the wait can no longer miss the end.
    pub(crate) async fn await_process_completion(
        &self,
        instance_key: Key,
        fetch_variables: Option<&Vec<String>>,
        request_timeout: Option<i64>,
        held: HeldEnds,
    ) -> (HashMap<String, types::Object>, bool) {
        // requestTimeout is in ms; 0 / absent / negative => server default.
        let timeout_ms = match request_timeout {
            Some(ms) if ms > 0 => ms as u64,
            _ => DEFAULT_AWAIT_COMPLETION_TIMEOUT_MS,
        };
        let wanted = |name: &str| {
            fetch_variables.is_none_or(|names| names.is_empty() || names.iter().any(|n| n == name))
        };
        let wait = self.instance_end(instance_key, held);
        match tokio::time::timeout(Duration::from_millis(timeout_ms), wait).await {
            Ok(InstanceEnd::Projected) => (self.root_scope_variables(instance_key, wanted), true),
            Ok(InstanceEnd::Applied(vars)) => {
                let vars = vars
                    .iter()
                    .filter(|(name, _)| wanted(name))
                    .map(|(name, value)| (name.clone(), types::Object(value_to_json(value))))
                    .collect();
                (vars, true)
            }
            Ok(InstanceEnd::NotCompleted) | Err(_) => (HashMap::new(), false),
        }
    }

    /// Resolves once `instance_key` ended. Never holds an engine lock.
    async fn instance_end(&self, instance_key: Key, mut held: HeldEnds) -> InstanceEnd {
        let p = partition_of(instance_key);
        held.0.retain(|held_partition, _| *held_partition == p);
        let mut watch: Option<EndedWatch> = None;
        loop {
            // Register the wake intent *before* reading, so a completion that
            // lands between the read and the await is not lost.
            let notified = self.instances_changed.notified();
            if self.store.owns_partition(p) {
                held.0.clear();
                match self.store.process_instance(instance_key).map(|r| r.state) {
                    Some(ProcessInstanceState::Completed) => return InstanceEnd::Projected,
                    // Terminated/canceled instances never complete; stop
                    // waiting and report not-completed. A `Terminating`
                    // instance (a canceling task-listener chain draining) is
                    // on its way to `Terminated`, so it won't complete either.
                    Some(ProcessInstanceState::Terminated | ProcessInstanceState::Terminating) => {
                        return InstanceEnd::NotCompleted;
                    }
                    // A suspended instance is still in-flight — it may resume
                    // and complete later — so keep waiting, exactly as Active.
                    Some(ProcessInstanceState::Active | ProcessInstanceState::Suspended) | None => {
                    }
                }
                let _ = tokio::time::timeout(RECHECK, notified).await;
                continue;
            }
            // Re-registered on every pass: the replica may have been rebuilt. A
            // busy engine keeps the earlier registration, and an end that already
            // reached it carries over.
            if let Some(part) = self.raft.get(p)
                && let Ok(fresh) =
                    crate::replica_read::bounded_engine_turn(part.sm_engine(), move |journal| {
                        journal.watch_ended(instance_key)
                    })
                    .await
            {
                watch = Some(fresh.succeeding(watch.take()));
                held.0.clear();
            }
            let Some(current) = watch.as_mut() else {
                tokio::time::sleep(RECHECK).await;
                continue;
            };
            match tokio::time::timeout(RECHECK, current.ended()).await {
                Ok(Some(Ended {
                    completed: true,
                    variables: Some(vars),
                })) => return InstanceEnd::Applied(vars),
                Ok(Some(Ended { completed, .. })) => {
                    if completed {
                        tracing::warn!(
                            instance_key,
                            "awaited instance completed, but its final variables are no longer \
                             held by this replica; reported as not completed (#4716)"
                        );
                    }
                    return InstanceEnd::NotCompleted;
                }
                Ok(None) => watch = None,
                Err(_) => {}
            }
        }
    }

    /// The root-scope variables of an instance from the read model whose names
    /// are `wanted`.
    fn root_scope_variables(
        &self,
        instance_key: Key,
        wanted: impl Fn(&str) -> bool,
    ) -> HashMap<String, types::Object> {
        self.store
            .instance_variables(instance_key)
            .into_iter()
            // Only the root scope (scope == the instance itself) is "visible in
            // the root scope" per the API contract.
            .filter(|v| v.scope_key == instance_key && wanted(&v.name))
            .map(|v| {
                let value = serde_json::from_str(&v.value).unwrap_or(serde_json::Value::Null);
                (v.name, types::Object(value))
            })
            .collect()
    }
}

/// How an awaited instance ended, and where its variables are.
enum InstanceEnd {
    /// Completed; the local shard holds the variables.
    Projected,
    /// Completed on a partition without a local shard, with these variables.
    Applied(Arc<BTreeMap<String, Value>>),
    /// Terminated, or completed with variables this node no longer knows.
    NotCompleted,
}
