//! The `awaitCompletion` wait of a create, on REST and on the stream. Kept out
//! of `main.rs` per the line ratchet (#3380).
//!
//! A member that has a read-model shard of the instance's partition observes
//! that shard. A member that has none, e.g. a voter that took the partition
//! over from its preferred leader (#4716), observes its replica engine. An end
//! the replica no longer knows is recovered from the preferred leader's read
//! model: the replica keeps an end until that has projected it. A member
//! without a replica of the partition asks the preferred leader too, and the
//! other replicas while that does not answer.
//!
//! So the preferred leader's read model decides, and what is known here is only
//! a shortcut to it. A replica that shows the instance running may have stopped
//! following its partition, so it does not count as an answer either: no wait
//! times out before the preferred leader was asked.

use std::collections::{BTreeMap, HashMap};

use nano_server_storage::ended_watch::{Ended, EndedWatch, EndsHold};

use crate::*;

/// How long one wait may sleep before it looks again at which source serves the
/// partition: a promotion adds a shard, and a rebuilt or re-based replica may
/// never report an end that it skipped.
const RECHECK: Duration = Duration::from_secs(2);

/// How long the preferred leader may take to answer for a forgotten end.
const OWNER_ANSWER: Duration = Duration::from_secs(2);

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
    /// whose variables cannot be recovered in time is reported the same way,
    /// never as completed without variables. `held` was taken before the create,
    /// and is released once the wait can no longer miss the end.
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
        let timeout = Duration::from_millis(timeout_ms);
        let wait = self.instance_end(instance_key, held, RECHECK.min(timeout / 2));
        match tokio::time::timeout(timeout, wait).await {
            Ok(InstanceEnd::Projected) => (self.root_scope_variables(instance_key, wanted), true),
            Ok(InstanceEnd::Applied(vars)) => {
                let vars = vars
                    .iter()
                    .filter(|(name, _)| wanted(name))
                    .map(|(name, value)| (name.clone(), types::Object(value_to_json(value))))
                    .collect();
                (vars, true)
            }
            Ok(InstanceEnd::Fetched(vars)) => {
                let vars = vars
                    .into_iter()
                    .filter(|(name, _)| wanted(name))
                    .map(|(name, value)| (name, types::Object(value)))
                    .collect();
                (vars, true)
            }
            Ok(InstanceEnd::NotCompleted | InstanceEnd::Unknown) | Err(_) => {
                (HashMap::new(), false)
            }
        }
    }

    /// Resolves once `instance_key` ended. Never holds an engine lock. A replica
    /// that shows it running, or whose engine does not answer, is given `patience`,
    /// then the preferred leader is asked as well.
    async fn instance_end(
        &self,
        instance_key: Key,
        mut held: HeldEnds,
        patience: Duration,
    ) -> InstanceEnd {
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
            // Registering and waiting share `patience`: a stalled engine must not
            // use up the time to ask the preferred leader.
            let ask_at = tokio::time::Instant::now() + patience;
            if let Some(part) = self.raft.get(p)
                && let Ok(Ok(fresh)) = tokio::time::timeout_at(
                    ask_at,
                    crate::replica_read::bounded_engine_turn(part.sm_engine(), move |journal| {
                        journal.watch_ended(instance_key)
                    }),
                )
                .await
            {
                watch = Some(fresh.succeeding(watch.take()));
                held.0.clear();
            }
            let forgotten = if let Some(current) = watch.as_mut().filter(|w| w.resident()) {
                match tokio::time::timeout_at(ask_at, current.ended()).await {
                    Ok(Some(ended)) => match InstanceEnd::of(ended) {
                        Some(end) => return end,
                        None => true,
                    },
                    Ok(None) => {
                        watch = None;
                        continue;
                    }
                    Err(_) => false,
                }
            } else {
                true
            };
            // No replica here, not applied here yet, retired, ended with
            // variables that are no longer kept, or still running as far as this
            // replica knows: recover the end, but take one that arrives meanwhile.
            let recovery = async {
                if let Some(end) = self.end_from_peers(instance_key).await {
                    return end;
                }
                if forgotten {
                    tokio::time::sleep(RECHECK).await;
                }
                InstanceEnd::Unknown
            };
            let arriving = async {
                match watch.as_mut() {
                    Some(watch) => match watch.ended().await.and_then(InstanceEnd::of) {
                        Some(end) => end,
                        None => std::future::pending().await,
                    },
                    None => std::future::pending().await,
                }
            };
            let end = tokio::select! {
                end = arriving => end,
                end = recovery => end,
            };
            if !matches!(end, InstanceEnd::Unknown) {
                return end;
            }
        }
    }

    /// The end of `instance_key` from the other members of its partition. `None`
    /// when none of them shows one.
    async fn end_from_peers(&self, instance_key: Key) -> Option<InstanceEnd> {
        let owner = self.remote_owner_of(instance_key)?;
        match self.end_from_owner(owner, instance_key).await {
            Some(InstanceEnd::Unknown) => return None,
            Some(end) => return Some(end),
            None => {}
        }
        let p = partition_of(instance_key);
        // A replica here keeps the same ends as the others. Asking them only
        // without one also keeps two members from asking each other.
        if self.raft.get(p).is_some() {
            return None;
        }
        let topology = self.engine.topology();
        for node in topology.replicas_of(p) {
            if node == owner || node == topology.node_id {
                continue;
            }
            let ask = async {
                let link = self.peer_link(node).await.ok()?;
                Self::completion_from(&link, instance_key).await
            };
            if let Ok(Some(end)) = tokio::time::timeout(OWNER_ANSWER, ask).await {
                return Some(end);
            }
        }
        None
    }

    /// What the read model of the partition's preferred leader shows:
    /// `Unknown` when it answers but shows no end, `None` when it does not
    /// answer.
    async fn end_from_owner(&self, owner: u32, instance_key: Key) -> Option<InstanceEnd> {
        let ask = async {
            let link = self.peer_link(owner).await.ok()?;
            let row = link
                .get_by_key(crate::falcon::ReadKind::ProcessInstance, instance_key)
                .await
                .ok()?;
            if row.status == 404 {
                return Some(InstanceEnd::Unknown);
            }
            let row = Some(row).filter(|r| r.status == 200)?.body?;
            match row.get("state")?.as_str()? {
                "TERMINATED" => Some(InstanceEnd::NotCompleted),
                // It already ended there, so this is answered at once.
                "COMPLETED" => Self::completion_from(&link, instance_key).await,
                _ => Some(InstanceEnd::Unknown),
            }
        };
        tokio::time::timeout(OWNER_ANSWER, ask).await.ok().flatten()
    }

    /// The completion of `instance_key`, awaited briefly on the peer at `link`.
    async fn completion_from(
        link: &crate::peer::PeerLink,
        instance_key: Key,
    ) -> Option<InstanceEnd> {
        let answer = link
            .request_within(OWNER_ANSWER, |corr| {
                crate::falcon::ClientFrame::AwaitInstance {
                    corr,
                    process_instance_key: instance_key.to_string(),
                    fetch_variables: None,
                    request_timeout: Some(OWNER_ANSWER.as_millis() as i64),
                }
            })
            .await
            .ok()
            .filter(|r| r.status == 200)?
            .body?;
        if !answer.get("processCompleted")?.as_bool()? {
            return None;
        }
        let vars = answer.get("variables")?.as_object()?.clone();
        Some(InstanceEnd::Fetched(vars))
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
    /// Completed; the preferred leader's shard answered with these variables.
    Fetched(serde_json::Map<String, serde_json::Value>),
    /// Terminated.
    NotCompleted,
    /// Not known yet.
    Unknown,
}

impl InstanceEnd {
    /// `None` when the instance completed with variables no longer kept.
    fn of(ended: Ended) -> Option<Self> {
        match (ended.completed, ended.variables) {
            (true, Some(vars)) => Some(Self::Applied(vars)),
            (true, None) => None,
            (false, _) => Some(Self::NotCompleted),
        }
    }
}
