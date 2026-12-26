//! By-key process-instance reads served from this node's Raft replica
//! engine when the projecting owner is unreachable (#4165). Kept out of
//! `main.rs` per the line ratchet (#3380).

use crate::*;

impl ServerImpl {
    /// Instance `key` read straight from the engine of the Raft member this
    /// node hosts for its partition (owned or replica), for a by-key read whose
    /// projecting owner is unreachable (#4165). Every RF>1 member applies the
    /// committed log, so a survivor can answer during a failover. `None` when
    /// Raft is off, the partition is not hosted here, the engine holds the
    /// instance neither resident nor cold (e.g. evicted once terminal), a cold
    /// row is unreadable, its actor is dead, or its
    /// journal is fenced (an aborted raft entry may have left partial,
    /// non-durable effects that recovery discards). The first row is `key`'s,
    /// followed by its ancestors held by the same engine.
    pub(crate) async fn process_instance_from_replica(
        &self,
        key: u64,
    ) -> Option<Vec<readstore::ProcessInstanceRow>> {
        self.process_instance_lookup_from_replica(key)
            .await
            .ok()
            .flatten()
    }

    /// [`process_instance_from_replica`](Self::process_instance_from_replica)
    /// that tells confirmed absence (`Ok(None)`: the engine holds the instance
    /// neither resident nor cold) from a failed lookup (`Err`: Raft off, no
    /// local member, a dead actor, a fenced journal or an unreadable cold
    /// row), so a caller can answer a retryable 503 instead of a 404 for a
    /// lookup that could not decide (#3732 review).
    pub(crate) async fn process_instance_lookup_from_replica(
        &self,
        key: u64,
    ) -> Result<Option<Vec<readstore::ProcessInstanceRow>>, String> {
        if !self.raft_replicated() {
            return Err("raft replication is off".into());
        }
        let part = self
            .raft
            .get(partition_of(key))
            .ok_or_else(|| "no local member of the partition".to_string())?;
        // Bounded (#3732 review): an actor that stays alive but stops
        // draining its mailbox answers a retryable error, never a hung GET.
        bounded_engine_turn(part.sm_engine(), move |j| {
            if j.is_fenced() {
                return Err("the partition's journal is fenced".to_string());
            }
            // Resident OR cold: a replica cold-spills dormant instances
            // like any member, so a resident-only walk would miss them.
            // An unreadable cold row fails the lookup (503), never a
            // truncated chain with a wrong root.
            let state = j.engine().state();
            let mut unreadable = None;
            let chain = readstore::process_instance_chain_with(key, |k| match j.instance_any(k) {
                Ok(inst) => {
                    inst.and_then(|i| readstore::process_instance_row_from_instance(state, &i))
                }
                Err(e) => {
                    unreadable = Some(e);
                    None
                }
            });
            match unreadable {
                Some(e) => Err(e),
                None => Ok((!chain.is_empty()).then_some(chain)),
            }
        })
        .await
        .and_then(|r| r)
    }
}

/// What the engine of the Raft member this node hosts for a partition says
/// about one instance, for [`owner_active_row_servable`] (#4502).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EngineInstanceView {
    /// The engine runs the instance (resident or cold, non-terminal).
    Active,
    /// The engine holds no running instance under the key: it reached a
    /// terminal state (evicted, or a terminal shell) or never existed.
    NotActive,
    /// The lookup could not decide (dead or stalled actor, fenced journal,
    /// unreadable cold row).
    Unknown,
}

/// #4502: whether the owner may serve a by-key read whose read-model row says
/// the instance is ACTIVE. The read model is a projection that lags the
/// engine, and after a restart it replays a backlog: it can hold an instance's
/// creation while the committed log (which a survivor has already served as
/// COMPLETED through the replica fallback, #4165) has completed it. Such an
/// ACTIVE row is served only when the hosted member has caught up with its
/// leader and its engine, consulted AFTER the row was read, still runs the
/// instance; otherwise the owner reports itself unavailable, so the gateway
/// falls back to a survivor's replica engine (or answers a retryable 503).
/// A terminal row is always servable: the projection never moves a terminal
/// instance back to ACTIVE. Pure and total, so the decision is tested
/// exhaustively apart from the engine plumbing.
pub(crate) fn owner_active_row_servable(
    row_active: bool,
    member_awaiting_leader: bool,
    engine: EngineInstanceView,
) -> bool {
    if !row_active {
        return true;
    }
    if member_awaiting_leader {
        return false;
    }
    matches!(engine, EngineInstanceView::Active)
}

impl ServerImpl {
    /// The owner side of a forwarded by-key read (`GetByKey`): the local
    /// read-model answer of [`read_by_key_local`](Self::read_by_key_local),
    /// except that an instance row reading ACTIVE the Raft member's engine
    /// does not confirm is answered `503` instead (#4502, see
    /// [`owner_active_row_servable`]).
    pub(crate) async fn read_by_key_owner(
        &self,
        kind: crate::falcon::ReadKind,
        key: u64,
    ) -> (u16, Option<serde_json::Value>) {
        use crate::falcon::ReadKind;
        let (status, body) = self.read_by_key_local(kind, key);
        let instance_read = matches!(
            kind,
            ReadKind::ProcessInstance | ReadKind::ProcessInstanceHistory
        );
        let row_active = status == 200
            && body
                .as_ref()
                .and_then(|b| b.get("state"))
                .and_then(|v| v.as_str())
                == Some(ProcessInstanceState::Active.as_str());
        if instance_read && row_active && !self.owner_active_row_current(key).await {
            return (503, None);
        }
        (status, body)
    }

    /// Whether this owner's ACTIVE read-model row for `key`, read before the
    /// call, is still current (#4502): gathers the hosted Raft member's
    /// catch-up state and its engine's view of the instance, and decides with
    /// [`owner_active_row_servable`]. Without Raft, or without a hosted member
    /// of the partition, there is no replica that could have served a newer
    /// state, so the row stands.
    pub(crate) async fn owner_active_row_current(&self, key: u64) -> bool {
        if !self.raft_replicated() {
            return true;
        }
        let Some(part) = self.raft.get(partition_of(key)) else {
            return true;
        };
        let awaiting = part.awaiting_leader_state();
        let engine = if awaiting {
            EngineInstanceView::Unknown
        } else {
            bounded_engine_turn(part.sm_engine(), move |j| {
                if j.is_fenced() {
                    return EngineInstanceView::Unknown;
                }
                let state = j.engine().state();
                match j.instance_any(key) {
                    Ok(Some(inst)) => {
                        match readstore::process_instance_row_from_instance(state, &inst) {
                            Some(row) if row.state == ProcessInstanceState::Active => {
                                EngineInstanceView::Active
                            }
                            _ => EngineInstanceView::NotActive,
                        }
                    }
                    Ok(None) => EngineInstanceView::NotActive,
                    Err(_) => EngineInstanceView::Unknown,
                }
            })
            .await
            .unwrap_or(EngineInstanceView::Unknown)
        };
        owner_active_row_servable(true, awaiting, engine)
    }
}

/// One engine-actor turn on `handle`, bounded by
/// [`ENGINE_HEALTH_PROBE_BOUND`] for BOTH lifecycle acquisition and dispatch,
/// cancel-before-start (#3732 review): a job that times out never runs later.
/// `Err` when the lifecycle is busy, or the actor is gone or stalled.
pub(crate) async fn bounded_engine_turn<R, F>(handle: &DeepthiHandle, f: F) -> Result<R, String>
where
    F: FnOnce(&mut Journal) -> R + Send + 'static,
    R: Send + 'static,
{
    let lease = Arc::new(
        tokio::time::timeout(ENGINE_HEALTH_PROBE_BOUND, handle.lifecycle_shared())
            .await
            .map_err(|_| "the partition's engine lifecycle is busy".to_string())?,
    );
    handle
        .try_with_within(ENGINE_HEALTH_PROBE_BOUND, &lease, f)
        .await
        .ok_or_else(|| "the partition's engine actor is gone or stalled".to_string())
}

#[cfg(test)]
#[path = "replica_read_tests.rs"]
mod replica_read_tests;
