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
