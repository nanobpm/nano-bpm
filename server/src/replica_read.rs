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
        if !self.raft_replicated() {
            return None;
        }
        let part = self.raft.get(partition_of(key))?;
        part.sm_engine()
            .try_with(move |j| {
                if j.is_fenced() {
                    return None;
                }
                // Resident OR cold: a replica cold-spills dormant instances
                // like any member, so a resident-only walk would miss them.
                // An unreadable cold row fails the lookup (503), never a
                // truncated chain with a wrong root.
                let state = j.engine().state();
                let mut unreadable = false;
                let chain =
                    readstore::process_instance_chain_with(key, |k| match j.instance_any(k) {
                        Ok(inst) => inst
                            .and_then(|i| readstore::process_instance_row_from_instance(state, &i)),
                        Err(_) => {
                            unreadable = true;
                            None
                        }
                    });
                (!unreadable && !chain.is_empty()).then_some(chain)
            })
            .await
            .flatten()
    }
}
