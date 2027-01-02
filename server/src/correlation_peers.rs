//! Attribution of correlations whose instance another node owns (#5302).
//!
//! By default only the owner of a partition keeps its read model, and with it
//! the record of what each instance ran when it consumed a message. A
//! correlation is stored with the message, so a node asks the owner of the
//! instance's partition for the definition, and stores it on its own row.
//!
//! One thread asks one node. A node that is down, slow or too old to answer
//! then delays only the rows that wait for it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak, mpsc};
use std::time::Duration;

use nano_falcon_protocol::cluster_join::FEATURE_CORRELATION_DEFINITIONS;
use nano_server_storage::readstore::{
    ConsumedDefinitions, ConsumedUnder, CorrelationDefinition, CorrelationId, consumed_under,
};
use serde::{Deserialize, Serialize};

use crate::read_model_maintenance::{CORRELATION_ATTRIBUTION_BATCH, Pause, Running};
use crate::readstore::{CorrelationAttribution, ReadModel};
use crate::{ServerImpl, cluster, peer, voter_copy};

/// Pages read per store per pass. Fewer than the pass over this node's own
/// stores reads: each page can take a request.
const MAX_PAGES: usize = 16;
/// Bound on connecting to the node, and on its answer. The node that answers
/// stops waiting for its store after the same time.
pub(crate) const ASK: Duration = Duration::from_secs(5);
/// How soon a thread that waits for an answer sees that the server is gone.
const STOP_CHECK: Duration = Duration::from_millis(100);
/// The size of an answer as JSON. Half of the smallest frame a peer may be
/// configured to accept, which leaves room for the frame around it.
const ANSWER_BYTES: usize = nano_server_raft::raft_net::MIN_CLUSTER_WS_MESSAGE_BYTES / 2;

/// Asks the owner of `partition` what `correlations` were consumed under.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DefinitionsRequest {
    partition: u64,
    /// At most [`CORRELATION_ATTRIBUTION_BATCH`].
    correlations: Vec<CorrelationId>,
}

/// What the owner knows of the correlations it was asked for.
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DefinitionsAnswer {
    /// How many, from the first asked for, this answers. The rest did not fit.
    answered: usize,
    /// One that was answered and is not here is not known.
    consumed: Vec<Consumed>,
}

/// The definition one correlation was consumed under.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Consumed {
    message_key: u64,
    subscription_key: u64,
    process_id: String,
    process_definition_key: u64,
    version: i32,
}

impl ServerImpl {
    /// Answers a peer's [`DefinitionsRequest`] from this node's read models.
    pub(crate) async fn answer_correlation_definitions(
        &self,
        asked: DefinitionsRequest,
    ) -> Result<DefinitionsAnswer, String> {
        let partition = asked.partition;
        if asked.correlations.len() > CORRELATION_ATTRIBUTION_BATCH {
            return Err(format!(
                "at most {CORRELATION_ATTRIBUTION_BATCH} correlations can be asked for at once"
            ));
        }
        if self.store.shard_for_partition(partition).is_none() {
            return Err(format!("partition {partition} has no read model here"));
        }
        let store = Arc::clone(&self.store);
        let read = crate::store_read::read(move || {
            let asked = BTreeMap::from([(partition, asked.correlations)]);
            let known = consumed_under(&[&*store], &asked);
            answer_within(ANSWER_BYTES, asked.values().flatten(), known)
        });
        // The node that asked has given up by then, and will ask again.
        crate::store_read::within(ASK, read)
            .await
            .map_err(|_| "the read model did not answer in time".to_string())?
            .map_err(|()| "the read model could not be read".to_string())
    }
}

/// The answer to `asked`, as far as it fits in `bytes`. A definition that does
/// not fit in an answer of its own is left out as not known.
fn answer_within<'a>(
    bytes: usize,
    asked: impl Iterator<Item = &'a CorrelationId>,
    mut known: ConsumedUnder,
) -> DefinitionsAnswer {
    let mut answer = DefinitionsAnswer::default();
    let mut used = 0usize;
    for &(_, message_key, subscription_key) in asked {
        if let Some(d) = known.remove(&(message_key, subscription_key)) {
            let consumed = Consumed {
                message_key,
                subscription_key,
                process_id: d.process_id,
                process_definition_key: d.key,
                version: d.version,
            };
            let size = serde_json::to_string(&consumed).map_or(usize::MAX, |json| json.len() + 1);
            if size <= bytes {
                if used.saturating_add(size) > bytes {
                    break;
                }
                used += size;
                answer.consumed.push(consumed);
            }
        }
        answer.answered += 1;
    }
    answer
}

/// What one node answers for: the partitions it owns and this node does not
/// keep a read model of.
struct Owner<'a> {
    node: u32,
    partitions: BTreeSet<u64>,
    peers: &'a peer::PeerSet,
    runtime: &'a tokio::runtime::Handle,
    pause: &'a Pause,
}

impl Owner<'_> {
    fn ask(
        &self,
        partition: u64,
        correlations: &[CorrelationId],
    ) -> Result<(u16, Option<serde_json::Value>), String> {
        let request = serde_json::json!({ "correlationDefinitions": DefinitionsRequest {
            partition,
            correlations: correlations.to_vec(),
        }});
        let (node, peers) = (self.node, self.peers.clone());
        let (tx, rx) = mpsc::sync_channel(1);
        // Not `block_on`, which panics when the runtime ends before this thread.
        self.runtime.spawn(async move {
            let feature = FEATURE_CORRELATION_DEFINITIONS;
            let _ = tx.send(voter_copy::ask_peer(&peers, node, feature, request, ASK).await);
        });
        loop {
            match rx.recv_timeout(STOP_CHECK) {
                Ok(answer) => return answer,
                Err(mpsc::RecvTimeoutError::Timeout) if !self.pause.ended() => {}
                Err(_) => return Err("this node is stopping".to_string()),
            }
        }
    }
}

impl ConsumedDefinitions for Owner<'_> {
    fn answers_for(&self, partition: u64) -> bool {
        self.partitions.contains(&partition)
    }

    fn consumed_under(
        &self,
        correlations: &BTreeMap<u64, Vec<CorrelationId>>,
    ) -> Result<ConsumedUnder, String> {
        let mut known = ConsumedUnder::new();
        for (&partition, ids) in correlations {
            let mut rest = ids.as_slice();
            while !rest.is_empty() {
                let (status, body) = self.ask(partition, rest)?;
                let answer = match (status, body) {
                    (200, Some(body)) => {
                        serde_json::from_value::<DefinitionsAnswer>(body).map_err(|e| e.to_string())
                    }
                    (status, body) => Err(format!("{status}: {}", body.unwrap_or_default())),
                };
                let answer = match answer {
                    Ok(answer) if answer.answered > 0 => answer,
                    // It may still answer for its other partitions.
                    refused => {
                        tracing::debug!(
                            node = self.node,
                            partition,
                            ?refused,
                            "a node did not say what correlations were consumed under (#5302)"
                        );
                        break;
                    }
                };
                rest = rest.get(answer.answered..).unwrap_or_default();
                known.extend(answer.consumed.into_iter().map(|c| {
                    (
                        (c.message_key, c.subscription_key),
                        CorrelationDefinition {
                            process_id: c.process_id,
                            key: c.process_definition_key,
                            version: c.version,
                        },
                    )
                }));
            }
        }
        Ok(known)
    }
}

/// Starts a thread for each other node that owns partitions. Like every
/// maintenance thread it holds the stores weakly and ends with the server.
pub(crate) fn spawn(
    store: &Arc<ReadModel>,
    voter: Option<&Weak<ReadModel>>,
    peers: &peer::PeerSet,
    topology: &cluster::Topology,
    interval: Duration,
    running: &Running,
) {
    let mut owned: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
    for p in (0..topology.num_partitions).filter(|p| !topology.is_local(*p)) {
        owned.entry(topology.owner_of(p)).or_default().push(p);
    }
    if owned.is_empty() {
        return;
    }
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        tracing::warn!("correlation attribution from other nodes not started: no runtime");
        return;
    };
    for (node, partitions) in owned {
        let (store, voter) = (Arc::downgrade(store), voter.cloned());
        let (peers, runtime, pause) = (peers.clone(), runtime.clone(), running.pause());
        let spawned = std::thread::Builder::new()
            .name(format!("nanobpmn-corr-n{node}"))
            .spawn(move || {
                let mut attribution = CorrelationAttribution::default();
                let mut waits = false;
                while pause.wait(interval) {
                    let Some(store) = store.upgrade() else { break };
                    let voter = voter.as_ref().and_then(Weak::upgrade);
                    let models: Vec<&ReadModel> =
                        voter.iter().chain([&store]).map(|m| &**m).collect();
                    // A promoted observer and a voter keep stores they do not own.
                    let here = |p: u64| models.iter().any(|m| m.shard_for_partition(p).is_some());
                    let partitions: BTreeSet<u64> =
                        partitions.iter().copied().filter(|p| !here(*p)).collect();
                    if partitions.is_empty() {
                        continue;
                    }
                    let owner = Owner {
                        node,
                        partitions,
                        peers: &peers,
                        runtime: &runtime,
                        pause: &pause,
                    };
                    let pass = attribution.pass_from(
                        &owner,
                        &models,
                        CORRELATION_ATTRIBUTION_BATCH,
                        MAX_PAGES,
                    );
                    if pass.filled > 0 {
                        tracing::debug!(
                            node,
                            filled = pass.filled,
                            "correlations attributed by another node (#5302)"
                        );
                    }
                    // Once per outage.
                    if let Some(reason) = &pass.lost
                        && !waits
                        && !pause.ended()
                    {
                        tracing::warn!(
                            node,
                            reason,
                            "correlations wait for the node that knows their process (#5302)"
                        );
                    }
                    waits = pass.lost.is_some();
                }
            });
        if let Err(e) = spawned {
            tracing::warn!(node, "correlation attribution from a node not started: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An answer stops before it is too large and says how far it got, and a
    /// definition too large for any answer does not hold up the next ones.
    #[test]
    fn an_answer_is_bounded_and_always_advances() {
        let asked: Vec<CorrelationId> = (0..10).map(|m| (1, m, 5)).collect();
        let known: ConsumedUnder = (1..10)
            .map(|m| {
                let process_id = "p".repeat(if m == 3 { 2_000 } else { 100 });
                let definition = CorrelationDefinition {
                    process_id,
                    key: 21,
                    version: 1,
                };
                ((m, 5), definition)
            })
            .collect();
        let mut rest = asked.as_slice();
        let (mut got, mut answers) = (Vec::new(), 0);
        while !rest.is_empty() {
            let answer = answer_within(600, rest.iter(), known.clone());
            assert!(answer.answered > 0);
            let size = serde_json::to_string(&answer.consumed).map_or(0, |json| json.len());
            assert!(size <= 601, "{size}");
            got.extend(answer.consumed.iter().map(|c| c.message_key));
            rest = &rest[answer.answered..];
            answers += 1;
        }
        assert_eq!(got, [1, 2, 4, 5, 6, 7, 8, 9]);
        assert!(answers > 1);
    }
}
