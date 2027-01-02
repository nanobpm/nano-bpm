//! Copies of a complete read model between voters (#4603, ADR 0075 §7).
//!
//! A voter whose store misses committed entries asks its peers for a copy.
//! The peer proves that its own store holds everything its partition had
//! committed, writes the store's committed content to a temporary file beside
//! its database, and hands that file over in chunks.

use std::collections::HashMap;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, Weak};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use nano_falcon_protocol::cluster_join::FEATURE_READ_MODEL_PEER;
use serde::{Deserialize, Serialize};

use crate::*;

/// Raw bytes per chunk. The peer channel slices an answer that exceeds its
/// message limit, so this bounds memory, not the frame.
const CHUNK_BYTES: u64 = 512 * 1024;
/// A copy nobody read from for this long is deleted.
pub(crate) const ABANDONED: Duration = Duration::from_secs(300);
/// How often abandoned copies are looked for.
pub(crate) const REAP_EVERY: Duration = Duration::from_secs(60);
/// How long the source may take to prove its own store is current.
const SOURCE_CURRENT: Duration = Duration::from_secs(20);
/// Bound on one request to the source.
const REQUEST: Duration = Duration::from_secs(30);
/// Pause between two questions about a copy that is still being written.
const PREPARE_POLL: Duration = Duration::from_millis(500);
/// Bound on writing the copy at the source.
const PREPARE: Duration = Duration::from_secs(3600);
/// Room for the frame around a request.
const REQUEST_ENVELOPE: usize = 1024;
/// File name prefix of the copies a source hands out.
pub(crate) const COPY_PREFIX: &str = "read-model.copy.";

/// What a voter asks: a new copy (`id` unset), or the bytes at `offset`.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) struct CopyRequest {
    pub(crate) partition: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) id: Option<u64>,
    #[serde(default)]
    pub(crate) offset: u64,
}

/// One answer. `data` is unset while the copy is still being written.
#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct CopyChunk {
    pub(crate) id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) data: Option<String>,
    /// Nothing follows `data`.
    #[serde(default)]
    pub(crate) last: bool,
}

enum State {
    Preparing,
    Ready,
    Failed(String),
}

struct Handout {
    path: PathBuf,
    state: State,
    touched: Instant,
}

/// The copies this node is handing out.
#[derive(Default)]
pub(crate) struct Handouts(Mutex<(u64, HashMap<u64, Handout>)>);

impl Handouts {
    fn lock(&self) -> std::sync::MutexGuard<'_, (u64, HashMap<u64, Handout>)> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Deletes the copies nobody read from for `abandoned`.
    fn reap(&self, abandoned: Duration) {
        self.lock().1.retain(|_, h| {
            let keep = matches!(h.state, State::Preparing) || h.touched.elapsed() < abandoned;
            if !keep {
                let _ = std::fs::remove_file(&h.path);
            }
            keep
        });
    }

    /// Registers a new copy in `dir`.
    fn begin(&self, dir: &Path) -> (u64, PathBuf) {
        let mut guard = self.lock();
        guard.0 += 1;
        let id = guard.0;
        let path = dir.join(format!("{COPY_PREFIX}{id}.sqlite"));
        let _ = std::fs::remove_file(&path);
        guard.1.insert(
            id,
            Handout {
                path: path.clone(),
                state: State::Preparing,
                touched: Instant::now(),
            },
        );
        (id, path)
    }

    fn finish(&self, id: u64, result: Result<(), String>) {
        if let Some(h) = self.lock().1.get_mut(&id) {
            h.touched = Instant::now();
            h.state = match result {
                Ok(()) => State::Ready,
                Err(e) => State::Failed(e),
            };
        }
    }

    /// The chunk of copy `id` at `offset`. The last one deletes the copy.
    fn chunk(&self, id: u64, offset: u64) -> Result<CopyChunk, String> {
        let path = {
            let mut guard = self.lock();
            let h = guard
                .1
                .get_mut(&id)
                .ok_or_else(|| format!("there is no copy {id} here"))?;
            h.touched = Instant::now();
            match &h.state {
                State::Preparing => {
                    return Ok(CopyChunk {
                        id,
                        data: None,
                        last: false,
                    });
                }
                State::Failed(e) => return Err(e.clone()),
                State::Ready => h.path.clone(),
            }
        };
        let (data, last) = read_chunk(&path, offset)
            .map_err(|e| format!("reading the read-model copy failed: {e}"))?;
        if last {
            self.lock().1.remove(&id);
            let _ = std::fs::remove_file(&path);
        }
        Ok(CopyChunk {
            id,
            data: Some(BASE64.encode(data)),
            last,
        })
    }
}

/// Deletes abandoned copies for as long as `voter` lives: a requester that
/// died asks for nothing that could trigger it.
pub(crate) async fn reap_abandoned(
    voter: Weak<voter_read::VoterReads>,
    every: Duration,
    abandoned: Duration,
) {
    loop {
        tokio::time::sleep(every).await;
        let Some(voter) = voter.upgrade() else {
            return;
        };
        // Deleting a large file can block.
        let _ = tokio::task::spawn_blocking(move || voter.handouts().reap(abandoned)).await;
    }
}

/// Refuses a request that a peer with the smallest supported message limit
/// could not receive: sending it would close the connection it shares.
fn check_request_size(request: &serde_json::Value) -> Result<(), String> {
    let limit =
        nano_server_raft::raft_net::MIN_CLUSTER_WS_MESSAGE_BYTES.saturating_sub(REQUEST_ENVELOPE);
    let len = request.to_string().len();
    if len > limit {
        return Err(format!(
            "the request is too large to forward to another node: {len} bytes, at most {limit}"
        ));
    }
    Ok(())
}

/// Sends a read-model request to `node` if it advertises `feature`.
pub(crate) async fn ask_peer(
    peers: &peer::PeerSet,
    node: u32,
    feature: &str,
    request: serde_json::Value,
    timeout: Duration,
) -> Result<(u16, Option<serde_json::Value>), String> {
    check_request_size(&request)?;
    let link = crate::store_read::within(timeout, peers.link(node))
        .await
        .map_err(|_| format!("node {node} did not answer the connection"))?
        .map_err(|e| format!("node {node} is unreachable: {e}"))?;
    if !link.supports(feature) {
        return Err(format!("node {node} runs a release without {feature}"));
    }
    let answer = link
        .read_model_peer(request, timeout)
        .await
        .map_err(|e| format!("node {node} did not answer: {e}"))?;
    Ok((answer.status, answer.body))
}

fn read_chunk(path: &Path, offset: u64) -> std::io::Result<(Vec<u8>, bool)> {
    let mut file = std::fs::File::open(path)?;
    let len = file.metadata()?.len();
    file.seek(SeekFrom::Start(offset))?;
    let mut data = Vec::new();
    file.take(CHUNK_BYTES).read_to_end(&mut data)?;
    let last = offset.saturating_add(data.len() as u64) >= len;
    Ok((data, last))
}

impl ServerImpl {
    /// Answers a peer's [`CopyRequest`].
    pub(crate) async fn hand_out_read_model(
        &self,
        request: CopyRequest,
    ) -> Result<CopyChunk, String> {
        let voter = self
            .voter_reads
            .as_ref()
            .ok_or("this node keeps no voter read models")?;
        if let Some(id) = request.id {
            let voter = Arc::clone(voter);
            return tokio::task::spawn_blocking(move || voter.handouts().chunk(id, request.offset))
                .await
                .map_err(|e| e.to_string())?;
        }
        let p = request.partition;
        self.voter_read_is_current(p, SOURCE_CURRENT).await?;
        let store = voter
            .view()
            .shard_for_partition(p)
            .ok_or_else(|| format!("partition {p} has no read model here"))?;
        let dir = voter
            .dir()
            .ok_or("this node keeps its read models in memory; they cannot be copied")?;
        let (id, path) = voter.handouts().begin(&dir);
        let voter = Arc::clone(voter);
        tokio::task::spawn_blocking(move || {
            let result = match store.copy_to(&path) {
                Ok(true) => Ok(()),
                Ok(false) => Err("this read model is in memory".to_string()),
                Err(e) => Err(format!("writing the read-model copy failed: {e}")),
            };
            voter.handouts().finish(id, result);
        });
        Ok(CopyChunk {
            id,
            data: None,
            last: false,
        })
    }

    /// The other nodes of the cluster, starting after this one.
    pub(crate) fn voter_peers(&self) -> Vec<u32> {
        let topology = self.engine.topology();
        let (me, n) = (topology.node_id, topology.num_nodes());
        (1..n)
            .map(|step| (me + step) % n)
            .filter(|&node| !topology.is_observer(node))
            .collect()
    }

    /// Sends a read-model request to `node`.
    pub(crate) async fn ask_read_model_peer(
        &self,
        node: u32,
        request: serde_json::Value,
        timeout: Duration,
    ) -> Result<(u16, Option<serde_json::Value>), String> {
        ask_peer(&self.peers, node, FEATURE_READ_MODEL_PEER, request, timeout).await
    }

    /// Writes a copy of a complete voter's store of `p` to `dst`.
    pub(crate) async fn fetch_read_model(&self, p: u64, dst: &Path) -> Result<u32, String> {
        let mut reasons = Vec::new();
        for node in self.voter_peers() {
            match self.fetch_read_model_from(node, p, dst).await {
                Ok(()) => return Ok(node),
                Err(e) => reasons.push(e),
            }
        }
        Err(reasons.join("; "))
    }

    async fn fetch_read_model_from(&self, node: u32, p: u64, dst: &Path) -> Result<(), String> {
        let ask = |id, offset| async move {
            let request = serde_json::json!({
                "copy": CopyRequest { partition: p, id, offset }
            });
            match self.ask_read_model_peer(node, request, REQUEST).await? {
                (200, Some(body)) => serde_json::from_value::<CopyChunk>(body)
                    .map_err(|e| format!("node {node} sent a malformed copy: {e}")),
                (status, body) => Err(format!(
                    "node {node} refused a copy ({status}): {}",
                    body.as_ref()
                        .and_then(|b| b.as_str())
                        .unwrap_or("no reason")
                )),
            }
        };
        let id = ask(None, 0).await?.id;
        let started = Instant::now();
        let mut file = std::fs::File::create(dst).map_err(|e| e.to_string())?;
        let mut offset = 0u64;
        loop {
            let chunk = ask(Some(id), offset).await?;
            let Some(data) = chunk.data else {
                if started.elapsed() > PREPARE {
                    return Err(format!("node {node} did not finish writing the copy"));
                }
                tokio::time::sleep(PREPARE_POLL).await;
                continue;
            };
            let data = BASE64
                .decode(data)
                .map_err(|e| format!("node {node} sent a malformed chunk: {e}"))?;
            file.write_all(&data).map_err(|e| e.to_string())?;
            offset += data.len() as u64;
            if chunk.last {
                return file.sync_all().map_err(|e| e.to_string());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_is_handed_out_in_chunks_and_then_deleted() {
        let dir = tempfile::tempdir().expect("a directory");
        let handouts = Handouts::default();
        let (id, path) = handouts.begin(dir.path());
        assert!(handouts.chunk(id, 0).expect("known").data.is_none());
        let content: Vec<u8> = (0..CHUNK_BYTES + 10).map(|i| (i % 251) as u8).collect();
        std::fs::write(&path, &content).expect("writes");
        handouts.finish(id, Ok(()));
        let mut got = Vec::new();
        loop {
            let chunk = handouts.chunk(id, got.len() as u64).expect("a chunk");
            got.extend(BASE64.decode(chunk.data.expect("data")).expect("base64"));
            if chunk.last {
                break;
            }
        }
        assert!(got == content);
        assert!(!path.exists());
        assert!(handouts.chunk(id, 0).is_err());
    }

    /// The requester died: nothing is asked of this node again.
    #[tokio::test]
    async fn an_abandoned_copy_is_deleted_without_another_request() {
        let dir = tempfile::tempdir().expect("a directory");
        let voter = voter_read::VoterReads::new(&ReadModel::from_shards(Vec::new()), None);
        let copy = |result| {
            let (id, path) = voter.handouts().begin(dir.path());
            std::fs::write(&path, b"rows").expect("writes");
            if let Some(result) = result {
                voter.handouts().finish(id, result);
            }
            path
        };
        let ready = copy(Some(Ok(())));
        let failed = copy(Some(Err("disk full".to_string())));
        let preparing = copy(None);
        voter.handouts().reap(ABANDONED);
        assert!(ready.exists() && failed.exists(), "still wanted");
        let reaper = tokio::spawn(reap_abandoned(
            Arc::downgrade(&voter),
            Duration::from_millis(5),
            Duration::ZERO,
        ));
        tokio::time::timeout(Duration::from_secs(10), async {
            while ready.exists() || failed.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the abandoned copies are deleted");
        assert!(preparing.exists(), "it is still being written");
        drop(voter);
        tokio::time::timeout(Duration::from_secs(10), reaper)
            .await
            .expect("the reaper ends with the read models")
            .expect("it does not panic");
    }

    #[test]
    fn a_request_no_peer_is_sure_to_accept_is_not_sent() {
        let of = |n: usize| serde_json::Value::String("x".repeat(n));
        let min = nano_server_raft::raft_net::MIN_CLUSTER_WS_MESSAGE_BYTES;
        assert!(check_request_size(&of(min / 2)).is_ok());
        assert!(check_request_size(&of(min)).is_err());
    }

    #[test]
    fn a_failed_copy_says_why() {
        let dir = tempfile::tempdir().expect("a directory");
        let handouts = Handouts::default();
        let (id, _) = handouts.begin(dir.path());
        handouts.finish(id, Err("disk full".to_string()));
        assert_eq!(handouts.chunk(id, 0).err().as_deref(), Some("disk full"));
    }
}
