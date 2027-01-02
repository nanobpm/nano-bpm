//! The Raft network (stage 3 milestone C): a transport-abstracted
//! [`RaftNetworkV2`] that replaces the milestone-A `Unreachable` stub and lets a
//! partition's replicas exchange AppendEntries / Vote / InstallSnapshot, raising
//! the replication factor from 1 to 3.
//!
//! # Transport seam
//!
//! openraft's network is split into *what* to send (the typed RPCs) and *how* to
//! carry the bytes. This module owns the *what* — [`RaftRpcRequest`] /
//! [`RaftRpcResponse`] and the [`PartitionNetwork`] that serializes a call into
//! them — and delegates the *how* to a [`RaftTransport`]. That keeps the carrier
//! pluggable:
//!
//! - [`LocalCluster`] dispatches in-process (used by the multi-voter tests here),
//!   proving replication and commit across a real 3-voter group.
//! - A falcon-backed transport (a node sending [`RaftRpcRequest`] frames
//!   to the peer that hosts the target replica) mounts the same `PartitionNetwork`
//!   onto the cluster's existing WebSocket protocol; that binding lands with
//!   leader routing, where the server actually hosts the Raft groups.
//!
//! The receiving side is symmetric: [`dispatch`] feeds an inbound
//! [`RaftRpcRequest`] into the local [`openraft::Raft`] and returns its
//! [`RaftRpcResponse`], whatever transport delivered it.

// Additive until leader routing mounts it; see `raft.rs` for the rationale.
#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use nano_falcon_protocol::cluster_join::FEATURE_RAFT_PRE_VOTE;
use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver;
use openraft::error::{NetworkError, RPCError, Unreachable};
use openraft::error::{ReplicationClosed, StreamingError};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::ConflictHint;
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft_legacy::network_v1::{ChunkedSnapshotReceiver, InstallSnapshotResponse};
/// One chunk of a snapshot as it crosses the wire, and its metadata there.
pub use openraft_legacy::network_v1::{InstallSnapshotRequest, SnapshotMeta as TransferMeta};
use serde::{Deserialize, Serialize};

use crate::codec_gate::{self, CodecGate, CodecSlot, SenderCodecGates};
use crate::peer::PeerSet;
use crate::raft::{NodeId, RaftConfig};

/// A boxed, `Send` future — the return shape of the dyn-compatible
/// [`RaftTransport::send`].
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One of the Raft RPCs, serialized for transport. Carrying the typed
/// openraft requests (rather than opaque bytes) keeps the wire format
/// self-describing and lets any transport reuse the same serde.
#[derive(Debug, Serialize, Deserialize)]
pub enum RaftRpcRequest {
    AppendEntries(AppendEntriesRequest<RaftConfig>),
    Vote(VoteRequest<RaftConfig>),
    InstallSnapshot(InstallSnapshotRequest<RaftConfig>),
    /// Asks whether the receiver would grant this vote; it saves nothing. Only
    /// sent to a peer that may advertise [`FEATURE_RAFT_PRE_VOTE`].
    PreVote(VoteRequest<RaftConfig>),
}

/// The AppendEntries response as it crosses the wire. Application-owned so
/// its serialized shape stays the one deployed releases (vendored openraft
/// 0.9) speak: `Conflict` carries the follower's last log id as a hint
/// (`{"Conflict":null}` / `{"Conflict":{..}}`). openraft-legacy's v1 response
/// has a unit `Conflict`, which an old leader cannot decode and which cannot
/// decode an old follower's hinted conflict, so mixed-version replicas would
/// never back-track (#3401 review). Converted at the [`AppendResult`] boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound = "")]
pub enum AppendEntriesResponse<C: openraft::RaftTypeConfig> {
    Success,
    PartialSuccess(Option<openraft::type_config::alias::LogIdOf<C>>),
    /// The follower's last log id after the conflict; `None` means empty or
    /// unknown (the leader then falls back to its own search).
    Conflict(Option<openraft::type_config::alias::LogIdOf<C>>),
    HigherVote(openraft::type_config::alias::VoteOf<C>),
}

impl<C: openraft::RaftTypeConfig> From<AppendResult<C>> for AppendEntriesResponse<C> {
    fn from(r: AppendResult<C>) -> Self {
        match r {
            Ok(_) => Self::Success,
            Err(AppendError::Conflict { hint, .. }) => {
                Self::Conflict(hint.and_then(|h| h.log_ids.last().cloned()))
            }
            Err(AppendError::HigherVote(v)) => Self::HigherVote(v),
        }
    }
}

/// The matching response to a [`RaftRpcRequest`].
#[derive(Debug, Serialize, Deserialize)]
pub enum RaftRpcResponse {
    AppendEntries(AppendEntriesResponse<RaftConfig>),
    Vote(VoteResponse<RaftConfig>),
    InstallSnapshot(InstallSnapshotResponse<RaftConfig>),
    PreVote(VoteResponse<RaftConfig>),
}

/// Serialized-JSON size (bytes) at or above which a Raft RPC payload is
/// deflate+base64 compressed before it crosses the wire. Small control RPCs
/// (Vote, empty-entry heartbeats) stay below this and are sent as raw JSON, so
/// they pay no compression cost; only the heavy AppendEntries / InstallSnapshot
/// payloads carrying large variable blobs are compressed — exactly the case a
/// user with big process variables hits. 1 KiB comfortably clears the control
/// traffic while catching anything with a non-trivial variable map.
pub(crate) const RAFT_RPC_COMPRESS_THRESHOLD: usize = 1024;

/// Encodes a serialized-JSON Raft RPC for the wire, compressing it (raw deflate,
/// then base64 so it rides the JSON falcon frame without escaping) only
/// when it is large enough to be worth it. Returns `(payload, compressed)`.
/// Compression failures fall back to the raw JSON — never an error.
pub(crate) fn encode_rpc_payload(json: String) -> (String, bool) {
    if json.len() < RAFT_RPC_COMPRESS_THRESHOLD {
        return (json, false);
    }
    use std::io::Write;

    use base64::Engine;
    use flate2::{Compression, write::DeflateEncoder};
    let mut enc = DeflateEncoder::new(Vec::new(), Compression::fast());
    if enc.write_all(json.as_bytes()).is_err() {
        return (json, false);
    }
    match enc.finish() {
        Ok(bytes) => (
            base64::engine::general_purpose::STANDARD.encode(bytes),
            true,
        ),
        Err(_) => (json, false),
    }
}

/// Default cap (bytes) on a decoded Raft RPC payload: 256 MiB. Far above any
/// legitimate AppendEntries batch or InstallSnapshot chunk, but finite so a
/// peer cannot inflate a tiny deflate stream into unbounded memory (#2302).
pub const DEFAULT_MAX_RPC_PAYLOAD_BYTES: usize = 256 * 1024 * 1024;

/// Floor on the decoded-RPC cap: room for one minimal AppendEntries.
pub const MIN_RPC_PAYLOAD_BYTES: usize = 64 * 1024;

/// Output amplification bound (#2427): the journal events one applied Raft
/// entry emits are ASSUMED to be at most this many times the entry's
/// serialized bytes. The journal writes one entry's events as ONE atomic frame
/// bounded by [`nanobpmn_engine_core::MAX_ATOMIC_FRAME_BYTES`] and fails closed
/// past it, so NEW-entry admission is derived from `frame / amplification`.
///
/// CAVEAT: nothing enforces this factor. State-dependent commands (e.g. a
/// `BroadcastSignal` fanning a payload out to many subscriptions) can emit
/// more than 8x their own size; an engine-level emitted-bytes bound or
/// byte-bounded continuations are tracked as a follow-up. This clamp closes
/// the configuration drift surface only (a raised `NANOBPMN_RAFT_MAX_RPC_BYTES`
/// no longer raises the admitted entry size past the frame-derived bound).
/// Defined once in engine-core, which also derives the fan-out byte budget
/// from it (#2584 review r4908026997).
pub use nanobpmn_engine_core::ENTRY_OUTPUT_AMPLIFICATION;

/// Largest serialized Raft entry whose amplified output still fits one
/// atomic journal frame. Derived from the single frame cap.
pub const MAX_FRAME_DERIVED_ENTRY_BYTES: u64 =
    nanobpmn_engine_core::MAX_ATOMIC_FRAME_BYTES / ENTRY_OUTPUT_AMPLIFICATION;

/// Largest RPC cap the NEW-entry admission bounds are derived from
/// ([`replication_bounds_for_cap`]). Only admission is clamped: transport,
/// decode and the retained-log startup check keep the configured cap, so a
/// node restarts over entries admitted under a larger cap before an upgrade.
pub const MAX_FRAME_DERIVED_RPC_BYTES: usize = MAX_FRAME_DERIVED_ENTRY_BYTES as usize;

const _: () = assert!(
    DEFAULT_MAX_RPC_PAYLOAD_BYTES <= MAX_FRAME_DERIVED_RPC_BYTES
        && MIN_RPC_PAYLOAD_BYTES < MAX_FRAME_DERIVED_RPC_BYTES
        && (MAX_FRAME_DERIVED_RPC_BYTES as u64) * ENTRY_OUTPUT_AMPLIFICATION
            <= nanobpmn_engine_core::MAX_ATOMIC_FRAME_BYTES
);

/// Pure transport cap from a configured `NANOBPMN_RAFT_MAX_RPC_BYTES`
/// (`None` = unset or unparsable → default), floored at 64 KiB. NOT clamped
/// by the frame-derived bound (see [`MAX_FRAME_DERIVED_RPC_BYTES`]).
pub fn rpc_cap_from_config(configured: Option<usize>) -> usize {
    configured
        .unwrap_or(DEFAULT_MAX_RPC_PAYLOAD_BYTES)
        .max(MIN_RPC_PAYLOAD_BYTES)
}

/// The configured cap on a decoded Raft RPC payload
/// (`NANOBPMN_RAFT_MAX_RPC_BYTES`, default [`DEFAULT_MAX_RPC_PAYLOAD_BYTES`],
/// floored at 64 KiB by [`rpc_cap_from_config`]). Read once per process.
pub fn max_rpc_payload_bytes() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| {
        rpc_cap_from_config(
            std::env::var("NANOBPMN_RAFT_MAX_RPC_BYTES")
                .ok()
                .and_then(|v| v.parse::<usize>().ok()),
        )
    })
}

/// WebSocket message/frame size limit for the intra-cluster channels: room for
/// a maximal base64-encoded payload (4/3 of the raw cap, rounded up generously
/// to 2x) plus the JSON frame envelope. Both the `/cluster` acceptor and the
/// peer dialer apply it so neither side buffers an unbounded frame (#2302).
pub fn max_cluster_ws_message_bytes() -> usize {
    cluster_ws_message_bytes_for_rpc_cap(max_rpc_payload_bytes())
}

/// [`max_cluster_ws_message_bytes`] for an explicit RPC cap, so a test can
/// derive the limit a node started with a small `NANOBPMN_RAFT_MAX_RPC_BYTES`
/// enforces without mutating the process-wide cap (#3374).
pub fn ws_message_bytes_for_rpc_cap(rpc_cap: usize) -> usize {
    cluster_ws_message_bytes_for_rpc_cap(rpc_cap)
}

/// The intra-cluster WebSocket message bound for a decoded-RPC `cap`.
pub const fn cluster_ws_message_bytes_for_rpc_cap(cap: usize) -> usize {
    cap.saturating_mul(2).saturating_add(64 * 1024)
}

/// The smallest intra-cluster WebSocket message bound any configuration
/// allows: what a reply must fit under to reach every peer.
pub const MIN_CLUSTER_WS_MESSAGE_BYTES: usize =
    cluster_ws_message_bytes_for_rpc_cap(MIN_RPC_PAYLOAD_BYTES);

/// Headroom reserved in a decoded InstallSnapshot RPC for everything other
/// than the chunk bytes (vote, snapshot meta incl. membership, offset, enum
/// tag), capped at half the RPC cap so tiny caps still leave chunk room.
const SNAPSHOT_RPC_ENVELOPE_BYTES: usize = 64 * 1024;

/// Worst-case JSON expansion of a snapshot chunk: `Vec<u8>` serializes as a
/// JSON number array, at most `"255,"` = 4 bytes per raw byte.
const SNAPSHOT_CHUNK_JSON_EXPANSION: usize = 4;

/// openraft's default `snapshot_max_chunk_size` (3 MiB).
const OPENRAFT_DEFAULT_SNAPSHOT_CHUNK_BYTES: u64 = 3 * 1024 * 1024;

/// Largest snapshot chunk whose JSON-encoded InstallSnapshot RPC always
/// decodes under `cap`, so a reduced `NANOBPMN_RAFT_MAX_RPC_BYTES` can never
/// strand a follower that needs a snapshot (#2302 review). Never above
/// openraft's default and never zero.
pub fn snapshot_chunk_bytes_for_cap(cap: usize) -> u64 {
    let envelope = SNAPSHOT_RPC_ENVELOPE_BYTES.min(cap / 2);
    let chunk = cap.saturating_sub(envelope) / SNAPSHOT_CHUNK_JSON_EXPANSION;
    u64::try_from(chunk)
        .unwrap_or(u64::MAX)
        .clamp(1, OPENRAFT_DEFAULT_SNAPSHOT_CHUNK_BYTES)
}

/// Largest serialized Raft entry an AppendEntries carrying it alone (the
/// `payload_entries = 1` floor) still decodes under `cap`. Entries already on
/// disk were admitted under whatever cap was configured when they were
/// written, so a restart with a reduced cap must check them against this
/// bound before starting Raft (#2302 review). Never zero.
pub fn max_retained_entry_bytes_for_cap(cap: usize) -> u64 {
    let envelope = SNAPSHOT_RPC_ENVELOPE_BYTES.min(cap / 2);
    u64::try_from(cap.saturating_sub(envelope))
        .unwrap_or(u64::MAX)
        .max(1)
}

/// Rejects a durable log whose largest retained entry (`largest_entry_bytes`,
/// its exact serialized JSON length) cannot fit one AppendEntries under
/// `cap`: such an entry can never replicate, and an uncommitted one cannot be
/// bypassed by a snapshot, so it would block every later commit (#2302 review).
pub fn check_retained_entries_fit_cap(largest_entry_bytes: u64, cap: usize) -> Result<(), String> {
    let limit = max_retained_entry_bytes_for_cap(cap);
    if largest_entry_bytes > limit {
        return Err(format!(
            "the durable Raft log retains an entry of {largest_entry_bytes} bytes, but \
             NANOBPMN_RAFT_MAX_RPC_BYTES={cap} only lets entries of up to {limit} bytes \
             replicate; restart with NANOBPMN_RAFT_MAX_RPC_BYTES of at least \
             {largest_entry_bytes} plus envelope headroom (the previous value), and lower \
             it only once the log has been compacted past that entry"
        ));
    }
    Ok(())
}

/// Allowance for an entry's AppendEntries JSON size over the summed exact
/// serialized sizes of its commands (the batcher measures each command's
/// exact JSON length at admission): entry/log-id/batch framing.
const ENTRY_JSON_EXPANSION: u64 = 2;

/// Replication bounds derived from the decoded-RPC cap (#2302 review), so a
/// reduced `NANOBPMN_RAFT_MAX_RPC_BYTES` can never produce an AppendEntries
/// every follower rejects (which retries cannot shrink, stalling commits).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationBounds {
    /// The batcher stops coalescing once an entry reaches this many bytes (by
    /// exact serialized command size).
    pub fill_bytes: u64,
    /// Largest single command admitted. The batcher overshoots `fill_bytes`
    /// by at most one command, so an entry stays under
    /// `fill_bytes + command_limit_bytes`.
    pub command_limit_bytes: u64,
    /// Entries per AppendEntries RPC.
    pub payload_entries: u64,
}

impl ReplicationBounds {
    /// Worst-case approx bytes of one coalesced entry.
    pub fn max_entry_bytes(&self) -> u64 {
        self.fill_bytes.saturating_add(self.command_limit_bytes)
    }
}

/// Pure derivation of [`ReplicationBounds`] from the RPC cap and the
/// configured entry budget / entries-per-RPC. Total: never zero, never panics.
pub fn replication_bounds_for_cap(
    cap: usize,
    configured_fill_bytes: u64,
    configured_payload_entries: u64,
) -> ReplicationBounds {
    // #2427: NEW-entry admission is clamped to the frame-derived bound; the
    // transport/decode cap stays as configured.
    let cap = cap.min(MAX_FRAME_DERIVED_RPC_BYTES);
    let envelope = SNAPSHOT_RPC_ENVELOPE_BYTES.min(cap / 2);
    let room =
        u64::try_from(cap.saturating_sub(envelope)).unwrap_or(u64::MAX) / ENTRY_JSON_EXPANSION;
    // Shrink entries-per-RPC first, so each entry keeps room for twice the
    // configured fill (the fill plus one overshooting command).
    let fill_room = configured_fill_bytes.max(1).saturating_mul(2);
    let payload_entries = configured_payload_entries.min(room / fill_room).max(1);
    let per_entry = room / payload_entries;
    let fill_bytes = configured_fill_bytes.min(per_entry / 2).max(1);
    let command_limit_bytes = per_entry.saturating_sub(fill_bytes).max(1);
    ReplicationBounds {
        fill_bytes,
        command_limit_bytes,
        payload_entries,
    }
}

/// Pure sender-side bound (#2302 review): given an AppendEntries carrying
/// `entries` entries whose serialized RPC JSON is `json_len` bytes, returns
/// `Some(hint)` (a smaller entry count for openraft to retry with) when the
/// RPC would exceed `cap` and can still be split, `None` when it may be sent.
/// The count-based [`ReplicationBounds`] are an estimate; this is the exact
/// byte check, so retained entries admitted under a larger cap, fixed entry
/// framing and post-admission fields can never yield an AppendEntries every
/// follower rejects. A single oversized entry cannot be split: it is sent
/// (and rejected) as before, and the startup check
/// [`check_retained_entries_fit_cap`] refuses to start over one. Total.
pub fn append_entries_split_hint(json_len: u64, cap: usize, entries: u64) -> Option<u64> {
    let cap = u64::try_from(cap).unwrap_or(u64::MAX);
    if json_len <= cap || entries <= 1 {
        return None;
    }
    // Scale the count by cap/len (rounded down), always strictly shrinking.
    let scaled = u128::from(entries).saturating_mul(u128::from(cap)) / u128::from(json_len);
    let scaled = u64::try_from(scaled).unwrap_or(u64::MAX);
    Some(scaled.min(entries - 1).max(1))
}

/// Exact serialized JSON length of `req` (as the wire codec would produce it)
/// without materializing the string.
fn serialized_json_len(req: &RaftRpcRequest) -> Result<u64, String> {
    struct Count(u64);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .saturating_add(u64::try_from(buf.len()).unwrap_or(u64::MAX));
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut c = Count(0);
    serde_json::to_writer(&mut c, req).map_err(|e| e.to_string())?;
    Ok(c.0)
}

/// Checks a multi-entry AppendEntries against the decoded-RPC cap before it
/// is sent; returns the request back when it fits, or the split hint together
/// with the request (so the sender can split it, #3399).
fn check_append_entries_size(
    req: RaftRpcRequest,
    cap: usize,
) -> Result<RaftRpcRequest, Box<(u64, RaftRpcRequest)>> {
    let entries = match &req {
        RaftRpcRequest::AppendEntries(r) => u64::try_from(r.entries.len()).unwrap_or(u64::MAX),
        _ => return Ok(req),
    };
    if entries <= 1 {
        return Ok(req);
    }
    match serialized_json_len(&req) {
        Ok(len) => match append_entries_split_hint(len, cap, entries) {
            Some(hint) => Err(Box::new((hint, req))),
            None => Ok(req),
        },
        // Serialization failure surfaces from the real encode path.
        Err(_) => Ok(req),
    }
}

/// Splits an AppendEntries after its first `head` entries (#3399). openraft
/// 0.10 removed `RPCError::PayloadTooLarge` and its automatic retry, so the
/// network splits an oversized request itself: the head keeps the original
/// `prev_log_id`, and the tail continues from the head's last log id. Both keep
/// the leader's vote and commit (a receiver applies only up to the last entry
/// it has accepted). Returns `None` when there is nothing to split.
pub(crate) fn split_append_entries(
    mut req: AppendEntriesRequest<RaftConfig>,
    head: u64,
) -> Option<(
    AppendEntriesRequest<RaftConfig>,
    AppendEntriesRequest<RaftConfig>,
)> {
    let head = usize::try_from(head).ok()?;
    if head == 0 || head >= req.entries.len() {
        return None;
    }
    let tail_entries = req.entries.split_off(head);
    let tail_prev = req.entries.last().map(|e| e.log_id);
    let tail = AppendEntriesRequest {
        vote: req.vote,
        prev_log_id: tail_prev,
        entries: tail_entries,
        leader_commit: req.leader_commit,
    };
    Some((req, tail))
}

/// Reverses [`encode_rpc_payload`]: returns the raw JSON, decompressing iff
/// `compressed`. Bounded by [`max_rpc_payload_bytes`].
pub fn decode_rpc_payload(payload: &str, compressed: bool) -> Result<String, String> {
    decode_rpc_payload_limited(payload, compressed, max_rpc_payload_bytes())
}

/// [`decode_rpc_payload`] with an explicit cap: rejects (never truncates) any
/// payload whose decoded form exceeds `limit` bytes. The inflater reads
/// through `take(limit + 1)`, so at most `limit + 1` bytes are ever
/// materialized whatever the input (a deflate bomb included).
pub fn decode_rpc_payload_limited(
    payload: &str,
    compressed: bool,
    limit: usize,
) -> Result<String, String> {
    if !compressed {
        if payload.len() > limit {
            return Err(format!(
                "raft rpc payload of {} bytes exceeds the {limit}-byte cap",
                payload.len()
            ));
        }
        return Ok(payload.to_string());
    }
    use std::io::Read;

    use base64::Engine;
    use flate2::read::DeflateDecoder;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(payload.as_bytes())
        .map_err(|e| format!("raft rpc base64 decode: {e}"))?;
    let mut out = Vec::new();
    let take = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    DeflateDecoder::new(&bytes[..])
        .take(take)
        .read_to_end(&mut out)
        .map_err(|e| format!("raft rpc inflate: {e}"))?;
    if out.len() > limit {
        return Err(format!(
            "raft rpc payload inflates past the {limit}-byte cap"
        ));
    }
    String::from_utf8(out).map_err(|e| format!("raft rpc inflate: {e}"))
}

impl RaftRpcRequest {
    /// Stable metric label for this RPC's kind (#1933).
    pub fn kind(&self) -> &'static str {
        match self {
            RaftRpcRequest::AppendEntries(_) => "append_entries",
            RaftRpcRequest::Vote(_) => "vote",
            RaftRpcRequest::PreVote(_) => "pre_vote",
            RaftRpcRequest::InstallSnapshot(_) => "install_snapshot",
        }
    }

    /// Whether this RPC's codec work is heavy enough to run off the async
    /// workers (#1933): AppendEntries / InstallSnapshot carry journal payloads,
    /// a Vote is a few bytes. An empty AppendEntries is a heartbeat: it has no
    /// payload, and must not queue behind large codecs/snapshot work on the
    /// blocking pool (#1933 review), so it stays inline like a Vote.
    fn heavy_codec(&self) -> bool {
        match self {
            RaftRpcRequest::Vote(_) | RaftRpcRequest::PreVote(_) => false,
            RaftRpcRequest::AppendEntries(r) => !r.entries.is_empty(),
            RaftRpcRequest::InstallSnapshot(_) => true,
        }
    }
}

/// Serializes and (when large) compresses `req` for the wire. Heavy RPCs run
/// on the blocking pool so the codec CPU never occupies an async worker that
/// other partitions' replication tasks need (#1933); a Vote stays inline. An
/// offloaded RPC first waits for a slot of `gate` (#4706 review).
pub async fn encode_request_offloaded(
    req: RaftRpcRequest,
    gate: &CodecGate,
) -> Result<(String, bool), TransportError> {
    fn encode(req: &RaftRpcRequest) -> Result<(String, bool), TransportError> {
        #[cfg(test)]
        codec_tests::note_codec_on_this_thread();
        let json = serde_json::to_string(req).map_err(|e| TransportError(e.to_string()))?;
        Ok(encode_rpc_payload(json))
    }
    if !req.heavy_codec() {
        return encode(&req);
    }
    let slot = gate.slot().await.map_err(TransportError)?;
    let (encoded, _slot) = codec_gate::run(slot, move || encode(&req))
        .await
        .map_err(TransportError)?;
    encoded
}

/// Why an inbound RPC was not decoded.
#[derive(Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// Too many large RPCs are held already; nothing was queued.
    Refused,
    Malformed(String),
}

/// Inverse of [`encode_request_offloaded`] for the receiving side: inflates
/// (iff `compressed`) and parses the RPC, on the blocking pool when the wire
/// payload is large enough to be compressed-sized (#1933). Such a payload is
/// copied and queued only with a slot of `gate`, and refused at once without
/// one; hold the returned slot for as long as the request (#4706 review).
pub async fn decode_request_offloaded(
    payload: &str,
    compressed: bool,
    gate: &CodecGate,
) -> Result<(RaftRpcRequest, Option<CodecSlot>), DecodeError> {
    fn decode(payload: &str, compressed: bool) -> Result<RaftRpcRequest, String> {
        #[cfg(test)]
        codec_tests::note_codec_on_this_thread();
        let json = decode_rpc_payload(payload, compressed)?;
        serde_json::from_str(&json).map_err(|e| e.to_string())
    }
    if !compressed && payload.len() < RAFT_RPC_COMPRESS_THRESHOLD {
        return decode(payload, compressed)
            .map(|req| (req, None))
            .map_err(DecodeError::Malformed);
    }
    let slot = gate.try_slot().ok_or(DecodeError::Refused)?;
    let payload = payload.to_owned();
    let (decoded, slot) = codec_gate::run(slot, move || decode(&payload, compressed))
        .await
        .map_err(DecodeError::Malformed)?;
    decoded
        .map(|req| (req, Some(slot)))
        .map_err(DecodeError::Malformed)
}

/// A transport failure — the peer could not be reached or did not answer. Raft
/// treats this as retryable (it backs off and retries), so a transient peer
/// outage degrades to slower commit, never lost data.
#[derive(Debug)]
pub struct TransportError(pub String);

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "raft transport error: {}", self.0)
    }
}
impl std::error::Error for TransportError {}

/// Carries a partition's Raft RPCs to a target replica. The single method routes
/// `req` to the node hosting replica `target` of `partition` and returns its
/// answer. Implementations: [`LocalCluster`] (in-process) and, with leader
/// routing, a falcon-backed carrier.
pub trait RaftTransport: Send + Sync + 'static {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>>;

    /// [`send`](Self::send) with an explicit per-request deadline that
    /// replaces the transport's default request timeout. Used for snapshot
    /// chunks, whose size-scaled final deadline can exceed the default. The
    /// default ignores `timeout` (in-process transports have none).
    fn send_within<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
        _timeout: std::time::Duration,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        self.send(target, partition, req)
    }

    /// Whether member `target` is KNOWN to support cluster `feature` (#1664):
    /// the gate a leader consults before emitting data only a feature-aware
    /// member interprets. Unknown must answer `false` (fail toward "not
    /// supported"). In-process transports route to this same binary, so the
    /// default is `true`.
    fn peer_supports<'a>(&'a self, _target: NodeId, _feature: &'static str) -> BoxFuture<'a, bool> {
        Box::pin(async { true })
    }
    /// Whether member `target` is KNOWN to lack `feature`: it is linked and does
    /// not advertise it. A member without a link is unknown and answers `false`.
    fn peer_lacks<'a>(&'a self, _target: NodeId, _feature: &'static str) -> BoxFuture<'a, bool> {
        Box::pin(async { false })
    }
    /// Whether EVERY cluster member — not only this Raft group's — is known
    /// to support `feature` (#1949): the gate for behaviour whose effects
    /// cross partitions (a remote delivery lands on another group, possibly
    /// hosted by members outside this one). Unknown / unreachable answers
    /// `false`. In-process transports route to this same binary: `true`.
    fn cluster_supports<'a>(&'a self, _feature: &'static str) -> BoxFuture<'a, bool> {
        Box::pin(async { true })
    }
    /// Whether THIS node's own binary supports cluster `feature` (#2585).
    /// Every capability gate counts the local member too: a leader running a
    /// release without `feature` must never stamp it into an entry, or each
    /// upgraded follower records `feature` as required on receipt and, since
    /// that requirement is node-wide, refuses its links to this member for
    /// every partition. In-process transports are this same binary: `true`.
    fn local_supports(&self, _feature: &'static str) -> bool {
        true
    }
}

/// The node an inbound RPC names as its leader or candidate (`None` when its
/// vote names no node). The single source every inbound lineage guard reads.
pub fn sender_of(req: &RaftRpcRequest) -> Option<NodeId> {
    match req {
        RaftRpcRequest::AppendEntries(r) => Some(r.vote.leader_id().node_id),
        RaftRpcRequest::Vote(r) | RaftRpcRequest::PreVote(r) => Some(r.vote.leader_id().node_id),
        RaftRpcRequest::InstallSnapshot(r) => Some(r.vote.leader_id().node_id),
    }
}

/// Feeds an inbound RPC into a local Raft instance and returns its response. The
/// receiving half of any transport — the falcon server handler will call
/// this with the partition's hosted Raft once leader routing mounts the groups.
///
/// An RPC from another lineage's leader or candidate to a group whose sole
/// voter is this node is refused before openraft sees it (#4105, see
/// [`crate::lineage_guard`]).
pub async fn dispatch(
    raft: &crate::oraft::Raft,
    req: RaftRpcRequest,
) -> anyhow::Result<RaftRpcResponse> {
    let sender = sender_of(&req);
    // Read the membership from the Raft core itself, not its metrics: right
    // after `initialize()` the metrics may not be published yet, and an
    // empty voter set would let a superseded lineage's RPC through.
    // The node id is fixed at construction, so the metrics always carry it.
    let me = raft.metrics().borrow_watched().id;
    let replayed_vote = crate::raft::replayed_vote::ReplayedVote::of(raft);
    let replayed = replayed_vote.replays(raft).await?;
    let (voters, committed) = raft
        .with_raft_state(|s| {
            let ms = &s.membership_state;
            let voters: Vec<NodeId> = ms.effective().membership().voter_ids().collect();
            let committed: Vec<NodeId> = ms.committed().membership().voter_ids().collect();
            (voters, committed)
        })
        .await?;
    if crate::lineage_guard::refuses(me, &voters, &committed, replayed, sender) {
        anyhow::bail!(
            "raft rpc from node {sender:?} refused: node {me} is the sole voter of this \
             group, so the sender leads another lineage (#4105)"
        );
    }
    if let RaftRpcRequest::InstallSnapshot(r) = &req {
        let carried: Vec<NodeId> = r.meta.last_membership.membership().voter_ids().collect();
        if crate::lineage_guard::refuses_snapshot(me, &carried, sender) {
            anyhow::bail!(
                "snapshot from node {sender:?} refused: it names node {me} as the only voter, \
                 so it predates the lineage the sender leads (#4854)"
            );
        }
    }
    let _gate = match &req {
        RaftRpcRequest::PreVote(_) => None,
        _ => Some(crate::raft::election::VoteGate::of(raft).rpc().await),
    };
    Ok(match req {
        RaftRpcRequest::AppendEntries(r) => RaftRpcResponse::AppendEntries(
            AppendEntriesResponse::from(replayed_vote.append(raft, me, &voters, r).await?),
        ),
        RaftRpcRequest::Vote(r) => RaftRpcResponse::Vote(raft.vote(r).await?),
        RaftRpcRequest::PreVote(r) => RaftRpcResponse::PreVote(raft.pre_vote(r).await?),
        RaftRpcRequest::InstallSnapshot(r) => {
            let response = ChunkedSnapshotReceiver::install_snapshot(raft, r).await?;
            // The snapshot can carry the membership after the hand-off.
            replayed_vote.release_if_current(raft).await?;
            RaftRpcResponse::InstallSnapshot(response)
        }
    })
}

/// Cumulative bytes streamed to each replication target during `InstallSnapshot`,
/// keyed by target node id. openraft's leader-side metrics only expose a matched
/// `LogId` for a target, which stays `None` for the *whole* snapshot install — so
/// a large install that outlasts the fixed catch-up ceiling looks indistinguishable
/// from a dead learner and gets guillotined. This byte counter gives the hand-off
/// catch-up loop a leader-observable "install is actively transferring" signal, so
/// it can *extend* the deadline while bytes flow instead of aborting (ADR 0019
/// snapshot-transfer-aware deadline). Written by
/// [`PartitionConnection::full_snapshot`] after each acknowledged chunk; read
/// via [`crate::raft::RaftPartition::snapshot_bytes_sent`].
#[derive(Default)]
pub struct SnapshotSendProgress {
    bytes: Mutex<HashMap<NodeId, u64>>,
}

impl SnapshotSendProgress {
    /// Add an acknowledged chunk's byte count to `target`'s running total.
    fn record(&self, target: NodeId, chunk_len: usize) {
        let mut m = self.bytes.lock().unwrap_or_else(|e| e.into_inner());
        *m.entry(target).or_insert(0) += chunk_len as u64;
    }

    /// Cumulative bytes streamed to `target` so far, or `None` if no snapshot
    /// chunk has ever been sent to it (no install in progress).
    pub fn bytes_sent(&self, target: NodeId) -> Option<u64> {
        self.bytes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&target)
            .copied()
    }
}

/// The replication targets whose latest Raft RPC failed: unreachable, or
/// refused by the member. openraft's leader-side metrics keep a target's
/// matched log id across RPC errors, so a member that acknowledged us once and
/// refuses us now still reads as caught up there (#4104). Written by
/// [`PartitionConnection`] at its single send choke point; read via
/// [`crate::raft::RaftPartition::last_rpc_failed`].
#[derive(Default)]
pub struct FailedTargets(Mutex<HashSet<NodeId>>);

impl FailedTargets {
    /// Records the outcome of the latest answered RPC to `target`.
    fn record(&self, target: NodeId, failed: bool) {
        let mut targets = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if failed {
            targets.insert(target);
        } else {
            targets.remove(&target);
        }
    }

    /// Whether the latest RPC to `target` failed. `false` when none was sent.
    pub fn contains(&self, target: NodeId) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&target)
    }
}

/// The openraft [`RaftNetworkFactory`] for one partition: every connection it
/// mints carries that partition's RPCs over the shared [`RaftTransport`].
#[derive(Clone)]
pub struct PartitionNetwork {
    transport: Arc<dyn RaftTransport>,
    partition: u64,
    /// Shared with the owning [`RaftPartition`](crate::raft::RaftPartition) so the
    /// hand-off catch-up loop can observe snapshot-transfer byte progress.
    snapshot_progress: Arc<SnapshotSendProgress>,
    /// Outbound gate shared with the owning member: while `false` every RPC
    /// this member would send parks before touching the transport, so it
    /// cannot replicate (#2241: a legacy partition-0 owner
    /// must not ship its legacy log before compacting it).
    outbound_open: Arc<AtomicBool>,
    /// The capped payload size checks of each target (#4706 review).
    size_checks: SenderCodecGates,
    failed_targets: Arc<FailedTargets>,
    log_io: Option<HungLog>,
}

/// This member's log I/O, and how long it may hang before the member stops
/// sending AppendEntries (#4711).
type HungLog = (crate::log_io_watch::LogIoWatch, std::time::Duration);

impl PartitionNetwork {
    pub fn new(
        transport: Arc<dyn RaftTransport>,
        partition: u64,
        snapshot_progress: Arc<SnapshotSendProgress>,
    ) -> Self {
        Self::with_outbound_gate(
            transport,
            partition,
            snapshot_progress,
            Arc::new(AtomicBool::new(true)),
        )
    }

    /// [`new`](Self::new) with an explicit outbound gate (see `outbound_open`).
    pub fn with_outbound_gate(
        transport: Arc<dyn RaftTransport>,
        partition: u64,
        snapshot_progress: Arc<SnapshotSendProgress>,
        outbound_open: Arc<AtomicBool>,
    ) -> Self {
        Self {
            transport,
            partition,
            snapshot_progress,
            outbound_open,
            size_checks: SenderCodecGates::default(),
            failed_targets: Arc::default(),
            log_io: None,
        }
    }

    /// For questions to the voters that openraft does not ask itself (#5282).
    pub(crate) fn voter_probe(&self) -> VoterProbe {
        VoterProbe {
            transport: self.transport.clone(),
            partition: self.partition,
            outbound_open: self.outbound_open.clone(),
        }
    }

    /// Falls silent as a leader once `log` has hung for `limit`.
    pub(crate) fn silent_when_log_hangs(
        mut self,
        log: crate::log_io_watch::LogIoWatch,
        limit: std::time::Duration,
    ) -> Self {
        self.log_io = Some((log, limit));
        self
    }

    /// The targets whose latest RPC failed, shared with the owning
    /// [`RaftPartition`](crate::raft::RaftPartition).
    pub fn failed_targets(&self) -> Arc<FailedTargets> {
        self.failed_targets.clone()
    }
}

impl RaftNetworkFactory<RaftConfig> for PartitionNetwork {
    /// A native [`RaftNetworkV2`] connection (#3400): the snapshot is sent by
    /// the app-side [`PartitionConnection::full_snapshot`], which still chunks
    /// it into the 0.9 `InstallSnapshot` RPCs, so the wire is unchanged.
    type Network = PartitionConnection;

    async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Self::Network {
        PartitionConnection {
            transport: self.transport.clone(),
            partition: self.partition,
            target,
            snapshot_progress: self.snapshot_progress.clone(),
            outbound_open: self.outbound_open.clone(),
            size_checks: self.size_checks.of(self.partition, target),
            failed_targets: self.failed_targets.clone(),
            log_io: self.log_io.clone(),
            copy_limit: crate::raft::debug_copy_limit,
        }
    }
}

/// Why [`PartitionConnection::send`] produced no response.
enum SendFailure {
    /// The transport failed: the target is unreachable.
    Transport(TransportError),
    /// The outbound gate stayed held past the RPC's ttl.
    Parked(TransportError),
}

/// Asks the voters of a partition on behalf of the member, outside openraft
/// (#5282). It goes through the same outbound gate as the member's own RPCs.
pub(crate) struct VoterProbe {
    transport: Arc<dyn RaftTransport>,
    partition: u64,
    outbound_open: Arc<AtomicBool>,
}

impl VoterProbe {
    pub(crate) fn partition(&self) -> u64 {
        self.partition
    }

    /// The answer of `voter` to a pre-vote. `None`: it gave none, cannot decode
    /// the question, or the member may not send yet.
    pub(crate) async fn ask(&self, voter: NodeId, req: RaftRpcRequest) -> Option<RaftRpcResponse> {
        let open = || self.outbound_open.load(Ordering::SeqCst);
        if !open()
            || self
                .transport
                .peer_lacks(voter, FEATURE_RAFT_PRE_VOTE)
                .await
        {
            return None;
        }
        let reply = self.transport.send(voter, self.partition, req).await.ok();
        // Held since: a suspended member must not count the answer (#4312).
        reply.filter(|_| open())
    }
}

/// A connection to one target replica of one partition.
pub struct PartitionConnection {
    transport: Arc<dyn RaftTransport>,
    partition: u64,
    target: NodeId,
    snapshot_progress: Arc<SnapshotSendProgress>,
    outbound_open: Arc<AtomicBool>,
    size_checks: CodecGate,
    failed_targets: Arc<FailedTargets>,
    log_io: Option<HungLog>,
    /// Debug hook (#4995): how much of the partition the target may be sent.
    /// Never limited in production.
    copy_limit: fn(u64, Option<u64>) -> Option<u64>,
}

impl PartitionConnection {
    async fn lacks_pre_vote(&self) -> bool {
        self.transport
            .peer_lacks(self.target, FEATURE_RAFT_PRE_VOTE)
            .await
    }

    /// Sends one RPC — the single choke point every RPC kind goes through.
    /// While the outbound gate is held the RPC PARKS here (nothing reaches the
    /// transport) until released or openraft's per-RPC timeout cancels it.
    /// Parking, not failing: an `Unreachable` error puts openraft's
    /// replication stream into backoff, which drops the data events queued
    /// meanwhile and can leave the target's in-flight replication stuck, so
    /// the released member would never resume shipping to it.
    ///
    /// openraft 0.10 has no `append_entries_timeout` to cancel a parked RPC
    /// (#3399), and a replication request still in flight holds back log
    /// purge (`try_purge_log`). So the park is bounded here by the RPC's
    /// `hard_ttl`: past it the RPC fails with a `Network` error, which (like
    /// 0.9's timeout) clears the in-flight request without forcing backoff.
    ///
    /// The reply waits on the gate too (#4312): a member suspended while an
    /// RPC was in flight must not count that vote or acknowledgement towards
    /// a quorum.
    ///
    /// The debug limit of the target (#4995) is applied in [`Self::send_within`],
    /// so no RPC kind can carry more past it.
    async fn send(
        &self,
        req: RaftRpcRequest,
        option: &RPCOption,
    ) -> Result<RaftRpcResponse, SendFailure> {
        self.send_within(req, option, None).await
    }

    /// [`send`](Self::send) with an explicit transport-level request deadline
    /// (`None` = the transport's default), so a size-scaled snapshot chunk
    /// deadline is not capped by the peer link's fixed request timeout.
    async fn send_within(
        &self,
        mut req: RaftRpcRequest,
        option: &RPCOption,
        timeout: Option<std::time::Duration>,
    ) -> Result<RaftRpcResponse, SendFailure> {
        let ttl = option.hard_ttl();
        self.outbound_opened(ttl).await?;
        let cut = match (self.copy_limit)(self.partition, Some(self.target)) {
            Some(limit) => crate::raft::cut_copy(limit, &mut req),
            None => crate::raft::Cut::Nothing,
        };
        let sent = match timeout {
            Some(t) => {
                self.transport
                    .send_within(self.target, self.partition, req, t)
                    .await
            }
            None => self.transport.send(self.target, self.partition, req).await,
        };
        self.failed_targets.record(self.target, sent.is_err());
        self.outbound_opened(ttl).await?;
        sent.and_then(|resp| cut.answer(resp).map_err(|e| TransportError(e.into())))
            .map_err(SendFailure::Transport)
    }

    /// Resolves once the outbound gate is open, or fails after `ttl`.
    async fn outbound_opened(&self, ttl: std::time::Duration) -> Result<(), SendFailure> {
        let opened = async {
            while !self.outbound_open.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(ttl, opened).await.map_err(|_| {
            SendFailure::Parked(TransportError(format!(
                "raft outbound held past the rpc ttl ({ttl:?}) (partition {}, target {})",
                self.partition, self.target
            )))
        })
    }

    /// Resolves once this member's log makes progress, or fails after `ttl`: a
    /// leader whose disk hangs must lose its leadership, so its followers may not
    /// hear from it. Every AppendEntries counts, not only the periodic heartbeats:
    /// a linearizable read broadcasts one too.
    async fn log_progresses(&self, ttl: std::time::Duration) -> Result<(), SendFailure> {
        let Some((log, limit)) = &self.log_io else {
            return Ok(());
        };
        if log.hung_for() < *limit {
            return Ok(());
        }
        tracing::error!(
            partition = self.partition,
            target = self.target,
            "raft log I/O has made no progress in {limit:?}; not sending as leader"
        );
        let progresses = async {
            while log.hung_for() >= *limit {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(ttl, progresses).await.map_err(|_| {
            SendFailure::Parked(TransportError(format!(
                "raft log I/O hangs (partition {}, target {})",
                self.partition, self.target
            )))
        })
    }

    /// Maps a [`SendFailure`] to the openraft error it surfaces as.
    fn failed(&self, f: SendFailure) -> RPCError<RaftConfig> {
        match f {
            SendFailure::Transport(e) => self.unreachable(e),
            SendFailure::Parked(e) => RPCError::Network(NetworkError::<RaftConfig>::new(&e)),
        }
    }

    /// Maps a transport failure to a retryable openraft [`Unreachable`] error.
    fn unreachable(&self, e: TransportError) -> RPCError<RaftConfig> {
        RPCError::Unreachable(Unreachable::new(&NetworkError::<RaftConfig>::new(&e)))
    }

    /// A response of the wrong RPC kind is a protocol bug; surface it as a
    /// retryable network error rather than panicking the raft core.
    fn mismatch(&self) -> RPCError<RaftConfig> {
        let e = TransportError(format!(
            "raft transport returned a mismatched response kind (partition {}, target {})",
            self.partition, self.target
        ));
        RPCError::Unreachable(Unreachable::new(&NetworkError::<RaftConfig>::new(&e)))
    }
}

impl PartitionConnection {
    /// Sends one AppendEntries once this member's log progresses, and returns the
    /// follower's answer.
    async fn append_entries_answered(
        &self,
        req: AppendEntriesRequest<RaftConfig>,
        option: &RPCOption,
    ) -> Result<AppendResult<RaftConfig>, RPCError<RaftConfig>> {
        let prev_log_id = req.prev_log_id;
        let last_log_id = req.entries.last().map(|e| e.log_id).or(prev_log_id);
        self.log_progresses(option.hard_ttl())
            .await
            .map_err(|e| self.failed(e))?;
        let resp = self
            .append_entries_capped(req, option, max_rpc_payload_bytes())
            .await?;
        append_result(resp, prev_log_id, last_log_id).ok_or_else(|| self.mismatch())
    }

    /// Sends an AppendEntries within the decoded-RPC byte `cap` (#2302 review,
    /// #3399). openraft 0.10 removed the `PayloadTooLarge` retry, so an
    /// oversized request is shrunk here to its largest fitting prefix and ONLY
    /// that prefix is sent; the follower's answer is reported against what it
    /// received (see [`prefix_response`]), so a success acknowledges just the
    /// prefix and openraft sends the remainder as a fresh request. Never
    /// sending a tail fragment means no response can refer to a `prev_log_id`
    /// other than the original request's (a tail's `Conflict` forwarded for a
    /// request with `prev_log_id = None` panics openraft-legacy's adapter).
    /// The size check runs on the blocking pool (it walks the whole payload,
    /// like the codec, #1933).
    async fn append_entries_capped(
        &self,
        req: AppendEntriesRequest<RaftConfig>,
        option: &RPCOption,
        cap: usize,
    ) -> Result<AppendEntriesResponse<RaftConfig>, RPCError<RaftConfig>> {
        let mut next = req;
        // `Some(last)` once `next` is a strict prefix of the original request.
        let mut truncated: Option<Option<crate::oraft::LogId>> = None;
        let rpc = loop {
            let rpc = RaftRpcRequest::AppendEntries(next);
            let checked = if rpc.heavy_codec() {
                let slot = self
                    .size_checks
                    .slot()
                    .await
                    .map_err(|e| self.unreachable(TransportError(e)))?;
                let (checked, _slot) =
                    codec_gate::run(slot, move || check_append_entries_size(rpc, cap))
                        .await
                        .map_err(|e| self.unreachable(TransportError(e)))?;
                checked
            } else {
                Ok(rpc)
            };
            match checked.map_err(|b| *b) {
                Ok(rpc) => break rpc,
                Err((hint, RaftRpcRequest::AppendEntries(oversized))) => {
                    match split_append_entries(oversized, hint) {
                        Some((head, _tail)) => {
                            truncated = Some(head.entries.last().map(|e| e.log_id));
                            next = head;
                        }
                        None => {
                            return Err(self.unreachable(TransportError(
                                "raft append-entries split produced no smaller request".into(),
                            )));
                        }
                    }
                }
                Err((_, _)) => return Err(self.mismatch()),
            }
        };
        // The whole RPC (outbound park + transport) is bounded by the option's
        // ttl, which our `stream_append` set to the decoupled P2 deadline; the
        // same deadline reaches the transport so the link default cannot cap it.
        let deadline = option.hard_ttl();
        let resp =
            match tokio::time::timeout(deadline, self.send_within(rpc, option, Some(deadline)))
                .await
            {
                Ok(sent) => sent.map_err(|e| self.failed(e))?,
                Err(_) => {
                    let e = TransportError(format!(
                        "append-entries timed out after {deadline:?} (partition {}, target {})",
                        self.partition, self.target
                    ));
                    return Err(RPCError::Network(NetworkError::<RaftConfig>::new(&e)));
                }
            };
        match resp {
            RaftRpcResponse::AppendEntries(r) => Ok(prefix_response(r, truncated)),
            _ => Err(self.mismatch()),
        }
    }
}

/// Maps the follower's answer to a (possibly truncated) AppendEntries back to
/// the response for the ORIGINAL request (#3399). `truncated` is `None` when
/// the whole request was sent, else `Some(last log id of the sent prefix)`.
/// A full success on a prefix acknowledges only that prefix
/// (`PartialSuccess`), so openraft re-sends the rest. Every other answer is
/// forwarded unchanged: the prefix keeps the original `prev_log_id` and vote,
/// so a `Conflict`, `HigherVote` or `PartialSuccess` means the same for the
/// original request.
pub(crate) fn prefix_response<C: openraft::RaftTypeConfig>(
    resp: AppendEntriesResponse<C>,
    truncated: Option<Option<openraft::alias::LogIdOf<C>>>,
) -> AppendEntriesResponse<C> {
    match (resp, truncated) {
        (AppendEntriesResponse::Success, Some(last)) => AppendEntriesResponse::PartialSuccess(last),
        (r, _) => r,
    }
}

/// Converts the wire's v1 [`AppendEntriesResponse`] into openraft 0.10's
/// [`AppendResult`] for a request with `prev_log_id` / `last_log_id` (#3400).
/// Total, unlike openraft-legacy's `into_append_result` (which unwraps): a
/// `Conflict` on a request with no `prev_log_id` is impossible from a correct
/// follower (the empty prefix always matches), so it is reported as `None`, a
/// protocol fault the caller maps to a retryable network error.
pub(crate) fn append_result<C: openraft::RaftTypeConfig>(
    resp: AppendEntriesResponse<C>,
    prev_log_id: Option<openraft::alias::LogIdOf<C>>,
    last_log_id: Option<openraft::alias::LogIdOf<C>>,
) -> Option<AppendResult<C>> {
    Some(match resp {
        AppendEntriesResponse::Success => Ok(last_log_id),
        AppendEntriesResponse::PartialSuccess(log_id) => Ok(log_id),
        AppendEntriesResponse::Conflict(last) => Err(AppendError::Conflict {
            log_id: prev_log_id?,
            hint: last.map(|l| ConflictHint::new(vec![l])),
        }),
        AppendEntriesResponse::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
    })
}

/// The deadline of one AppendEntries RPC (P2, #3402): openraft's ttl
/// (`heartbeat_interval`) raised to the configured, heartbeat-decoupled
/// `configured` deadline. Never shorter than openraft's ttl.
pub(crate) fn append_entries_deadline(
    openraft_ttl: std::time::Duration,
    configured: std::time::Duration,
) -> std::time::Duration {
    openraft_ttl.max(configured)
}

/// The deadline of one `InstallSnapshot` chunk RPC sent by
/// [`PartitionConnection::full_snapshot`] (#3400). `per_chunk` is openraft's
/// `install_snapshot_timeout` (the RPC's `hard_ttl`). A non-final chunk only
/// transfers, so it gets `per_chunk`. The FINAL chunk's RPC returns only after
/// the receiver has applied the whole snapshot, so its deadline scales with the
/// snapshot size: `per_chunk * ceil(total / chunk)` (at least `per_chunk`).
/// This restores the size-scaled final-segment deadline the vendored 0.9
/// transport carried; a fixed one aborts and restarts a large install forever.
pub(crate) fn snapshot_chunk_deadline(
    per_chunk: std::time::Duration,
    total: u64,
    chunk: u64,
    done: bool,
) -> std::time::Duration {
    if !done {
        return per_chunk;
    }
    let chunks = if chunk == 0 {
        1
    } else {
        total.div_ceil(chunk).max(1)
    };
    per_chunk.saturating_mul(u32::try_from(chunks).unwrap_or(u32::MAX))
}

impl PartitionConnection {
    /// Sends one `InstallSnapshot` chunk within `deadline` and records its
    /// acknowledged bytes (the hand-off catch-up loop reads that progress).
    async fn install_snapshot_chunk(
        &self,
        req: InstallSnapshotRequest<RaftConfig>,
        deadline: std::time::Duration,
    ) -> Result<InstallSnapshotResponse<RaftConfig>, StreamingError<RaftConfig>> {
        let chunk_len = req.data.len();
        let option = RPCOption::new(deadline);
        let sent = tokio::time::timeout(
            deadline,
            self.send_within(
                RaftRpcRequest::InstallSnapshot(req),
                &option,
                Some(deadline),
            ),
        )
        .await;
        let resp = match sent {
            Ok(Ok(resp)) => resp,
            Ok(Err(f)) => return Err(self.failed(f).into()),
            Err(_) => {
                let e = TransportError(format!(
                    "install-snapshot chunk timed out after {deadline:?} (partition {}, target {})",
                    self.partition, self.target
                ));
                return Err(StreamingError::Network(NetworkError::<RaftConfig>::new(&e)));
            }
        };
        match resp {
            RaftRpcResponse::InstallSnapshot(r) => {
                // Record the acknowledged chunk so the hand-off catch-up loop sees
                // the install actively transferring and extends its deadline.
                self.snapshot_progress.record(self.target, chunk_len);
                Ok(r)
            }
            _ => Err(self.mismatch().into()),
        }
    }
}

impl RaftNetworkV2<RaftConfig> for PartitionConnection {
    type SnapshotData = crate::raft::SnapshotFile;

    /// P2 (#3402): openraft opens every replication and heartbeat stream with
    /// an `RPCOption` whose ttl is `heartbeat_interval`. Replace it with the
    /// heartbeat-decoupled AppendEntries deadline
    /// ([`crate::raft::append_entries_timeout`]) so a busy-but-alive follower
    /// is not cut off at one heartbeat, then send the requests sequentially.
    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        option: RPCOption,
    ) -> BoxFuture<
        's,
        Result<
            futures_util::stream::BoxStream<
                's,
                Result<AppendResult<RaftConfig>, RPCError<RaftConfig>>,
            >,
            RPCError<RaftConfig>,
        >,
    >
    where
        S: futures_util::Stream<Item = AppendEntriesRequest<RaftConfig>> + Send + Unpin + 'static,
    {
        let deadline =
            append_entries_deadline(option.hard_ttl(), crate::raft::append_entries_timeout());
        openraft::network::stream_append_sequential(self, input, RPCOption::new(deadline))
    }

    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<RaftConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<RaftConfig>, RPCError<RaftConfig>> {
        let has_entries = !req.entries.is_empty();
        let sent_at = tokio::time::Instant::now();
        let result = self.append_entries_answered(req, &option).await;
        // Measured over the whole request: the transport, the outbound gate and
        // a hung log can each use up the deadline.
        if sent_at.elapsed() >= option.hard_ttl() {
            crate::raft::append_timeouts::record(has_entries);
        }
        result
    }

    async fn vote(
        &mut self,
        req: VoteRequest<RaftConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<RaftConfig>, RPCError<RaftConfig>> {
        let resp = self
            .send(RaftRpcRequest::Vote(req), &option)
            .await
            .map_err(|e| self.failed(e))?;
        match resp {
            RaftRpcResponse::Vote(r) => Ok(r),
            _ => Err(self.mismatch()),
        }
    }

    /// Pre-vote (#4156): a member that could not hear the leader for a while (a
    /// slow append, a cut link) asks first, and a group with a live leader
    /// refuses, so it does not depose that leader.
    ///
    /// A peer that cannot answer counts as granting, so a rolling upgrade elects
    /// as before. A peer that cannot be REACHED must not: an isolated member
    /// would grant itself a quorum.
    async fn pre_vote(
        &mut self,
        req: VoteRequest<RaftConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<RaftConfig>, RPCError<RaftConfig>> {
        let granted = VoteResponse::new(req.vote, None, true);
        if self.lacks_pre_vote().await {
            return Ok(granted);
        }
        match self.send(RaftRpcRequest::PreVote(req), &option).await {
            Ok(RaftRpcResponse::PreVote(r)) => Ok(r),
            Ok(_) => Err(self.mismatch()),
            // This request may have opened the first link to the peer.
            Err(_) if self.lacks_pre_vote().await => Ok(granted),
            Err(e) => Err(self.failed(e)),
        }
    }

    /// App-side snapshot transfer (#3400): reads the snapshot file in
    /// `snapshot_max_chunk_size` chunks and sends each as a 0.9-wire
    /// `InstallSnapshot` RPC, which the target's [`dispatch`] feeds to
    /// openraft-legacy's chunked receiver — so a 0.9 peer and a 0.10 peer
    /// interoperate during a rolling upgrade. Unlike openraft-legacy's sender,
    /// a failed chunk is returned to openraft (which retries the whole
    /// transfer under a fresh snapshot id) rather than retried in place: an
    /// in-place retry against a receiver that lost its partial state would
    /// loop on a mismatched offset until cancelled.
    async fn full_snapshot(
        &mut self,
        vote: crate::oraft::Vote,
        snapshot: crate::oraft::Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<RaftConfig>, StreamingError<RaftConfig>> {
        let chunk_size = option.snapshot_chunk_size().unwrap_or_else(|| {
            usize::try_from(snapshot_chunk_bytes_for_cap(max_rpc_payload_bytes()))
                .unwrap_or(usize::MAX)
        });
        self.send_snapshot_chunked(vote, snapshot, cancel, option.hard_ttl(), chunk_size)
            .await
    }
}

impl PartitionConnection {
    /// The body of [`RaftNetworkV2::full_snapshot`], with the chunk size and
    /// per-chunk deadline explicit (openraft's `RPCOption` hides its chunk-size
    /// setter, so tests drive this directly).
    async fn send_snapshot_chunked(
        &self,
        vote: crate::oraft::Vote,
        snapshot: crate::oraft::Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        per_chunk: std::time::Duration,
        chunk_size: usize,
    ) -> Result<SnapshotResponse<RaftConfig>, StreamingError<RaftConfig>> {
        send_snapshot_in_chunks(vote, snapshot, cancel, chunk_size, |req, total| {
            let deadline = snapshot_chunk_deadline(per_chunk, total, chunk_size as u64, req.done);
            self.install_snapshot_chunk(req, deadline)
        })
        .await
    }
}

/// Sends `snapshot` as 0.9-wire `InstallSnapshot` chunks of `chunk_size` bytes.
/// `send` carries one chunk; it also gets the size of the whole snapshot.
pub(crate) async fn send_snapshot_in_chunks<C, SD, F, Fut>(
    vote: openraft::alias::VoteOf<C>,
    mut snapshot: openraft::alias::SnapshotOf<C, SD>,
    cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
    chunk_size: usize,
    send: F,
) -> Result<SnapshotResponse<C>, StreamingError<C>>
where
    C: openraft::RaftTypeConfig,
    openraft::alias::VoteOf<C>: PartialOrd,
    SD: tokio::io::AsyncRead + tokio::io::AsyncSeek + Unpin + Send + 'static,
    F: Fn(InstallSnapshotRequest<C>, u64) -> Fut + Send,
    Fut: Future<Output = Result<InstallSnapshotResponse<C>, StreamingError<C>>> + Send,
{
    use std::io::SeekFrom;

    use futures_util::FutureExt;
    use openraft::{ErrorSubject, ErrorVerb, ToStorageResult};
    use tokio::io::{AsyncReadExt, AsyncSeekExt};

    // One id per transfer: a retransmission must never be taken for the
    // continuation of an earlier aborted transfer.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let last_index = snapshot.meta.last_log_id.as_ref().map(|l| l.index);
    let snapshot_id = format!("{}-{}-{nanos}", last_index.unwrap_or(0), std::process::id());
    let meta = openraft_legacy::network_v1::SnapshotMeta::new(snapshot.meta.clone(), snapshot_id);
    let subject = || {
        (
            ErrorSubject::Snapshot(Some(snapshot.meta.signature())),
            ErrorVerb::Read,
        )
    };
    let chunk_size = chunk_size.max(1);
    let file = &mut snapshot.snapshot;
    let end = file.seek(SeekFrom::End(0)).await.sto_res(subject)?;
    file.seek(SeekFrom::Start(0)).await.sto_res(subject)?;

    let mut cancel = std::pin::pin!(cancel);
    let mut offset: u64 = 0;
    loop {
        if let Some(closed) = cancel.as_mut().now_or_never() {
            return Err(closed.into());
        }
        let mut buf = Vec::with_capacity(chunk_size);
        while buf.len() < chunk_size {
            if file.read_buf(&mut buf).await.sto_res(subject)? == 0 {
                break;
            }
        }
        let n_read = buf.len() as u64;
        let done = offset.saturating_add(n_read) >= end;
        let req = InstallSnapshotRequest {
            vote: vote.clone(),
            meta: meta.clone(),
            offset,
            data: buf,
            done,
        };
        // Race the chunk RPC against cancellation: a cancel that lands
        // while a (possibly size-scaled) RPC is pending must release the
        // obsolete transfer at once, not after the deadline expires.
        let resp = tokio::select! {
            biased;
            closed = cancel.as_mut() => return Err(closed.into()),
            resp = send(req, end) => resp?,
        };
        // Only a strictly HIGHER vote ends the transfer early (openraft
        // turns it into HigherVote). A non-final chunk may legitimately
        // answer a lower vote: the chunked receiver adopts the sender's
        // vote only when the final chunk installs, so stopping on `!=`
        // would report success before the snapshot is installed.
        if done || resp.vote > vote {
            return Ok(SnapshotResponse::new(resp.vote));
        }
        offset = offset.saturating_add(n_read);
    }
}

/// A transport that always fails — used for a single-voter group, which never
/// sends an RPC (its quorum is itself), so `send` is unreachable in practice.
pub struct NullTransport;

impl RaftTransport for NullTransport {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        _req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        Box::pin(async move {
            Err(TransportError(format!(
                "no raft transport configured (partition {partition}, target {target})"
            )))
        })
    }
}

/// An in-process transport that routes RPCs directly into peers' Raft instances.
/// Registered handles are looked up by `(partition, node)`; cloning shares the
/// same registry, so all members and the transport see one map.
#[derive(Clone, Default)]
pub struct LocalCluster {
    #[allow(clippy::type_complexity)]
    nodes: Arc<Mutex<HashMap<(u64, NodeId), crate::oraft::Raft>>>,
}

impl LocalCluster {
    /// Publishes a node's Raft handle so peers can reach it. Call once per member
    /// after `Raft::new` and before driving the group.
    pub fn register(&self, partition: u64, node: NodeId, raft: crate::oraft::Raft) {
        self.nodes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((partition, node), raft);
    }

    /// Cuts `node` off: peers can no longer reach it until it registers again.
    #[cfg(test)]
    pub(crate) fn unregister(&self, partition: u64, node: NodeId) {
        self.nodes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(partition, node));
    }
}

impl RaftTransport for LocalCluster {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        let raft = self
            .nodes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(partition, target))
            .cloned();
        Box::pin(async move {
            let raft = raft.ok_or_else(|| {
                TransportError(format!(
                    "no registered node {target} for partition {partition}"
                ))
            })?;
            dispatch(&raft, req)
                .await
                .map_err(|e| TransportError(e.to_string()))
        })
    }
}

/// The production transport: carries a partition's Raft RPCs to peer nodes over
/// the cluster's existing falcon WebSocket. The target [`NodeId`] is the
/// cluster node id, so it maps straight onto the [`PeerSet`] uplink; the RPC is
/// serialized into a [`nano_falcon_protocol::ClientFrame::Raft`] frame and the
/// peer answers with the serialized [`RaftRpcResponse`] in its `CommandResult`.
#[derive(Clone)]
pub struct PeerTransport {
    peers: PeerSet,
    /// This node's own feature support (#2585), the answer to
    /// [`RaftTransport::local_supports`].
    local: LocalFeatureSupport,
    /// The capped encodes of each partition and target (#4706 review).
    encodes: SenderCodecGates,
}

/// Whether this node's own binary supports a cluster feature (#2585). Always
/// `true` in production; a mixed-version test models an older release by
/// answering `false` for the features that release lacks.
pub type LocalFeatureSupport = Arc<dyn Fn(&str) -> bool + Send + Sync>;

impl PeerTransport {
    pub fn new(peers: PeerSet, local: LocalFeatureSupport) -> Self {
        Self {
            peers,
            local,
            encodes: SenderCodecGates::default(),
        }
    }
}

impl PeerTransport {
    /// Carries one RPC over the peer link; `timeout` overrides the link's
    /// default request timeout (`None` keeps it).
    async fn send_on_link(
        &self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
        timeout: Option<std::time::Duration>,
    ) -> Result<RaftRpcResponse, TransportError> {
        // Serialize the request straight to a JSON string (no intermediate
        // `serde_json::Value` DOM), then compress it for the wire when the
        // payload is large (big variable blobs); small control RPCs stay raw.
        // Derive the outbound feature requirement from the bytes we are
        // about to ship (#1661), not from a polled view of applied state:
        // an AppendEntries carrying an entry only a feature-aware binary can
        // decode makes that feature required BEFORE the link is chosen. This
        // covers recovery (retained, not-yet-applied entries replicated
        // before any tick), snapshot-restored state and every other path,
        // so a legacy peer can never be sent an undecodable entry.
        for feature in required_features_for(&req) {
            self.peers.require_feature(feature).await;
        }
        // #1933: serializing + deflating a batched AppendEntries (up to
        // `max_payload_entries` byte-bounded entries) is pure CPU that
        // counts against the AppendEntries deadline. Run it off the async
        // workers so it neither stalls the other partitions' replication
        // tasks sharing the worker nor is itself delayed by them.
        let kind = req.kind();
        // Stage timers record on drop too (#1933 review): openraft drops
        // this future on the AppendEntries deadline, and those misses
        // must land in the series as `outcome="cancelled"`.
        let encode_timer = crate::metrics::RaftRpcStageTimer::start("leader", "encode");
        let (rpc, compressed) = encode_timer
            .finish(encode_request_offloaded(req, &self.encodes.of(partition, target)).await)?;
        crate::metrics::observe_raft_rpc_wire_bytes(kind, rpc.len());
        // Link acquisition (connect lock / handshake) can itself consume
        // the deadline; time it as its own guarded stage (#1933 review).
        let link_timer = crate::metrics::RaftRpcStageTimer::start("leader", "link");
        let link = link_timer.finish(
            self.peers
                .raft_link(target as u32)
                .await
                .map_err(|e| TransportError(e.to_string())),
        )?;
        let rtt_timer = crate::metrics::RaftRpcStageTimer::start("leader", "round_trip");
        let result = rtt_timer.finish(
            link.raft_rpc_within(partition, rpc, compressed, timeout)
                .await
                .map_err(|e| TransportError(e.to_string())),
        )?;
        if result.status != 200 {
            return Err(TransportError(format!(
                "peer raft rpc returned status {} (partition {partition}, target {target})",
                result.status
            )));
        }
        let body = result
            .body
            .ok_or_else(|| TransportError("peer raft rpc returned no body".into()))?;
        serde_json::from_value(body).map_err(|e| TransportError(e.to_string()))
    }
}

impl RaftTransport for PeerTransport {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        Box::pin(self.send_on_link(target, partition, req, None))
    }

    fn send_within<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
        timeout: std::time::Duration,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        Box::pin(self.send_on_link(target, partition, req, Some(timeout)))
    }

    fn cluster_supports<'a>(&'a self, feature: &'static str) -> BoxFuture<'a, bool> {
        Box::pin(async move { self.peers.all_peers_support(feature).await })
    }

    fn peer_supports<'a>(&'a self, target: NodeId, feature: &'static str) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.peers
                .member_gate_supports(target as u32, feature)
                .await
        })
    }

    fn peer_lacks<'a>(&'a self, target: NodeId, feature: &'static str) -> BoxFuture<'a, bool> {
        Box::pin(async move { self.peers.peer_lacks(target as u32, feature).await })
    }

    fn local_supports(&self, feature: &'static str) -> bool {
        (self.local)(feature)
    }
}

/// The replicated-command features a peer must advertise to decode `req`
/// (#1661). Single canonical mapping from log content to wire requirement.
/// Includes the model-shape capabilities (#2750) of every process
/// definition a deploy or install entry carries.
pub fn required_features_for(req: &RaftRpcRequest) -> Vec<&'static str> {
    required_features_for_with(
        req,
        nanobpmn_engine_core::model_capability::element_kind_capability,
    )
}

/// [`required_features_for`] under an explicit model-shape capability
/// table, so a mixed-version test can model a not-yet-released element.
pub fn required_features_for_with(
    req: &RaftRpcRequest,
    capability_of: nanobpmn_engine_core::model_capability::CapabilityOf,
) -> Vec<&'static str> {
    use nano_falcon_protocol::cluster_join::{
        FEATURE_ADHOC_CONTAINER_OUTPUTS, FEATURE_ADHOC_SCRIPT_TOOLS, FEATURE_ADHOC_TOOL_BOUNDARIES,
        FEATURE_AUTHZ_ENFORCEMENT_POLICY, FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE,
        FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE, FEATURE_AUTHZ_ENFORCEMENT_POLICY_GUARD,
        FEATURE_BOUNDARY_CANCELING_LISTENERS, FEATURE_CALLER_ATTRIBUTION,
        FEATURE_CANCEL_SUSPENDED_INSTANCE, FEATURE_CLUSTER_VARIABLES, FEATURE_CONFIG_DISTRIBUTION,
        FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER, FEATURE_DEPLOYMENT_INSTALL_FRAGMENT,
        FEATURE_DEPLOYMENT_REUSED_DEFINITION, FEATURE_EVENT_GATEWAY_RUNTIME,
        FEATURE_EXPORTING_CONTROL, FEATURE_EXPORTING_REVISION, FEATURE_EXPORTING_SOFT_PAUSE,
        FEATURE_FAIL_JOB_VARIABLES, FEATURE_FANOUT_BOUNDS, FEATURE_FANOUT_BYTE_BOUNDS,
        FEATURE_FANOUT_TEARDOWN_CONTINUATIONS, FEATURE_GLOBAL_LISTENERS, FEATURE_IDENTITY,
        FEATURE_IDENTITY_REVISION, FEATURE_JOB_PRIORITY, FEATURE_MESSAGE_BUFFERING,
        FEATURE_MESSAGE_CORRELATION_ACK, FEATURE_MESSAGE_CORRELATION_ACK_V2,
        FEATURE_MESSAGE_CORRELATION_AUTHZ, FEATURE_PROCESS_INSTANCE_HISTORY_DELETION,
        FEATURE_RECEIVE_TASK, FEATURE_REPLICATED_LENIENT_COMPLETION, FEATURE_RESOURCE_DELETION,
        FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY, FEATURE_RESOURCE_DELETION_DRAIN,
        FEATURE_RESOURCE_DELETION_FENCE, FEATURE_RESOURCE_DELETION_HISTORY_INTENT,
        FEATURE_SCOPE_TEARDOWN_STAGES, FEATURE_SIGNAL_OUTPUT_STAGING,
        FEATURE_STAGED_DEPLOYMENT_INSTALL, FEATURE_START_ADMISSION_SHED,
        FEATURE_START_DISPATCH_ACK, FEATURE_STORED_VALUE_BOUNDS, FEATURE_STORED_VALUE_BOUNDS_V2,
        FEATURE_SUBSCRIPTION_PROCESS_ID, FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE,
        FEATURE_TERMINAL_DEADLINES, FEATURE_USAGE_METRICS,
    };
    use nanobpmn_engine_core::Command;
    let RaftRpcRequest::AppendEntries(r) = req else {
        return Vec::new();
    };
    let mut required = Vec::new();
    for entry in &r.entries {
        let crate::oraft::EntryPayload::Normal(batch) = &entry.payload else {
            continue;
        };
        for item in &batch.items {
            // A retained entry stamped while the group was fully upgraded must
            // not ship to a peer that would ignore the stamps (#1856 review).
            if !item.terminal_deadlines.is_empty()
                && !required.contains(&FEATURE_TERMINAL_DEADLINES)
            {
                required.push(FEATURE_TERMINAL_DEADLINES);
            }
            // #1949: an entry the leader enabled ack-paced remote buffered
            // delivery for would be applied local-only by a legacy peer.
            if item.remote_buffered_delivery && !required.contains(&FEATURE_MESSAGE_CORRELATION_ACK)
            {
                required.push(FEATURE_MESSAGE_CORRELATION_ACK);
            }
            // #2004: an entry that may latch the event-gateway runtime would
            // run the legacy race on a pre-#2004 peer.
            if item.event_gateway_runtime && !required.contains(&FEATURE_EVENT_GATEWAY_RUNTIME) {
                required.push(FEATURE_EVENT_GATEWAY_RUNTIME);
            }
            // #3464: an entry that may latch the boundary `canceling`-listener
            // deferral would interrupt synchronously on a pre-#3464 peer.
            if item.boundary_canceling_listeners
                && !required.contains(&FEATURE_BOUNDARY_CANCELING_LISTENERS)
            {
                required.push(FEATURE_BOUNDARY_CANCELING_LISTENERS);
            }
            // #2037: an entry that may record the v2 latch, or an ack
            // carrying the resolved element, is v2 output a v1 peer would
            // drop.
            let v2_ack = matches!(
                item.command,
                Command::AcknowledgeMessageCorrelation {
                    element_id: Some(_),
                    ..
                }
            );
            // #2280: a recorded `deleteHistory` intent would be dropped by a
            // legacy peer, whose `ResourceDeleted` then diverges the digest.
            if matches!(
                item.command,
                Command::DeleteResource {
                    delete_history: true,
                    ..
                }
            ) && !required.contains(&FEATURE_RESOURCE_DELETION_HISTORY_INTENT)
            {
                required.push(FEATURE_RESOURCE_DELETION_HISTORY_INTENT);
            }
            // #3209: only a drain-stamped deletion entry may drain (an older
            // peer would reject live instances, or delete under one, instead
            // and never decodes the drain record). An unstamped entry keeps
            // the legacy semantics every version applies alike, so it ships
            // to an older peer and a retained pre-upgrade log replays as it
            // was written.
            if matches!(
                item.command,
                Command::DeleteResource { drain: true, .. }
                    | Command::BeginResourceDeletion { drain: true, .. }
                    | Command::FenceResourceDeletion { drain: true, .. }
            ) && !required.contains(&FEATURE_RESOURCE_DELETION_DRAIN)
            {
                required.push(FEATURE_RESOURCE_DELETION_DRAIN);
            }
            // #3273/#3407: a drain-stamped `deleteHistory` deletion defers
            // its history cleanup (`HistoryCleanupDeferral`), a record an
            // older peer cannot decode.
            if matches!(
                item.command,
                Command::DeleteResource {
                    drain: true,
                    delete_history: true,
                    ..
                }
            ) && !required.contains(&FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY)
            {
                required.push(FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY);
            }
            if (item.message_correlation_ack_v2 || v2_ack)
                && !required.contains(&FEATURE_MESSAGE_CORRELATION_ACK_V2)
            {
                required.push(FEATURE_MESSAGE_CORRELATION_ACK_V2);
            }
            // #2404: an entry that may record the start-dispatch-ack latch,
            // or that carries one of its acknowledgement commands, is
            // undecodable (or silently legacy) on a peer without it.
            let start_ack_command = matches!(
                item.command,
                Command::AcknowledgeStartInstanceDispatch { .. }
                    | Command::SettleStartInstanceDispatch { .. }
                    // A marked dispatch: a peer without the feature ignores
                    // `ack_protocol` and would start it where an unlatched
                    // upgraded replica rejects it (r4792555159).
                    | Command::DispatchStartInstance {
                        ack_protocol: true,
                        ..
                    }
            );
            if (item.start_dispatch_ack || start_ack_command)
                && !required.contains(&FEATURE_START_DISPATCH_ACK)
            {
                required.push(FEATURE_START_DISPATCH_ACK);
            }
            // #2390: an entry marked for the input bounds would apply with
            // the previous release's limits on a peer without them.
            if item.stored_value_bounds && !required.contains(&FEATURE_STORED_VALUE_BOUNDS) {
                required.push(FEATURE_STORED_VALUE_BOUNDS);
            }
            // #2608: an entry marked for the shared DMN evaluation budget
            // would apply with v0.18.0's limits on a peer without it.
            if item.stored_value_bounds_v2 && !required.contains(&FEATURE_STORED_VALUE_BOUNDS_V2) {
                required.push(FEATURE_STORED_VALUE_BOUNDS_V2);
            }
            // #2277: a peer without it ignores the start-admission stamp and
            // would start the instances every other replica withholds.
            if item.start_admission_shed && !required.contains(&FEATURE_START_ADMISSION_SHED) {
                required.push(FEATURE_START_ADMISSION_SHED);
            }
            // #2578: an entry marked for the fan-out bounds would run
            // unbounded on a peer without them.
            if item.fanout_bounds && !required.contains(&FEATURE_FANOUT_BOUNDS) {
                required.push(FEATURE_FANOUT_BOUNDS);
            }
            // #632: an entry marked for the ad-hoc tool-boundary semantics
            // would route an interrupting tool boundary the previous way on
            // a peer without them.
            if item.adhoc_tool_boundaries && !required.contains(&FEATURE_ADHOC_TOOL_BOUNDARIES) {
                required.push(FEATURE_ADHOC_TOOL_BOUNDARIES);
            }
            // #2584: an entry marked for the fan-out emitted-bytes bound
            // would chunk a broadcast by count only on a peer without it.
            if item.fanout_byte_bounds && !required.contains(&FEATURE_FANOUT_BYTE_BOUNDS) {
                required.push(FEATURE_FANOUT_BYTE_BOUNDS);
            }
            // #3049: an entry marked for the fan-out teardown continuations
            // would tear a signal recipient's descendants down inline on a
            // peer without them.
            if item.fanout_teardown_continuations
                && !required.contains(&FEATURE_FANOUT_TEARDOWN_CONTINUATIONS)
            {
                required.push(FEATURE_FANOUT_TEARDOWN_CONTINUATIONS);
            }
            // #3698: an entry marked for the staged scope-teardown
            // announcements would announce every container at once on a peer
            // without them.
            if item.scope_teardown_stages && !required.contains(&FEATURE_SCOPE_TEARDOWN_STAGES) {
                required.push(FEATURE_SCOPE_TEARDOWN_STAGES);
            }
            // #4052: an entry marked for the staged signal recipient output
            // journals `SignalOutputStaged` records a peer without the
            // capability cannot decode.
            if item.signal_output_staging && !required.contains(&FEATURE_SIGNAL_OUTPUT_STAGING) {
                required.push(FEATURE_SIGNAL_OUTPUT_STAGING);
            }
            // #3080: an entry marked for the reused-definition record would
            // journal an identical redeployment's `DeploymentCreated`
            // without it on a peer without the capability.
            if item.deployment_reused_definition
                && !required.contains(&FEATURE_DEPLOYMENT_REUSED_DEFINITION)
            {
                required.push(FEATURE_DEPLOYMENT_REUSED_DEFINITION);
            }
            // #4222: an entry marked for the ad-hoc container output mappings
            // would complete the container without them on a peer without
            // the capability.
            if item.adhoc_container_outputs && !required.contains(&FEATURE_ADHOC_CONTAINER_OUTPUTS)
            {
                required.push(FEATURE_ADHOC_CONTAINER_OUTPUTS);
            }
            // #4237: an activating entry is cluster version 23, and every
            // replica latches each named capability on applying it, so a
            // peer must advertise the latch AND every capability it names.
            if !item.activate_capabilities.is_empty() {
                let latch = crate::raft::FEATURE_CAPABILITY_ACTIVATION_LATCH;
                if !required.contains(&latch) {
                    required.push(latch);
                }
                for name in &item.activate_capabilities {
                    // A name outside the table cannot decode; the decoder
                    // already refused it, so nothing to map here.
                    if let Some(feature) = crate::raft::LATCHABLE_FEATURES
                        .iter()
                        .find(|f| **f == name.as_str())
                        && !required.contains(feature)
                    {
                        required.push(feature);
                    }
                }
            }
            // #3278 (#3357 review): an entry marked `usage_assigned_at` is
            // cluster version 14, undecodable on a peer without usage
            // metrics; a retained marked entry must not ship to one.
            if item.usage_assigned_at && !required.contains(&FEATURE_USAGE_METRICS) {
                required.push(FEATURE_USAGE_METRICS);
            }
            // #2906: an entry marked for the ad-hoc script-tool semantics
            // would route a tool's job result the previous way on a peer
            // without them, and a script-task tool definition is undecodable
            // there.
            if (item.adhoc_script_tools || item.command.carries_adhoc_script_tools())
                && !required.contains(&FEATURE_ADHOC_SCRIPT_TOOLS)
            {
                required.push(FEATURE_ADHOC_SCRIPT_TOOLS);
            }
            // #2701: identity records (a command, or an install carrying a
            // live copy or a whole-state sync, possibly as a fragment) are
            // undecodable on a peer without identity.
            if command_carries_identity(&item.command) && !required.contains(&FEATURE_IDENTITY) {
                required.push(FEATURE_IDENTITY);
            }
            // #2827: the enforcement policy (command or installed record) is
            // undecodable on a peer without it, and #2828 misapplied by one
            // that does not enforce it (`-v2`). #3597: an entry stamped past
            // v0.24.1 (the leader's fence stamp) additionally needs a peer
            // that reads the stamp (`-v3`), and the replicated fence command
            // a peer that decodes it: the distinct fence capability, which a
            // #3455 `-v3` peer lacks.
            if item.command.carries_enforcement_policy()
                && !required.contains(&FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE)
            {
                required.push(FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE);
            }
            if item.command.carries_enforcement_policy()
                && item.enforcement_policy_fenced
                && !required.contains(&FEATURE_AUTHZ_ENFORCEMENT_POLICY)
            {
                required.push(FEATURE_AUTHZ_ENFORCEMENT_POLICY);
            }
            if matches!(item.command, Command::FenceEnforcementPolicy)
                && !required.contains(&FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE)
            {
                required.push(FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE);
            }
            // #4091: the guarded policy command is undecodable on a peer
            // without it.
            if matches!(
                item.command,
                Command::Identity {
                    command: nanobpmn_engine_core::identity::IdentityCommand::SetEnforcementPolicyGuarded { .. },
                    ..
                }
            ) && !required.contains(&FEATURE_AUTHZ_ENFORCEMENT_POLICY_GUARD)
            {
                required.push(FEATURE_AUTHZ_ENFORCEMENT_POLICY_GUARD);
            }
            // #2803: identity revisions (a stamping command, or an install
            // carrying a stamped record) are dropped by a peer without them.
            if item.command.carries_identity_revision()
                && !required.contains(&FEATURE_IDENTITY_REVISION)
            {
                required.push(FEATURE_IDENTITY_REVISION);
            }
            // #3606: a configuration write marked for the ordered
            // distribution semantics (#3733), a revisioned copy or an
            // acknowledgement is applied differently (or not decoded) by a
            // peer without it. An UNMARKED write journals the previous
            // release's records, so it ships to an older peer.
            if (item.config_distribution || item.command.carries_distribution_revision())
                && !required.contains(&FEATURE_CONFIG_DISTRIBUTION)
            {
                required.push(FEATURE_CONFIG_DISTRIBUTION);
            }
            // #3927: a peer without the envelope bit drops it on decode and
            // re-encodes its log without it, so its committed bytes (and its
            // routed openings) would diverge from the leader's.
            if item.subscription_process_id
                && !required.contains(&FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE)
            {
                required.push(FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE);
            }
            // #2751: a receive-task definition (deploy command or install
            // record) is undecodable on a peer without it.
            if item.command.carries_receive_task() && !required.contains(&FEATURE_RECEIVE_TASK) {
                required.push(FEATURE_RECEIVE_TASK);
            }
            // #2700: a peer without it ignores the caller and journals no
            // `CallerAttributed` record, so its digest chain would diverge.
            if item.caller.is_some() && !required.contains(&FEATURE_CALLER_ATTRIBUTION) {
                required.push(FEATURE_CALLER_ATTRIBUTION);
            }
            // #2750: a deployment carrying a model shape (an `ElementKind`
            // variant) newer than a peer's release is undecodable there.
            for cap in item.command.required_model_capabilities_with(capability_of) {
                if !required.contains(&cap) {
                    required.push(cap);
                }
            }
            // #3454: a legacy peer would authorize a synchronous correlation
            // as a publication and diverge. Accumulated independently of the
            // single-feature match below, so a correlation that also buffers
            // or carries a message id requires both capabilities.
            if matches!(
                item.command,
                Command::CorrelateMessage {
                    synchronous_correlation: true,
                    ..
                }
            ) && !required.contains(&FEATURE_MESSAGE_CORRELATION_AUTHZ)
            {
                required.push(FEATURE_MESSAGE_CORRELATION_AUTHZ);
            }
            // #3427: a legacy exporting-control peer discards the revision
            // and would apply the command with different semantics.
            if matches!(item.command, Command::SetExportingPhase { revision, .. } if revision != 0)
                && !required.contains(&FEATURE_EXPORTING_REVISION)
            {
                required.push(FEATURE_EXPORTING_REVISION);
            }
            // #3430: a pre-#3430 peer applies a soft pause without the atomic
            // hold and phase-restore guarantees soft pause relies on.
            if matches!(
                item.command,
                Command::SetExportingPhase {
                    phase: nanobpmn_engine_core::ExportingPhase::SoftPaused,
                    ..
                }
            ) && !required.contains(&FEATURE_EXPORTING_SOFT_PAUSE)
            {
                required.push(FEATURE_EXPORTING_SOFT_PAUSE);
            }
            // #3595: a legacy peer drops the canonical subscription's process
            // id and would authorize a correlation matching it differently.
            if matches!(
                item.command,
                Command::OpenMessageSubscription {
                    process_id: Some(_),
                    ..
                }
            ) && !required.contains(&FEATURE_SUBSCRIPTION_PROCESS_ID)
            {
                required.push(FEATURE_SUBSCRIPTION_PROCESS_ID);
            }
            let feature = match item.command {
                Command::SetLenientCompletion { .. } => FEATURE_REPLICATED_LENIENT_COMPLETION,
                Command::SetExportingPhase { .. } => FEATURE_EXPORTING_CONTROL,
                Command::CreateClusterVariable { .. }
                | Command::UpdateClusterVariable { .. }
                | Command::DeleteClusterVariable { .. } => FEATURE_CLUSTER_VARIABLES,
                Command::CreateGlobalTaskListener { .. }
                | Command::UpdateGlobalTaskListener { .. }
                | Command::DeleteGlobalTaskListener { .. } => FEATURE_GLOBAL_LISTENERS,
                // #1874: a positive TTL buffers and a message id changes the
                // command seed; a legacy peer would ignore both and diverge.
                Command::CorrelateMessage {
                    time_to_live,
                    ref message_id,
                    ..
                } if time_to_live.is_some_and(|ttl| ttl > 0) || message_id.is_some() => {
                    FEATURE_MESSAGE_BUFFERING
                }
                Command::CancelInstance {
                    terminate_suspended: true,
                    ..
                } => FEATURE_CANCEL_SUSPENDED_INSTANCE,
                // #4663: a legacy peer ignores the priority and diverges.
                Command::UpdateJob {
                    priority: Some(_), ..
                } => FEATURE_JOB_PRIORITY,
                // #2614: a legacy peer ignores failure variables and diverges.
                Command::FailJob { ref variables, .. } if !variables.is_empty() => {
                    FEATURE_FAIL_JOB_VARIABLES
                }
                Command::AcknowledgeMessageCorrelation { .. }
                | Command::ResumeMessageSubscription { .. }
                | Command::ConfirmMessageSubscriptionResume { .. }
                | Command::SettleMessageCorrelationReceipt { .. }
                | Command::CorrelateMessageSubscription {
                    ack_partition: Some(_),
                    ..
                } => FEATURE_MESSAGE_CORRELATION_ACK,
                Command::DeleteProcessInstanceHistory { .. } => {
                    FEATURE_PROCESS_INSTANCE_HISTORY_DELETION
                }
                Command::DeleteResource { .. } => FEATURE_RESOURCE_DELETION,
                // #2387: a staged install batch (entry version 3) is
                // published at once by a pre-staging replica, so it never
                // ships to a peer that does not advertise staging.
                // #2423: a marker-published staged batch needs the commit
                // marker, which a staging-only replica cannot decode.
                // #2420: a fragment-carrying batch needs fragment
                // reassembly, which a marker-only replica would skip.
                Command::InstallDeployment {
                    fragment: Some(_), ..
                } => FEATURE_DEPLOYMENT_INSTALL_FRAGMENT,
                Command::InstallDeployment { stage, .. } if stage.is_marked() => {
                    FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER
                }
                Command::InstallDeployment { stage, .. } if !stage.is_publish() => {
                    FEATURE_STAGED_DEPLOYMENT_INSTALL
                }
                Command::ActivateDeploymentInstallStaging {} => FEATURE_STAGED_DEPLOYMENT_INSTALL,
                // #2447: the deletion attempt (opened on partition 0, carried
                // by every fence and release) is part of the unreleased fence
                // capability and ships inside the v0.16.0 upgrade boundary.
                // The release outbox (#2447) rides the same unreleased
                // capability, so an older member never sees its records.
                Command::FenceResourceDeletion { .. }
                | Command::BeginResourceDeletion { .. }
                | Command::ReleaseResourceDeletionFenceThrough { .. }
                | Command::AckResourceDeletionRelease { .. } => FEATURE_RESOURCE_DELETION_FENCE,
                Command::FinalizeResourceDeletion { .. } => FEATURE_RESOURCE_DELETION_DRAIN,
                Command::CompleteDeferredHistoryCleanup { .. } => {
                    FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY
                }
                // The stranded-completion repair (#2087, #2145, #2118) ships
                // inside the v0.16.0 upgrade boundary (quiesced all-nodes
                // upgrade): no capability gate, so it requires nothing.
                _ => continue,
            };
            if !required.contains(&feature) {
                required.push(feature);
            }
        }
    }
    required
}

/// Whether `command` carries identity content an identity-less binary
/// cannot decode (#2701): an identity command, or an install whose records
/// (nested staged ones included) or fragment hold an `IdentityChanged`.
/// A command's [`InstallFragment`](nanobpmn_engine_core::InstallFragment)
/// is an arbitrary slice of one record's JSON, so its classification is
/// never inferred from the bytes (a continuation slice of any record can
/// start with `{"IdentityChanged":`): it is the typed `identity` flag the
/// fragmenter stamps on every slice of an `IdentityChanged` record, and
/// that a journaled `DeploymentInstallFragmentStaged` event nested in the
/// batch carries over from it.
pub fn command_carries_identity(command: &nanobpmn_engine_core::Command) -> bool {
    use nanobpmn_engine_core::{Command, Event};
    fn event_carries(e: &Event) -> bool {
        match e {
            Event::IdentityChanged { .. } => true,
            Event::DeploymentInstallStaged { records, .. } => records.iter().any(event_carries),
            Event::DeploymentInstallFragmentStaged { identity, .. } => *identity,
            _ => false,
        }
    }
    match command {
        Command::Identity { .. } => true,
        Command::InstallDeployment {
            events, fragment, ..
        } => events.iter().any(event_carries) || fragment.as_ref().is_some_and(|f| f.identity),
        _ => false,
    }
}

#[cfg(test)]
mod codec_tests {
    use super::*;

    /// #2302 review: a full snapshot chunk of worst-case bytes, sized from the
    /// RPC cap, must encode to a request that decodes under that cap — at the
    /// floor, a reduced cap, and the default.
    #[test]
    fn snapshot_chunk_fits_rpc_cap() {
        use crate::oraft::{SnapshotMeta, Vote};
        for cap in [
            64 * 1024,
            1024 * 1024,
            4 * 1024 * 1024,
            DEFAULT_MAX_RPC_PAYLOAD_BYTES,
        ] {
            let chunk = usize::try_from(snapshot_chunk_bytes_for_cap(cap)).unwrap();
            assert!(chunk > 0);
            let req = RaftRpcRequest::InstallSnapshot(InstallSnapshotRequest {
                vote: Vote::new(u64::MAX, u64::MAX),
                meta: openraft_legacy::network_v1::SnapshotMeta::new(
                    SnapshotMeta::default(),
                    String::new(),
                ),
                offset: u64::MAX,
                data: vec![255u8; chunk],
                done: false,
            });
            let json = serde_json::to_string(&req).unwrap();
            let (payload, compressed) = encode_rpc_payload(json.clone());
            assert_eq!(
                decode_rpc_payload_limited(&payload, compressed, cap).unwrap(),
                json,
                "cap {cap}"
            );
        }
    }

    /// #2302 review: an AppendEntries of `payload_entries` worst-case
    /// entries (JSON expansion included) fits the cap at the floor, a reduced
    /// cap and the default; default fill/entries are unchanged, and the floor
    /// falls back to one entry per RPC.
    #[test]
    fn replication_bounds_fit_rpc_cap() {
        for cap in [
            64 * 1024,
            1024 * 1024,
            4 * 1024 * 1024,
            DEFAULT_MAX_RPC_PAYLOAD_BYTES,
        ] {
            let b = replication_bounds_for_cap(cap, 1024 * 1024, 16);
            assert!(b.fill_bytes > 0 && b.command_limit_bytes > 0 && b.payload_entries > 0);
            let worst = b.payload_entries * b.max_entry_bytes() * ENTRY_JSON_EXPANSION;
            assert!(worst <= cap as u64, "cap {cap}: {b:?}");
        }
        let d = replication_bounds_for_cap(DEFAULT_MAX_RPC_PAYLOAD_BYTES, 1024 * 1024, 16);
        assert_eq!((d.fill_bytes, d.payload_entries), (1024 * 1024, 16));
        assert!(d.command_limit_bytes >= 1024 * 1024);
        let floor = replication_bounds_for_cap(64 * 1024, 1024 * 1024, 16);
        assert_eq!(floor.payload_entries, 1);
        // Degenerate configuration stays total.
        let b = replication_bounds_for_cap(0, 0, 0);
        assert_eq!(
            (b.fill_bytes, b.command_limit_bytes, b.payload_entries),
            (1, 1, 1)
        );
    }

    /// #2427: whatever the operator configures, a committed coalesced entry's
    /// worst-case applied output (entry bytes x the output amplification
    /// bound) fits ONE atomic journal frame, so a replica never stops on a
    /// frame overflow after Raft has committed the entry. Guards the class:
    /// every configured RPC cap / entry budget, including `usize::MAX`.
    #[test]
    fn configured_limits_clamp_so_a_committed_entry_fits_one_frame() {
        let frame = nanobpmn_engine_core::MAX_ATOMIC_FRAME_BYTES;
        for configured in [
            None,
            Some(0),
            Some(64 * 1024),
            Some(DEFAULT_MAX_RPC_PAYLOAD_BYTES),
            Some(MAX_FRAME_DERIVED_RPC_BYTES),
            Some(MAX_FRAME_DERIVED_RPC_BYTES + 1),
            Some(u32::MAX as usize),
            Some(usize::MAX),
        ] {
            let cap = rpc_cap_from_config(configured);
            assert!(cap >= 64 * 1024, "{configured:?} -> {cap}");
            for fill in [1, 1024 * 1024, u64::MAX] {
                for entries in [1, 16, u64::MAX] {
                    let b = replication_bounds_for_cap(cap, fill, entries);
                    let out =
                        u128::from(b.max_entry_bytes()) * u128::from(ENTRY_OUTPUT_AMPLIFICATION);
                    assert!(
                        out <= u128::from(frame),
                        "{configured:?}/{fill}/{entries}: {b:?}"
                    );
                }
            }
        }
        // Clamping also holds when the pure derivation is handed an unclamped cap.
        let b = replication_bounds_for_cap(usize::MAX, u64::MAX, u64::MAX);
        assert!(
            u128::from(b.max_entry_bytes()) * u128::from(ENTRY_OUTPUT_AMPLIFICATION)
                <= u128::from(frame),
            "{b:?}"
        );
        // The default is unchanged by the clamp.
        assert_eq!(rpc_cap_from_config(None), DEFAULT_MAX_RPC_PAYLOAD_BYTES);
    }

    /// #2427 review: the frame-derived clamp applies to NEW-entry admission
    /// only. The transport/decode cap and the retained-log startup check keep
    /// the configured cap, so a node that retains an entry admitted under a
    /// larger cap (e.g. 600 MiB, before the upgrade) still restarts with that
    /// configuration instead of being refused with no way to compact.
    #[test]
    fn frame_clamp_does_not_shrink_transport_or_retained_log_check() {
        let one_gib = 1024 * 1024 * 1024;
        let cap = rpc_cap_from_config(Some(one_gib));
        assert_eq!(cap, one_gib, "transport cap must not be frame-clamped");
        assert!(cap > MAX_FRAME_DERIVED_RPC_BYTES);
        let retained = 600 * 1024 * 1024;
        assert!(retained > MAX_FRAME_DERIVED_ENTRY_BYTES);
        assert_eq!(check_retained_entries_fit_cap(retained, cap), Ok(()));
        // ...while new admission under the same cap stays frame-bounded.
        let b = replication_bounds_for_cap(cap, u64::MAX, u64::MAX);
        assert!(
            b.max_entry_bytes() <= MAX_FRAME_DERIVED_ENTRY_BYTES,
            "{b:?}"
        );
        // The floor still holds.
        assert_eq!(rpc_cap_from_config(Some(0)), MIN_RPC_PAYLOAD_BYTES);
    }

    /// #2390: an entry marked for the input bounds never ships to a peer
    /// that does not enforce them (it would apply the previous release's
    /// limits and diverge); an unmarked entry requires nothing.
    #[test]
    fn a_bounds_marked_entry_requires_stored_value_bounds() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |stored_value_bounds| {
            let mut item = crate::raft::ReplicatedCommand::new(Command::create_instance("p"), 0);
            item.stored_value_bounds = stored_value_bounds;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #3427: a revision-bearing exporting-phase entry never ships to a peer
    /// that would discard the revision; a revision-0 (legacy) one needs only
    /// exporting control.
    #[test]
    fn a_revisioned_exporting_phase_entry_requires_exporting_revision() {
        use nano_falcon_protocol::cluster_join::{
            FEATURE_EXPORTING_CONTROL as EC, FEATURE_EXPORTING_REVISION as ER,
        };
        use nanobpmn_engine_core::{Command, ExportingPhase};

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |revision| {
            let item = crate::raft::ReplicatedCommand::new(
                Command::SetExportingPhase {
                    phase: ExportingPhase::Paused,
                    revision,
                },
                0,
            );
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        let with = required_features_for(&req(7));
        assert!(with.contains(&ER) && with.contains(&EC), "{with:?}");
        assert_eq!(required_features_for(&req(0)), vec![EC]);
    }

    /// #3430 review: a soft-pause entry never ships to a peer without safe
    /// soft pause; a hard pause does not need it.
    #[test]
    fn a_soft_pause_entry_requires_exporting_soft_pause() {
        use nano_falcon_protocol::cluster_join::FEATURE_EXPORTING_SOFT_PAUSE as SP;
        use nanobpmn_engine_core::{Command, ExportingPhase};

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |phase| {
            let item = crate::raft::ReplicatedCommand::new(
                Command::SetExportingPhase { phase, revision: 0 },
                0,
            );
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert!(required_features_for(&req(ExportingPhase::SoftPaused)).contains(&SP));
        assert!(!required_features_for(&req(ExportingPhase::Paused)).contains(&SP));
    }

    /// #2750: a deploy or install entry carrying a model shape newer than a
    /// peer's release requires that shape's capability, so it never ships to
    /// a previous-release peer (modelled by withholding the capability);
    /// a baseline deployment requires nothing.
    #[test]
    fn a_deploy_carrying_a_new_model_shape_requires_its_capability() {
        use nano_falcon_protocol::cluster_join::{
            features_header_without, local_features_header, parse_features,
        };
        use nanobpmn_engine_core::{Command, ElementKind, Event, ProcessBuilder};

        use crate::oraft::{EntryPayload, LogId, Vote};
        const CAP: &str = "model-test-v1";
        fn fake(kind: &ElementKind) -> Option<&'static str> {
            matches!(kind, ElementKind::Task).then_some(CAP)
        }
        let def = |new_shape: bool| {
            let b = ProcessBuilder::new("p").start_event("s");
            let b = if new_shape {
                b.task("a")
            } else {
                b.exclusive_gateway("a")
            };
            b.end_event("e")
                .connect("s", "a")
                .connect("a", "e")
                .build()
                .unwrap()
        };
        let req = |command| {
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![
                        crate::raft::ReplicatedCommand::new(command, 0),
                    ])),
                }],
                leader_commit: None,
            })
        };
        let install = |process| Command::InstallDeployment {
            events: vec![Event::ProcessDeployed {
                deployment_key: 1,
                process_definition_key: 2,
                version: 1,
                process,
            }],
            stage: Default::default(),
            fragment: None,
        };
        let bundle = |process| {
            Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle {
                processes: vec![process],
                ..Default::default()
            })
        };
        // A previous release lacks the capability; the current one has it.
        let old_peer = parse_features(Some(&features_header_without(&[CAP])));
        let new_peer: Vec<String> = parse_features(Some(&local_features_header()))
            .into_iter()
            .chain([CAP.to_string()])
            .collect();
        let ships_to = |peer: &[String], r: &RaftRpcRequest| {
            required_features_for_with(r, fake)
                .iter()
                .all(|f| peer.iter().any(|p| p == f))
        };
        for command in [bundle(def(true)), install(def(true))] {
            let r = req(command);
            assert_eq!(required_features_for_with(&r, fake), vec![CAP]);
            assert!(!ships_to(&old_peer, &r), "never ships to the old peer");
            assert!(ships_to(&new_peer, &r));
        }
        for command in [bundle(def(false)), install(def(false))] {
            let r = req(command);
            assert!(required_features_for_with(&r, fake).is_empty());
            assert!(ships_to(&old_peer, &r));
        }
        // The production table: every current shape is released baseline.
        assert!(required_features_for(&req(bundle(def(true)))).is_empty());
        // r4903612036: a fragment-only batch (no whole record, as another
        // partition's leader replicates it) is gated by the stamp every
        // slice carries; a stamp this build does not know fails closed,
        // so it ships to neither peer.
        let fragment = |caps: Vec<String>| Command::InstallDeployment {
            events: Vec::new(),
            stage: nanobpmn_engine_core::InstallStage::MarkedContinue { unit: 1, seq: 1 },
            fragment: Some(nanobpmn_engine_core::InstallFragment {
                bytes: "{\"ProcessDeployed\"".to_string(),
                last: false,
                identity: false,
                model_capabilities: caps,
                revision: false,
            }),
        };
        let unknown = nanobpmn_engine_core::model_capability::MODEL_CAPABILITY_UNKNOWN;
        let stamped = req(fragment(vec![CAP.to_string()]));
        assert!(required_features_for_with(&stamped, fake).contains(&unknown));
        assert!(!ships_to(&old_peer, &stamped));
        assert!(!ships_to(&new_peer, &stamped));
        let unstamped = req(fragment(Vec::new()));
        assert!(!required_features_for_with(&unstamped, fake).contains(&unknown));
        assert!(ships_to(&new_peer, &unstamped));
    }

    /// #2578: an entry marked for the fan-out bounds never ships to a peer
    /// that would apply it unbounded; an unmarked entry requires nothing.
    #[test]
    fn a_fanout_marked_entry_requires_fanout_bounds() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |marked| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.fanout_bounds = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BOUNDS]
        );
        assert!(required_features_for(&req(false)).is_empty());
        // The same latch that requires the capability stamps the fan-out
        // cluster version: advertisement and version share one mark.
        let mut marked = crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
        marked.fanout_bounds = true;
        let json = serde_json::to_string(&marked).unwrap();
        assert!(
            json.contains(&format!(
                r#""cluster_version":{}"#,
                crate::raft::CLUSTER_VERSION_FANOUT_BOUNDS
            )),
            "{json}"
        );
    }

    /// #2906: an entry marked for the ad-hoc script-tool semantics, or one
    /// carrying a script-task ad-hoc tool definition (undecodable on a
    /// previous release), never ships to a peer without
    /// `adhoc-script-tools-v1`; an unmarked plain entry requires nothing.
    #[test]
    fn an_adhoc_script_tools_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        const AST: &str = nano_falcon_protocol::cluster_join::FEATURE_ADHOC_SCRIPT_TOOLS;
        let req = |command: Command, marked| {
            let mut item = crate::raft::ReplicatedCommand::new(command, 0);
            item.adhoc_script_tools = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
          <bpmn:process id="agentic">
            <bpmn:startEvent id="s" />
            <bpmn:adHocSubProcess id="agent">
              <bpmn:scriptTask id="tool">
                <bpmn:extensionElements>
                  <zeebe:script expression="=1" resultVariable="r" />
                </bpmn:extensionElements>
              </bpmn:scriptTask>
            </bpmn:adHocSubProcess>
            <bpmn:endEvent id="e" />
            <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
            <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
          </bpmn:process>
        </bpmn:definitions>"#;
        let def = nanobpmn_engine_core::bpmn::parse_bpmn(xml)
            .unwrap()
            .remove(0);
        let timers = Command::TriggerTimers { now: 1 };
        assert_eq!(required_features_for(&req(timers.clone(), true)), vec![AST]);
        assert!(required_features_for(&req(timers, false)).is_empty());
        assert!(required_features_for(&req(Command::DeployProcess(def), false)).contains(&AST));
    }

    /// #632: an entry marked for the ad-hoc tool-boundary semantics never
    /// ships to a peer without `adhoc-tool-boundaries-v1` (it would route an
    /// interrupting tool boundary the previous way and diverge); an unmarked
    /// one requires nothing.
    #[test]
    fn an_adhoc_tool_boundaries_marked_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |marked| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.adhoc_tool_boundaries = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_ADHOC_TOOL_BOUNDARIES]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #2584: an entry marked for the fan-out emitted-bytes bound never ships
    /// to a peer without `fanout-byte-bounds-v1` (it would chunk a broadcast
    /// by count only and diverge); an unmarked one requires nothing.
    #[test]
    fn a_fanout_byte_bounds_marked_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |marked| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.fanout_byte_bounds = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BYTE_BOUNDS]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #3080: an entry marked for the reused-definition record never ships to
    /// a peer without `deployment-reused-definition-v1` (it would journal an
    /// identical redeployment's `DeploymentCreated` without it and diverge);
    /// an unmarked one requires nothing.
    #[test]
    fn a_deployment_reused_definition_marked_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |marked| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.deployment_reused_definition = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_REUSED_DEFINITION]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #4222: an entry marked for the ad-hoc container output mappings never
    /// ships to a peer without `adhoc-container-outputs-v1` (it would
    /// complete the container without them and diverge); an unmarked one
    /// requires nothing.
    #[test]
    fn an_adhoc_container_outputs_marked_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;
        use openraft::EntryPayload;

        use crate::oraft::{Entry, LogId, Vote};
        let req = |marked| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.adhoc_container_outputs = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_ADHOC_CONTAINER_OUTPUTS]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #4237: an entry activating capabilities never ships to a peer that
    /// lacks the latch or any capability it names (the peer would not
    /// record the latch, or would apply the feature differently); an entry
    /// activating nothing requires nothing.
    #[test]
    fn a_capability_activating_entry_requires_the_latch_and_each_capability() {
        use nanobpmn_engine_core::Command;
        use openraft::EntryPayload;

        use crate::oraft::{Entry, LogId, Vote};
        let req = |features: &[&'static str]| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.activate_capabilities(features);
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert!(required_features_for(&req(&[])).is_empty());
        for feature in crate::raft::LATCHABLE_FEATURES {
            let mut required = required_features_for(&req(&[feature]));
            required.sort_unstable();
            let mut expected = vec![crate::raft::FEATURE_CAPABILITY_ACTIVATION_LATCH, feature];
            expected.sort_unstable();
            assert_eq!(required, expected);
        }
        let all = required_features_for(&req(&crate::raft::LATCHABLE_FEATURES));
        assert_eq!(all.len(), crate::raft::LATCHABLE_FEATURES.len() + 1);
    }

    /// #3733: a configuration entry marked for the ordered distribution
    /// semantics never ships to a peer without `config-distribution-v1` (it
    /// would journal the previous release's records and diverge); the same
    /// write unmarked — an older leader's entry, or a retained legacy one —
    /// requires nothing beyond its family's base capability.
    #[test]
    fn a_config_distribution_marked_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |marked| {
            let mut item = crate::raft::ReplicatedCommand::new(
                Command::DeleteGlobalTaskListener {
                    id: "l".into(),
                    distributed: false,
                    revision: 0,
                },
                0,
            );
            item.config_distribution = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        let cd = nano_falcon_protocol::cluster_join::FEATURE_CONFIG_DISTRIBUTION;
        assert!(required_features_for(&req(true)).contains(&cd));
        assert!(!required_features_for(&req(false)).contains(&cd));
    }

    /// #3049: an entry marked for the fan-out teardown continuations never
    /// ships to a peer without `fanout-teardown-continuations-v1` (it would
    /// tear a signal recipient's descendants down inline and diverge); an
    /// unmarked one requires nothing.
    #[test]
    fn a_fanout_teardown_continuations_marked_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |marked| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.fanout_teardown_continuations = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_FANOUT_TEARDOWN_CONTINUATIONS]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #3698: an entry marked for the staged scope-teardown announcements
    /// never ships to a peer without `scope-teardown-stages-v1`; an unmarked
    /// one requires nothing.
    #[test]
    fn a_scope_teardown_stages_marked_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |marked| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.scope_teardown_stages = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_SCOPE_TEARDOWN_STAGES]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #4052: an entry marked for the staged signal recipient output never
    /// ships to a peer without `signal-output-staging-v1`; an unmarked one
    /// requires nothing.
    #[test]
    fn a_signal_output_staging_marked_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |marked| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.signal_output_staging = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_SIGNAL_OUTPUT_STAGING]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #3278 (#3357 review): a retained entry marked `usage_assigned_at`
    /// never ships to a peer without `usage-metrics-v1`; an unmarked one
    /// requires nothing.
    #[test]
    fn a_usage_assigned_at_marked_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |marked| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.usage_assigned_at = marked;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_USAGE_METRICS]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #2751: an entry carrying a receive-task definition never ships to a
    /// peer without `receive-task-v1` (it cannot deserialize the element
    /// kind); one without requires nothing.
    #[test]
    fn a_receive_task_entry_requires_the_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let model = |message_ref: &str| {
            nanobpmn_engine_core::bpmn::parse_bpmn(&format!(
                r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
                <bpmn:message id="M" name="go"><bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements></bpmn:message>
                <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:receiveTask id="r" {message_ref}/>
                <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="r" /></bpmn:process></bpmn:definitions>"#
            ))
            .unwrap()
            .remove(0)
        };
        let req = |command| {
            let item = crate::raft::ReplicatedCommand::new(command, 0);
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(Command::DeployProcess(model(r#"messageRef="M" "#)))),
            vec![nano_falcon_protocol::cluster_join::FEATURE_RECEIVE_TASK]
        );
        assert!(required_features_for(&req(Command::DeployProcess(model("")))).is_empty());
    }

    /// #3927 (upgrade harness red): a binary without
    /// `subscription-process-id-envelope-v1` drops the envelope bit on decode
    /// and re-encodes its log without it, so its committed bytes diverge from
    /// the leader's. An entry carrying the bit never ships to such a peer; an
    /// entry without it requires nothing.
    #[test]
    fn a_subscription_process_id_entry_requires_the_envelope_capability() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |carried: bool| {
            let mut item = crate::raft::ReplicatedCommand::new(Command::create_instance("p"), 0);
            item.subscription_process_id = carried;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #2700: an attributed entry never ships to a peer without
    /// `caller-attribution-v1` (it would journal no `CallerAttributed` record
    /// and its digest chain would diverge); an unattributed one requires
    /// nothing.
    #[test]
    fn an_attributed_entry_requires_caller_attribution() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |attributed: bool| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            if attributed {
                item.caller = Some(nanobpmn_engine_core::CallerClaims::client("static:ci"));
            }
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_CALLER_ATTRIBUTION]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #2608: an entry marked for the shared DMN evaluation budget never
    /// ships to a peer without `stored-value-bounds-v2` (a v0.18.0 peer would
    /// apply it with v1 limits and diverge); a v1-only entry requires only v1.
    #[test]
    fn a_bounds_v2_marked_entry_requires_stored_value_bounds_v2() {
        use nano_falcon_protocol::cluster_join::{
            FEATURE_STORED_VALUE_BOUNDS, FEATURE_STORED_VALUE_BOUNDS_V2,
        };
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |v2| {
            let mut item = crate::raft::ReplicatedCommand::new(Command::create_instance("p"), 0);
            item.stored_value_bounds = true;
            item.stored_value_bounds_v2 = v2;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![FEATURE_STORED_VALUE_BOUNDS, FEATURE_STORED_VALUE_BOUNDS_V2]
        );
        assert_eq!(
            required_features_for(&req(false)),
            vec![FEATURE_STORED_VALUE_BOUNDS]
        );
    }

    /// #2277: an entry stamped with the disk-pressure start admission never
    /// ships to a peer that would ignore the stamp and start the instances
    /// every other replica withholds; an unstamped entry requires nothing.
    #[test]
    fn a_shed_stamped_entry_requires_start_admission_shed() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let req = |shed| {
            let mut item =
                crate::raft::ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 0);
            item.start_admission_shed = shed;
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![item])),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(true)),
            vec![nano_falcon_protocol::cluster_join::FEATURE_START_ADMISSION_SHED]
        );
        assert!(required_features_for(&req(false)).is_empty());
    }

    /// #3595: an open carrying the subscribing instance's process id never
    /// ships to a peer that would drop it (and so authorize a correlation
    /// differently); an id-less open requires nothing, and several id-bearing
    /// opens in one batch require the capability once.
    #[test]
    fn an_id_bearing_subscription_open_requires_subscription_process_id() {
        use nano_falcon_protocol::cluster_join::FEATURE_SUBSCRIPTION_PROCESS_ID;
        use nanobpmn_engine_core::{Command, MessageSubscriptionKind};

        use crate::oraft::{EntryPayload, LogId, Vote};
        let open = |key, process_id: Option<&str>| {
            crate::raft::ReplicatedCommand::new(
                Command::OpenMessageSubscription {
                    subscription_key: key,
                    instance_key: 1,
                    element_instance_key: 2,
                    element_id: "catch".to_string(),
                    message_name: "M".to_string(),
                    correlation_key: "c".to_string(),
                    kind: MessageSubscriptionKind::IntermediateCatch,
                    delivery_key: 0,
                    start_message_key: None,
                    process_id: process_id.map(str::to_string),
                },
                0,
            )
        };
        let req = |items| {
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries: vec![crate::oraft::Entry {
                    log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                    payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(items)),
                }],
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(vec![open(10, Some("p"))])),
            vec![FEATURE_SUBSCRIPTION_PROCESS_ID]
        );
        assert!(required_features_for(&req(vec![open(10, None)])).is_empty());
        assert_eq!(
            required_features_for(&req(vec![
                open(10, Some("p")),
                open(11, None),
                open(12, Some("q")),
            ])),
            vec![FEATURE_SUBSCRIPTION_PROCESS_ID]
        );
    }

    /// #1661: the outbound requirement is derived from the entries actually
    /// shipped, so recovery / snapshot paths that replicate a retained
    /// `SetLenientCompletion` before any tick still refuse legacy peers.
    #[test]
    fn append_entries_carrying_lenient_command_requires_the_feature() {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let entry = |command: Command| crate::oraft::Entry {
            log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
            payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![
                crate::raft::ReplicatedCommand {
                    command,
                    now: 0,
                    operation_reference: None,
                    caller: None,
                    terminal_deadlines: std::collections::BTreeMap::new(),
                    remote_buffered_delivery: false,
                    event_gateway_runtime: false,
                    boundary_canceling_listeners: false,
                    message_correlation_ack_v2: false,
                    start_dispatch_ack: false,
                    stored_value_bounds: false,
                    stored_value_bounds_v2: false,
                    start_admission_shed: false,
                    fanout_bounds: false,
                    adhoc_tool_boundaries: false,
                    adhoc_script_tools: false,
                    fanout_byte_bounds: false,
                    fanout_teardown_continuations: false,
                    deployment_reused_definition: false,
                    config_distribution: false,
                    usage_assigned_at: false,
                    scope_teardown_stages: false,
                    signal_output_staging: false,
                    adhoc_container_outputs: false,
                    activate_capabilities: Vec::new(),
                    subscription_process_id: false,
                    enforcement_policy_fenced: false,
                    budget_semantics: crate::raft::BUDGET_SEMANTICS_CURRENT,
                    entry_version: crate::raft::ENTRY_VERSION_LEGACY,
                },
            ])),
        };
        let req = |entries| {
            RaftRpcRequest::AppendEntries(AppendEntriesRequest {
                vote: Vote::new_committed(1, 0),
                prev_log_id: None,
                entries,
                leader_commit: None,
            })
        };
        assert_eq!(
            required_features_for(&req(vec![entry(Command::SetLenientCompletion {
                lenient: true
            })])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_REPLICATED_LENIENT_COMPLETION]
        );
        assert!(required_features_for(&req(vec![])).is_empty());
        // #1657: every cluster-variable command requires cluster-variables-v1;
        // #3606/#3733: an UNMARKED authoritative write or legacy copy journals
        // the previous release's records, so it does not require
        // config-distribution-v1 (a revisioned copy does; marked entries are
        // covered by `a_config_distribution_marked_entry_requires_the_capability`).
        use nano_falcon_protocol::cluster_join::{
            FEATURE_CLUSTER_VARIABLES, FEATURE_CONFIG_DISTRIBUTION,
        };
        for (command, revisioned) in [
            (
                Command::CreateClusterVariable {
                    tenant_id: None,
                    name: "x".into(),
                    value: nanobpmn_engine_core::Value::Int(1),
                    kind: Default::default(),
                    metadata: Default::default(),
                    distributed: false,
                    revision: 0,
                },
                false,
            ),
            (
                Command::UpdateClusterVariable {
                    tenant_id: None,
                    name: "x".into(),
                    value: nanobpmn_engine_core::Value::Int(2),
                    metadata: Default::default(),
                },
                false,
            ),
            (
                Command::DeleteClusterVariable {
                    tenant_id: None,
                    name: "x".into(),
                    distributed: true,
                    revision: 3,
                },
                true,
            ),
            (
                Command::DeleteClusterVariable {
                    tenant_id: None,
                    name: "x".into(),
                    distributed: true,
                    revision: 0,
                },
                false,
            ),
        ] {
            let mut got = required_features_for(&req(vec![entry(command)]));
            got.sort_unstable();
            let mut want = vec![FEATURE_CLUSTER_VARIABLES];
            if revisioned {
                want.push(FEATURE_CONFIG_DISTRIBUTION);
            }
            want.sort_unstable();
            assert_eq!(got, want);
        }
        // #1874: a buffering publication (positive TTL) or one carrying a
        // message id requires message-buffering-v1; a plain one requires
        // nothing (TTL 0 / None never buffers).
        let publish = |time_to_live, message_id: Option<&str>| Command::CorrelateMessage {
            synchronous_correlation: false,
            message_name: "m".into(),
            correlation_key: "k".into(),
            variables: Default::default(),
            business_id: None,
            message_key: None,
            time_to_live,
            message_id: message_id.map(Into::into),
            deadline: None,
        };
        for command in [
            publish(Some(1_000), None),
            publish(None, Some("id")),
            publish(Some(0), Some("id")),
        ] {
            assert_eq!(
                required_features_for(&req(vec![entry(command)])),
                vec![nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_BUFFERING]
            );
        }
        for command in [publish(None, None), publish(Some(0), None)] {
            assert!(required_features_for(&req(vec![entry(command)])).is_empty());
        }
        // #3454: a synchronous correlation requires correlation authz on
        // top of buffering, never instead of it (no arm shadows the other).
        let sync = |time_to_live, message_id: Option<&str>| match publish(time_to_live, message_id)
        {
            Command::CorrelateMessage {
                message_name,
                correlation_key,
                variables,
                business_id,
                message_key,
                time_to_live,
                message_id,
                deadline,
                ..
            } => Command::CorrelateMessage {
                synchronous_correlation: true,
                message_name,
                correlation_key,
                variables,
                business_id,
                message_key,
                time_to_live,
                message_id,
                deadline,
            },
            other => other,
        };
        assert_eq!(
            required_features_for(&req(vec![entry(sync(None, None))])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_AUTHZ]
        );
        for command in [sync(Some(1_000), None), sync(None, Some("id"))] {
            let required = required_features_for(&req(vec![entry(command)]));
            assert!(
                required.contains(&nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_BUFFERING)
                    && required.contains(
                        &nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_AUTHZ
                    ),
                "{required:?}"
            );
        }
        // #1874: the ack and an ack-paced correlation require the ack
        // feature; an un-paced correlation requires nothing.
        let correlate = |ack_partition| Command::CorrelateMessageSubscription {
            subscription_key: 1,
            message_key: 2,
            instance_key: 3,
            element_instance_key: 4,
            element_id: "e".into(),
            kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
            variables: Default::default(),
            delivery_key: 5,
            ack_partition,
        };
        for command in [
            Command::AcknowledgeMessageCorrelation {
                subscription_key: 1,
                message_key: 2,
                delivery_key: 5,
                accepted: true,
                consumed: true,
                deferred: false,
                element_id: None,
            },
            Command::ResumeMessageSubscription {
                subscription_key: 1,
                generation: 1,
            },
            Command::ConfirmMessageSubscriptionResume {
                subscription_key: 1,
                generation: 1,
            },
            Command::SettleMessageCorrelationReceipt {
                subscription_key: 1,
                delivery_key: 5,
            },
            correlate(Some(0)),
        ] {
            assert_eq!(
                required_features_for(&req(vec![entry(command)])),
                vec![nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK]
            );
        }
        assert!(required_features_for(&req(vec![entry(correlate(None))])).is_empty());
        // #1949: an entry stamped for remote buffered delivery never ships
        // to a peer that would apply it local-only.
        let mut remote = entry(Command::cancel_instance(1));
        if let EntryPayload::Normal(batch) = &mut remote.payload {
            batch.items[0].remote_buffered_delivery = true;
        }
        assert_eq!(
            required_features_for(&req(vec![remote])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK]
        );
        // #2004: an entry that may latch the event-gateway runtime never
        // ships to a peer that would run the legacy race instead.
        let mut gateway = entry(Command::cancel_instance(1));
        if let EntryPayload::Normal(batch) = &mut gateway.payload {
            batch.items[0].event_gateway_runtime = true;
        }
        assert_eq!(
            required_features_for(&req(vec![gateway])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_EVENT_GATEWAY_RUNTIME]
        );
        // #3464: an entry that may latch the boundary canceling-listener
        // deferral never ships to a peer that would interrupt synchronously.
        let mut boundary = entry(Command::cancel_instance(1));
        if let EntryPayload::Normal(batch) = &mut boundary.payload {
            batch.items[0].boundary_canceling_listeners = true;
        }
        assert_eq!(
            required_features_for(&req(vec![boundary])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_BOUNDARY_CANCELING_LISTENERS]
        );
        // #2037: an entry that may record the v2 latch, or an ack carrying
        // the resolved element (v2 output), never ships to a v1 peer.
        let mut latching = entry(Command::cancel_instance(1));
        if let EntryPayload::Normal(batch) = &mut latching.payload {
            batch.items[0].message_correlation_ack_v2 = true;
        }
        assert_eq!(
            required_features_for(&req(vec![latching])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK_V2]
        );
        let mut v2_ack =
            required_features_for(&req(vec![entry(Command::AcknowledgeMessageCorrelation {
                subscription_key: 1,
                message_key: 2,
                delivery_key: 5,
                accepted: true,
                consumed: true,
                deferred: false,
                element_id: Some("await-v2".to_string()),
            })]));
        v2_ack.sort_unstable();
        assert_eq!(
            v2_ack,
            vec![
                nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK,
                nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK_V2,
            ]
        );
        // #2404 (r4792555159): a marked start dispatch needs the feature even
        // with the envelope bit unset; an unmarked one requires nothing.
        let dispatch = |ack_protocol: bool| Command::DispatchStartInstance {
            process_id: "p".to_string(),
            start_element_id: "s".to_string(),
            variables: Default::default(),
            tags: Vec::new(),
            business_id: None,
            message_start: None,
            delivery_key: 9,
            source_definition_key: 0,
            ack_protocol,
        };
        assert_eq!(
            required_features_for(&req(vec![entry(dispatch(true))])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_START_DISPATCH_ACK]
        );
        assert!(required_features_for(&req(vec![entry(dispatch(false))])).is_empty());
        // #1856 review: a stamped entry is never shipped to a peer that would
        // ignore the deadline map; an unstamped one requires nothing.
        let mut stamped = entry(Command::cancel_instance(1));
        if let EntryPayload::Normal(batch) = &mut stamped.payload {
            batch.items[0].terminal_deadlines.insert(7, 1_000);
        }
        assert_eq!(
            required_features_for(&req(vec![stamped])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_TERMINAL_DEADLINES]
        );
        assert!(required_features_for(&req(vec![entry(Command::cancel_instance(1))])).is_empty());
        // #1948: a history deletion never ships to a peer that cannot decode it.
        assert_eq!(
            required_features_for(&req(vec![entry(Command::DeleteProcessInstanceHistory {
                instance_key: 1
            })])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_PROCESS_INSTANCE_HISTORY_DELETION]
        );
        // #1954: a resource deletion never ships to a peer that cannot decode
        // it; #3209: an unstamped (legacy) one needs nothing more, while a
        // drain-stamped one, a deciding command or a per-partition copy,
        // also needs a peer that drains.
        for distributed in [
            None,
            Some(nanobpmn_engine_core::DeletedResourceKind::Process),
        ] {
            assert_eq!(
                required_features_for(&req(vec![entry(Command::DeleteResource {
                    resource_key: 1,
                    distributed,
                    attempt: 0,
                    delete_history: false,
                    drain: false,
                })])),
                vec![nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION]
            );
            assert_eq!(
                required_features_for(&req(vec![entry(Command::DeleteResource {
                    resource_key: 1,
                    distributed,
                    attempt: 0,
                    delete_history: false,
                    drain: true,
                })])),
                vec![
                    nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DRAIN,
                    nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION,
                ]
            );
        }
        // #3209: nor does the finalize of a draining deletion.
        assert_eq!(
            required_features_for(&req(vec![entry(Command::FinalizeResourceDeletion {
                resource_key: 1,
            })])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DRAIN]
        );
        // #3407: a drain-stamped `deleteHistory` deletion defers its history
        // cleanup, and its completion is likewise new to an older peer.
        assert_eq!(
            required_features_for(&req(vec![entry(Command::DeleteResource {
                resource_key: 1,
                distributed: None,
                attempt: 0,
                delete_history: true,
                drain: true,
            })])),
            vec![
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_HISTORY_INTENT,
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DRAIN,
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY,
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION,
            ]
        );
        assert_eq!(
            required_features_for(&req(vec![entry(Command::CompleteDeferredHistoryCleanup {
                resource_key: 1
            })])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY]
        );
        // #2387: a staged install batch never ships to a peer that cannot
        // stage it; an unstaged (`Publish`) install requires nothing new.
        for stage in [
            nanobpmn_engine_core::InstallStage::Begin { unit: 7 },
            nanobpmn_engine_core::InstallStage::Continue { unit: 7, seq: 1 },
            nanobpmn_engine_core::InstallStage::Commit { unit: 7, seq: 2 },
        ] {
            assert_eq!(
                required_features_for(&req(vec![entry(Command::InstallDeployment {
                    events: Vec::new(),
                    stage,
                    fragment: None,
                })])),
                vec![nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL],
                "{stage:?}"
            );
            // #2423: its marker-published twin needs the commit marker.
            let marked = stage.with_marker(true);
            assert_eq!(
                required_features_for(&req(vec![entry(Command::InstallDeployment {
                    events: Vec::new(),
                    stage: marked,
                    fragment: None,
                })])),
                vec![nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER],
                "{marked:?}"
            );
        }
        assert!(
            required_features_for(&req(vec![entry(Command::InstallDeployment {
                events: Vec::new(),
                stage: nanobpmn_engine_core::InstallStage::Publish,
                fragment: None,
            })]))
            .is_empty()
        );
        // #2420: a fragment-carrying batch never ships to a peer that does
        // not reassemble fragments.
        assert_eq!(
            required_features_for(&req(vec![entry(Command::InstallDeployment {
                events: Vec::new(),
                stage: nanobpmn_engine_core::InstallStage::MarkedContinue { unit: 1, seq: 1 },
                fragment: Some(nanobpmn_engine_core::InstallFragment {
                    bytes: "{".to_string(),
                    last: false,
                    identity: false,
                    model_capabilities: Vec::new(),
                    revision: false,
                }),
            })])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_INSTALL_FRAGMENT]
        );
        // The partition-0 staging latch never ships to a pre-staging peer.
        assert_eq!(
            required_features_for(&req(vec![entry(
                Command::ActivateDeploymentInstallStaging {}
            )])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL]
        );
        // #2280: one carrying the `deleteHistory` intent also needs a peer
        // that records it, or that peer's digest diverges.
        assert_eq!(
            required_features_for(&req(vec![entry(Command::DeleteResource {
                resource_key: 1,
                distributed: None,
                attempt: 0,
                delete_history: true,
                drain: false,
            })])),
            vec![
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_HISTORY_INTENT,
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION,
            ]
        );
        // #2279: nor does its cross-partition start fence.
        // #3209: a drain-stamped fence also needs a peer that drains.
        for release in [false, true] {
            assert_eq!(
                required_features_for(&req(vec![entry(Command::FenceResourceDeletion {
                    resource_key: 1,
                    release,
                    attempt: 2,
                    drain: false,
                })])),
                vec![nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_FENCE]
            );
        }
        assert_eq!(
            required_features_for(&req(vec![entry(Command::FenceResourceDeletion {
                resource_key: 1,
                release: false,
                attempt: 2,
                drain: true,
            })])),
            vec![
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DRAIN,
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_FENCE,
            ]
        );
        // #2447: nor does the attempt that opens a deletion on partition 0;
        // #3209: a drain-stamped one also needs a peer that drains.
        assert_eq!(
            required_features_for(&req(vec![entry(Command::BeginResourceDeletion {
                resource_key: 1,
                drain: false,
            })])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_FENCE]
        );
        assert_eq!(
            required_features_for(&req(vec![entry(Command::BeginResourceDeletion {
                resource_key: 1,
                drain: true,
            })])),
            vec![
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DRAIN,
                nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_FENCE,
            ]
        );
        // #2447: nor does the release outbox (the monotone release and its
        // acknowledgement), so an older member never sees its records.
        for command in [
            Command::ReleaseResourceDeletionFenceThrough {
                resource_key: 1,
                through: 2,
            },
            Command::AckResourceDeletionRelease {
                resource_key: 1,
                target: 1,
                through: 2,
                tombstone: true,
            },
        ] {
            assert_eq!(
                required_features_for(&req(vec![entry(command)])),
                vec![nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_FENCE]
            );
        }
        // The stranded-completion repair is an upgrade-boundary change, not a
        // capability-gated one: no shape of it requires a peer feature.
        for call_releases in [Vec::new(), vec![(2, 3)]] {
            assert_eq!(
                required_features_for(&req(vec![entry(Command::RecoverStrandedCompletions {
                    instance_keys: vec![1],
                    call_releases,
                })])),
                Vec::<&str>::new()
            );
        }
        // #2701: an identity command, and an install carrying identity
        // (top-level, nested in a staged batch, or as a fragment), never
        // ship to a peer without identity; a plain install requires nothing.
        {
            use nano_falcon_protocol::cluster_join::FEATURE_IDENTITY as ID;
            use nanobpmn_engine_core::Event;
            use nanobpmn_engine_core::identity::{IdentityCommand, IdentityRecord};
            let id_event = Event::IdentityChanged {
                revision: 0,
                record: IdentityRecord::Initialized,
            };
            let install = |events: Vec<Event>, fragment| Command::InstallDeployment {
                events,
                stage: Default::default(),
                fragment,
            };
            for command in [
                Command::Identity {
                    command: IdentityCommand::Initialize(Default::default()),
                    local_users_enabled: false,
                    stamp_revisions: false,
                },
                install(vec![id_event.clone()], None),
                install(
                    vec![Event::DeploymentInstallStaged {
                        records: vec![id_event.clone()],
                        unit: 1,
                        seq: 0,
                        marked: true,
                    }],
                    None,
                ),
            ] {
                assert_eq!(required_features_for(&req(vec![entry(command)])), vec![ID]);
            }
            // #2803: identity revisions (a stamping command or a stamped
            // installed record, top-level or nested) also need the revision
            // feature; unstamped identity content does not.
            {
                use nano_falcon_protocol::cluster_join::FEATURE_IDENTITY_REVISION as REV;
                let stamped = Event::IdentityChanged {
                    record: IdentityRecord::Initialized,
                    revision: 3,
                };
                for command in [
                    Command::Identity {
                        command: IdentityCommand::Initialize(Default::default()),
                        local_users_enabled: false,
                        stamp_revisions: true,
                    },
                    install(vec![stamped.clone()], None),
                    install(
                        vec![Event::DeploymentInstallStaged {
                            records: vec![stamped.clone()],
                            unit: 1,
                            seq: 0,
                            marked: true,
                        }],
                        None,
                    ),
                ] {
                    assert!(required_features_for(&req(vec![entry(command)])).contains(&REV));
                }
                assert!(
                    !required_features_for(&req(vec![entry(install(
                        vec![id_event.clone()],
                        None
                    ))]))
                    .contains(&REV)
                );
            }
            let first_fragment = serde_json::to_string(&id_event).unwrap();
            let fragment = install(
                Vec::new(),
                Some(nanobpmn_engine_core::InstallFragment {
                    bytes: first_fragment[..first_fragment.len() / 2].to_string(),
                    last: false,
                    identity: true,
                    model_capabilities: Vec::new(),
                    revision: false,
                }),
            );
            assert!(required_features_for(&req(vec![entry(fragment.clone())])).contains(&ID));
            // #2803: a fragmented stamped record has no `events`, so its
            // typed revision flag (on the fragment, or on a nested staged
            // fragment record) is what requires the revision feature.
            {
                use nano_falcon_protocol::cluster_join::FEATURE_IDENTITY_REVISION as REV;
                assert!(!required_features_for(&req(vec![entry(fragment)])).contains(&REV));
                let stamped_fragment = install(
                    Vec::new(),
                    Some(nanobpmn_engine_core::InstallFragment {
                        bytes: "{".to_string(),
                        last: false,
                        identity: true,
                        revision: true,
                        model_capabilities: Vec::new(),
                    }),
                );
                let nested_fragment = install(
                    vec![Event::DeploymentInstallStaged {
                        records: vec![Event::DeploymentInstallFragmentStaged {
                            unit: 1,
                            seq: 1,
                            bytes: "{".to_string(),
                            identity: true,
                            model_capabilities: Vec::new(),
                            revision: true,
                        }],
                        unit: 1,
                        seq: 0,
                        marked: true,
                    }],
                    None,
                );
                for command in [stamped_fragment, nested_fragment] {
                    assert!(required_features_for(&req(vec![entry(command)])).contains(&REV));
                }
            }
            // #2827: the enforcement policy, as a command or an installed
            // record (top-level or nested), also needs the policy feature;
            // other identity content does not.
            {
                use nano_falcon_protocol::cluster_join::{
                    FEATURE_AUTHZ_ENFORCEMENT_POLICY as EP,
                    FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE as EPE,
                    FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE as EPF,
                };
                let policy = nanobpmn_engine_core::identity::authz::AuthorizationPolicy {
                    authorizations_enabled: true,
                    multi_tenancy_checks_enabled: false,
                };
                let policy_event = Event::IdentityChanged {
                    revision: 0,
                    record: IdentityRecord::EnforcementPolicySet(policy),
                };
                for command in [
                    Command::Identity {
                        command: IdentityCommand::SetEnforcementPolicy(policy),
                        local_users_enabled: false,
                        stamp_revisions: false,
                    },
                    install(vec![policy_event.clone()], None),
                    install(
                        vec![Event::DeploymentInstallStaged {
                            records: vec![policy_event.clone()],
                            unit: 1,
                            seq: 0,
                            marked: true,
                        }],
                        None,
                    ),
                ] {
                    // #3597: before the transition, a peer that enforces
                    // the policy (`-v2`) suffices ...
                    assert_eq!(
                        required_features_for(&req(vec![entry(command.clone())])),
                        vec![ID, EPE]
                    );
                    // ... once the leader stamps it fenced, `-v3` too.
                    let mut fenced = entry(command);
                    if let EntryPayload::Normal(batch) = &mut fenced.payload {
                        for item in &mut batch.items {
                            item.enforcement_policy_fenced = true;
                        }
                    }
                    assert_eq!(required_features_for(&req(vec![fenced])), vec![ID, EPE, EP]);
                }
                // The replicated downgrade fence itself needs the distinct
                // fence capability: a #3455 peer reads `-v3` stamps but
                // cannot decode the fence (#3597 review).
                assert_eq!(
                    required_features_for(&req(vec![entry(Command::FenceEnforcementPolicy)])),
                    vec![EPF]
                );
                // #4091: the guarded policy command also needs a peer that
                // decodes it.
                assert_eq!(
                    required_features_for(&req(vec![entry(Command::Identity {
                        command: IdentityCommand::SetEnforcementPolicyGuarded {
                            policy,
                            forwarded_claims: vec!["dept".into()],
                        },
                        local_users_enabled: false,
                        stamp_revisions: false,
                    })])),
                    vec![
                        ID,
                        EPE,
                        nano_falcon_protocol::cluster_join::FEATURE_AUTHZ_ENFORCEMENT_POLICY_GUARD
                    ]
                );
                assert!(
                    !required_features_for(&req(vec![entry(install(
                        vec![id_event.clone()],
                        None
                    ))]))
                    .contains(&EP)
                );
            }
            assert!(
                !required_features_for(&req(vec![entry(install(Vec::new(), None))])).contains(&ID)
            );
            // A non-identity record whose DATA mentions the text (top-level
            // fragment or nested staged fragment) is not identity traffic.
            let decoy =
                r#"{"DeploymentCreated":{"name":"IdentityChanged","xml":"\"IdentityChanged\""#;
            assert!(
                !required_features_for(&req(vec![entry(install(
                    Vec::new(),
                    Some(nanobpmn_engine_core::InstallFragment {
                        bytes: decoy.to_string(),
                        last: false,
                        identity: false,
                        model_capabilities: Vec::new(),
                        revision: false,
                    }),
                ))]))
                .contains(&ID)
            );
            // A CONTINUATION slice of a non-identity record can begin with
            // the identity tag (inside a `ProcessDeployed`'s data): the
            // typed flag, not the bytes, decides.
            assert!(
                !required_features_for(&req(vec![entry(install(
                    Vec::new(),
                    Some(nanobpmn_engine_core::InstallFragment {
                        bytes: r#"{"IdentityChanged":{"id":"x"}}"#.to_string(),
                        last: false,
                        identity: false,
                        model_capabilities: Vec::new(),
                        revision: false,
                    }),
                ))]))
                .contains(&ID)
            );
            assert!(
                !required_features_for(&req(vec![entry(install(
                    vec![Event::DeploymentInstallFragmentStaged {
                        unit: 1,
                        seq: 0,
                        bytes: decoy.to_string(),
                        identity: false,
                        model_capabilities: Vec::new(),
                        revision: false,
                    }],
                    None,
                ))]))
                .contains(&ID)
            );
            // A nested staged CONTINUATION slice of a non-identity record
            // that opens with the identity tag is not either: the staged
            // event's typed flag, not its bytes, decides.
            assert!(
                !required_features_for(&req(vec![entry(install(
                    vec![Event::DeploymentInstallFragmentStaged {
                        unit: 1,
                        seq: 0,
                        bytes: r#"{"IdentityChanged":{"id":"x"}}"#.to_string(),
                        identity: false,
                        model_capabilities: Vec::new(),
                        revision: false,
                    }],
                    None,
                ))]))
                .contains(&ID)
            );
            // ...while a nested slice of an identity record is, even one
            // whose bytes do not open the record.
            assert!(
                required_features_for(&req(vec![entry(install(
                    vec![Event::DeploymentInstallFragmentStaged {
                        unit: 1,
                        seq: 0,
                        bytes: "\"tail\"}".to_string(),
                        identity: true,
                        model_capabilities: Vec::new(),
                        revision: false,
                    }],
                    None,
                ))]))
                .contains(&ID)
            );
            assert!(
                required_features_for(&req(vec![entry(install(
                    vec![Event::DeploymentInstallFragmentStaged {
                        unit: 1,
                        seq: 0,
                        bytes: first_fragment[..first_fragment.len() / 2].to_string(),
                        identity: true,
                        model_capabilities: Vec::new(),
                        revision: false,
                    }],
                    None,
                ))]))
                .contains(&ID)
            );
        }
        // #2614: a variables-bearing failure never ships to a peer that
        // would ignore the variables; a bare failure requires nothing.
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("x".to_string(), nanobpmn_engine_core::Value::Int(1));
        assert_eq!(
            required_features_for(&req(vec![entry(Command::fail_job_with_variables(
                1, 1, "e", 0, vars
            ))])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_FAIL_JOB_VARIABLES]
        );
        assert!(required_features_for(&req(vec![entry(Command::fail_job(1, 1, "e"))])).is_empty());
        // #1863: a SUSPENDED-terminating cancel never ships to a peer that
        // would reject it; the legacy cancel requires nothing.
        assert_eq!(
            required_features_for(&req(vec![entry(
                Command::cancel_instance_including_suspended(1)
            )])),
            vec![nano_falcon_protocol::cluster_join::FEATURE_CANCEL_SUSPENDED_INSTANCE]
        );
        assert!(
            required_features_for(&req(vec![crate::oraft::Entry {
                log_id: LogId::new(crate::oraft::leader_id(1, 0), 1),
                payload: EntryPayload::Blank,
            }]))
            .is_empty()
        );
    }

    #[test]
    fn small_payloads_ride_raw_and_round_trip() {
        let json =
            r#"{"Vote":{"vote":{"leader_id":1,"committed":true},"last_log_id":null}}"#.to_string();
        let (payload, zip) = encode_rpc_payload(json.clone());
        assert!(!zip, "small RPC must not be compressed");
        assert_eq!(payload, json);
        assert_eq!(decode_rpc_payload(&payload, zip).unwrap(), json);
    }

    #[test]
    fn large_payloads_compress_and_round_trip() {
        // A big, highly-compressible variable blob (the case this targets).
        let json = format!(r#"{{"AppendEntries":{{"blob":"{}"}}}}"#, "x".repeat(8192));
        assert!(json.len() >= RAFT_RPC_COMPRESS_THRESHOLD);
        let (payload, zip) = encode_rpc_payload(json.clone());
        assert!(zip, "large RPC must be compressed");
        assert!(
            payload.len() < json.len(),
            "compression should shrink the payload"
        );
        assert_eq!(decode_rpc_payload(&payload, zip).unwrap(), json);
    }

    #[test]
    fn decode_passthrough_when_not_compressed() {
        let raw = "{\"k\":1}";
        assert_eq!(decode_rpc_payload(raw, false).unwrap(), raw);
    }

    fn deflate(raw: &[u8]) -> String {
        use std::io::Write;

        use base64::Engine;
        let mut enc = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::best());
        enc.write_all(raw).unwrap();
        base64::engine::general_purpose::STANDARD.encode(enc.finish().unwrap())
    }

    #[test]
    fn decode_rejects_a_deflate_bomb_past_the_cap() {
        // 64 MiB of zeros deflates to ~64 KiB; with a 1 MiB cap it must be
        // rejected, not inflated (#2302).
        let bomb = deflate(&vec![0u8; 64 * 1024 * 1024]);
        let err = decode_rpc_payload_limited(&bomb, true, 1024 * 1024).unwrap_err();
        assert!(err.contains("cap"), "{err}");
    }

    #[test]
    fn decode_rejects_an_oversized_raw_payload() {
        let raw = "x".repeat(2048);
        assert!(decode_rpc_payload_limited(&raw, false, 2047).is_err());
        assert_eq!(decode_rpc_payload_limited(&raw, false, 2048).unwrap(), raw);
    }

    #[test]
    fn decode_accepts_exactly_the_cap() {
        let raw = "y".repeat(4096);
        assert_eq!(
            decode_rpc_payload_limited(&deflate(raw.as_bytes()), true, 4096).unwrap(),
            raw
        );
        assert!(decode_rpc_payload_limited(&deflate(raw.as_bytes()), true, 4095).is_err());
    }

    proptest::proptest! {
        /// No input — raw or compressed, valid or not — decodes to more than
        /// the cap (#2302).
        #[test]
        fn no_input_decodes_past_the_cap(
            raw in proptest::collection::vec(proptest::num::u8::ANY, 0..8192),
            repeat in 1usize..64,
            limit in 0usize..16384,
            compress in proptest::bool::ANY,
        ) {
            let body: Vec<u8> = raw.iter().copied().cycle().take(raw.len() * repeat).collect();
            let text = String::from_utf8_lossy(&body).into_owned();
            let payload = if compress { deflate(text.as_bytes()) } else { text.clone() };
            if let Ok(out) = decode_rpc_payload_limited(&payload, compress, limit) {
                proptest::prop_assert!(out.len() <= limit);
                proptest::prop_assert_eq!(&out, &text);
            }
            // Arbitrary bytes posing as a compressed payload never exceed it either.
            if let Ok(out) = decode_rpc_payload_limited(&text, true, limit) {
                proptest::prop_assert!(out.len() <= limit);
            }
        }
    }

    #[test]
    fn decode_rejects_corrupt_compressed_payload() {
        assert!(decode_rpc_payload("not-valid-base64!!!", true).is_err());
    }

    /// A poisoned progress mutex (a panic while the guard is held mid-record)
    /// must not wedge snapshot progress tracking: `record`/`bytes_sent` recover
    /// the guard instead of panicking on the consensus hot path.
    #[test]
    fn snapshot_send_progress_survives_poisoned_lock() {
        let progress = SnapshotSendProgress::default();
        {
            let bytes: &Mutex<HashMap<NodeId, u64>> = &progress.bytes;
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _g = bytes.lock();
                panic!("poison progress");
            }));
        }
        progress.record(1, 512);
        assert_eq!(progress.bytes_sent(1), Some(512));
    }

    /// #2302 review: retained entries that each fit alone but together
    /// exceed a reduced cap (three ~6 MiB-class entries vs a cap that fits
    /// two) must be split before sending, judged on the exact serialized
    /// AppendEntries, not the count estimate.
    #[test]
    fn oversized_multi_entry_append_entries_is_split_before_send() {
        let req = heavy_append_entries(3, 96 * 1024);
        let len = serialized_json_len(&req).expect("len");
        let cap = usize::try_from(len * 2 / 3 + 1024).expect("cap");
        let hint = match check_append_entries_size(req, cap) {
            Err(b) => b.0,
            Ok(_) => panic!("an RPC over the cap must not be sent"),
        };
        assert!((1..3).contains(&hint), "hint {hint}");
        let smaller = heavy_append_entries(hint, 96 * 1024);
        let small_len = serialized_json_len(&smaller).expect("len");
        assert!(small_len <= cap as u64, "{small_len} > {cap}");
        assert!(check_append_entries_size(smaller, cap).is_ok());
        // The exact length is what the follower's decoder measures.
        let json = serde_json::to_string(&heavy_append_entries(3, 96 * 1024)).expect("ser");
        assert_eq!(json.len() as u64, len);
    }

    /// Fixed per-entry framing and post-admission fields count too: many
    /// tiny entries whose payload sum fits but whose framed JSON does not.
    #[test]
    fn many_small_entries_over_cap_by_framing_are_split() {
        let req = heavy_append_entries(64, 8);
        let len = serialized_json_len(&req).expect("len");
        let cap = usize::try_from(len / 2).expect("cap");
        assert!(check_append_entries_size(req, cap).is_err());
    }

    #[test]
    fn split_hint_is_total_and_shrinking() {
        assert_eq!(append_entries_split_hint(10, 10, 5), None);
        assert_eq!(append_entries_split_hint(11, 10, 1), None);
        assert_eq!(append_entries_split_hint(u64::MAX, 1, 2), Some(1));
        assert_eq!(append_entries_split_hint(20, 10, 4), Some(2));
        assert_eq!(append_entries_split_hint(11, 10, 4), Some(3));
        for len in [11u64, 1000, u64::MAX] {
            for n in [2u64, 3, 100, u64::MAX] {
                let h = append_entries_split_hint(len, 10, n).expect("split");
                assert!(h >= 1 && h < n);
            }
        }
    }

    /// A large AppendEntries (the batched journal payload #1933 saw time out)
    /// with `n` entries carrying a `bytes`-sized string variable each.
    fn heavy_append_entries(n: u64, bytes: usize) -> RaftRpcRequest {
        use nanobpmn_engine_core::Command;

        use crate::oraft::{EntryPayload, LogId, Vote};
        let entries = (1..=n)
            .map(|i| crate::oraft::Entry {
                log_id: LogId::new(crate::oraft::leader_id(1, 0), i),
                payload: EntryPayload::Normal(crate::raft::ReplicatedBatch::new(vec![
                    crate::raft::ReplicatedCommand {
                        command: Command::UpdateClusterVariable {
                            tenant_id: None,
                            name: format!("v{i}"),
                            value: nanobpmn_engine_core::Value::Str(
                                (0..bytes)
                                    .map(|j| char::from(b'a' + ((j * 7 + i as usize) % 26) as u8))
                                    .collect(),
                            ),
                            metadata: Default::default(),
                        },
                        now: 0,
                        operation_reference: None,
                        caller: None,
                        terminal_deadlines: std::collections::BTreeMap::new(),
                        remote_buffered_delivery: false,
                        event_gateway_runtime: false,
                        boundary_canceling_listeners: false,
                        message_correlation_ack_v2: false,
                        start_dispatch_ack: false,
                        stored_value_bounds: false,
                        stored_value_bounds_v2: false,
                        start_admission_shed: false,
                        fanout_bounds: false,
                        adhoc_tool_boundaries: false,
                        adhoc_script_tools: false,
                        fanout_byte_bounds: false,
                        fanout_teardown_continuations: false,
                        deployment_reused_definition: false,
                        config_distribution: false,
                        usage_assigned_at: false,
                        scope_teardown_stages: false,
                        signal_output_staging: false,
                        adhoc_container_outputs: false,
                        activate_capabilities: Vec::new(),
                        subscription_process_id: false,
                        enforcement_policy_fenced: false,
                        budget_semantics: crate::raft::BUDGET_SEMANTICS_CURRENT,
                        entry_version: crate::raft::ENTRY_VERSION_LEGACY,
                    },
                ])),
            })
            .collect();
        RaftRpcRequest::AppendEntries(AppendEntriesRequest {
            vote: Vote::new_committed(1, 0),
            prev_log_id: None,
            entries,
            leader_commit: None,
        })
    }

    /// Records every AppendEntries it receives and answers with a fixed reply.
    struct RecordingTransport {
        sent: Mutex<Vec<AppendEntriesRequest<RaftConfig>>>,
        reply: AppendEntriesResponse<RaftConfig>,
    }

    impl RaftTransport for RecordingTransport {
        fn send<'a>(
            &'a self,
            _target: NodeId,
            _partition: u64,
            req: RaftRpcRequest,
        ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
            Box::pin(async move {
                match req {
                    RaftRpcRequest::AppendEntries(r) => {
                        self.sent.lock().unwrap_or_else(|e| e.into_inner()).push(r);
                        Ok(RaftRpcResponse::AppendEntries(self.reply.clone()))
                    }
                    _ => Err(TransportError("unexpected rpc".into())),
                }
            })
        }
    }

    fn connection(
        reply: AppendEntriesResponse<RaftConfig>,
    ) -> (PartitionConnection, Arc<RecordingTransport>) {
        let t = Arc::new(RecordingTransport {
            sent: Mutex::new(Vec::new()),
            reply,
        });
        let conn = PartitionConnection {
            transport: t.clone(),
            partition: 0,
            target: 2,
            snapshot_progress: Arc::new(SnapshotSendProgress::default()),
            outbound_open: Arc::new(AtomicBool::new(true)),
            log_io: None,
            copy_limit: |_, _| None,
            size_checks: SenderCodecGates::default().of(0, 2),
            failed_targets: Arc::default(),
        };
        (conn, t)
    }

    fn ae(req: RaftRpcRequest) -> AppendEntriesRequest<RaftConfig> {
        match req {
            RaftRpcRequest::AppendEntries(r) => r,
            _ => panic!("not append-entries"),
        }
    }

    /// Sends an oversized 3-entry request (cap fits fewer) with `reply` and
    /// returns (response, the requests that reached the wire, cap).
    async fn send_oversized(
        reply: AppendEntriesResponse<RaftConfig>,
    ) -> (
        AppendEntriesResponse<RaftConfig>,
        Vec<AppendEntriesRequest<RaftConfig>>,
        usize,
    ) {
        let req = heavy_append_entries(3, 96 * 1024);
        let len = serialized_json_len(&req).expect("len");
        let cap = usize::try_from(len * 2 / 3 + 1024).expect("cap");
        let (conn, t) = connection(reply);
        let option = RPCOption::new(std::time::Duration::from_secs(5));
        let resp = conn
            .append_entries_capped(ae(req), &option, cap)
            .await
            .expect("send");
        let sent = std::mem::take(&mut *t.sent.lock().unwrap_or_else(|e| e.into_inner()));
        (resp, sent, cap)
    }

    /// #3421 review: an oversized request sends ONE fitting prefix that keeps
    /// the original `prev_log_id`, in order, and a success acknowledges only
    /// that prefix, so openraft sends the remainder itself.
    #[tokio::test]
    async fn oversized_append_entries_sends_only_a_fitting_prefix() {
        let (resp, sent, cap) = send_oversized(AppendEntriesResponse::Success).await;
        assert_eq!(sent.len(), 1, "only the prefix reaches the wire");
        let head = &sent[0];
        let full = ae(heavy_append_entries(3, 96 * 1024));
        assert_eq!(head.prev_log_id, full.prev_log_id);
        assert!(!head.entries.is_empty() && head.entries.len() < full.entries.len());
        for (a, b) in head.entries.iter().zip(full.entries.iter()) {
            assert_eq!(a.log_id, b.log_id, "prefix keeps entry order");
        }
        let len = serialized_json_len(&RaftRpcRequest::AppendEntries(head.clone())).expect("len");
        assert!(len <= cap as u64, "{len} > {cap}");
        let last = head.entries.last().map(|e| e.log_id);
        assert_eq!(resp, AppendEntriesResponse::PartialSuccess(last));
    }

    /// A conflict, higher vote or partial success on the prefix refers to the
    /// original `prev_log_id`/vote and is forwarded unchanged; the adapter can
    /// convert it without panicking.
    #[tokio::test]
    async fn oversized_append_entries_forwards_non_success_replies() {
        let partial = AppendEntriesResponse::PartialSuccess(None);
        let higher = AppendEntriesResponse::HigherVote(crate::oraft::Vote::new(9, 3));
        for reply in [AppendEntriesResponse::Conflict(None), partial, higher] {
            let (resp, sent, _) = send_oversized(reply.clone()).await;
            assert_eq!(sent.len(), 1);
            assert_eq!(resp, reply);
        }
    }

    /// A request that fits is sent whole and its success stays a full success.
    #[tokio::test]
    async fn fitting_append_entries_is_sent_whole() {
        let (conn, t) = connection(AppendEntriesResponse::Success);
        let option = RPCOption::new(std::time::Duration::from_secs(5));
        let resp = conn
            .append_entries_capped(ae(heavy_append_entries(3, 64)), &option, usize::MAX)
            .await
            .expect("send");
        assert_eq!(resp, AppendEntriesResponse::Success);
        let sent = t.sent.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].entries.len(), 3);
    }

    #[test]
    fn prefix_response_acknowledges_only_the_prefix() {
        let id = Some(crate::oraft::LogId::new(crate::oraft::leader_id(1, 0), 2));
        assert_eq!(
            prefix_response(AppendEntriesResponse::<RaftConfig>::Success, None),
            AppendEntriesResponse::Success
        );
        assert_eq!(
            prefix_response(AppendEntriesResponse::<RaftConfig>::Success, Some(id)),
            AppendEntriesResponse::PartialSuccess(id)
        );
        assert_eq!(
            prefix_response(
                AppendEntriesResponse::<RaftConfig>::Conflict(None),
                Some(id)
            ),
            AppendEntriesResponse::Conflict(None)
        );
    }

    /// #3401 review: the AppendEntries response keeps the deployed (vendored
    /// openraft 0.9) wire shape in both directions, a hinted `Conflict`
    /// included, and the hint survives the `AppendResult` boundary.
    #[test]
    fn append_entries_response_keeps_the_deployed_conflict_shape() {
        let id = crate::oraft::LogId::new(crate::oraft::leader_id(1, 0), 4);
        let hinted = AppendEntriesResponse::<RaftConfig>::Conflict(Some(id));
        let json = serde_json::to_value(&hinted).unwrap();
        assert!(
            json.get("Conflict").is_some_and(|v| v.is_object()),
            "{json}"
        );
        assert_eq!(
            serde_json::from_value::<AppendEntriesResponse<RaftConfig>>(json).unwrap(),
            hinted
        );
        // An old (0.9) peer's empty-log conflict and old unhinted shape.
        let none: AppendEntriesResponse<RaftConfig> =
            serde_json::from_str(r#"{"Conflict":null}"#).unwrap();
        assert_eq!(none, AppendEntriesResponse::Conflict(None));
        assert_eq!(
            serde_json::to_string(&none).unwrap(),
            r#"{"Conflict":null}"#
        );
        // Hint round-trips through AppendResult (follower -> wire -> leader).
        let prev = crate::oraft::LogId::new(crate::oraft::leader_id(1, 0), 6);
        let res = append_result(hinted.clone(), Some(prev), None).unwrap();
        assert_eq!(
            res,
            Err(AppendError::Conflict {
                log_id: prev,
                hint: Some(ConflictHint::new(vec![id]))
            })
        );
        assert_eq!(AppendEntriesResponse::from(res), hinted);
    }

    #[test]
    fn append_result_maps_every_v1_response() {
        let prev_id = crate::oraft::LogId::new(crate::oraft::leader_id(1, 0), 2);
        let prev = Some(prev_id);
        let last = Some(crate::oraft::LogId::new(crate::oraft::leader_id(1, 0), 5));
        let vote = crate::oraft::Vote::new(9, 3);
        assert_eq!(
            append_result(AppendEntriesResponse::<RaftConfig>::Success, prev, last),
            Some(Ok(last))
        );
        assert_eq!(
            append_result(
                AppendEntriesResponse::<RaftConfig>::PartialSuccess(prev),
                prev,
                last
            ),
            Some(Ok(prev))
        );
        assert_eq!(
            append_result(
                AppendEntriesResponse::<RaftConfig>::Conflict(None),
                prev,
                last
            ),
            Some(Err(AppendError::Conflict {
                log_id: prev_id,
                hint: None
            }))
        );
        assert_eq!(
            append_result(
                AppendEntriesResponse::<RaftConfig>::HigherVote(vote),
                prev,
                last
            ),
            Some(Err(AppendError::HigherVote(vote)))
        );
        // openraft-legacy's adapter panics here; ours reports a protocol fault.
        assert_eq!(
            append_result(
                AppendEntriesResponse::<RaftConfig>::Conflict(None),
                None,
                last
            ),
            None
        );
    }

    #[test]
    fn final_snapshot_chunk_deadline_scales_with_size() {
        let unit = std::time::Duration::from_secs(2);
        assert_eq!(snapshot_chunk_deadline(unit, 10_000, 100, false), unit);
        assert_eq!(snapshot_chunk_deadline(unit, 10_000, 100, true), unit * 100);
        assert_eq!(snapshot_chunk_deadline(unit, 10_001, 100, true), unit * 101);
        assert_eq!(snapshot_chunk_deadline(unit, 0, 100, true), unit);
        assert_eq!(snapshot_chunk_deadline(unit, 10, 0, true), unit);
        assert_eq!(
            snapshot_chunk_deadline(unit, u64::MAX, 1, true),
            unit.saturating_mul(u32::MAX)
        );
    }

    /// P2 (#3402): the AppendEntries deadline is decoupled from (and never
    /// shorter than) openraft's heartbeat ttl.
    #[test]
    fn append_entries_deadline_is_decoupled_from_heartbeat() {
        let ms = std::time::Duration::from_millis;
        assert_eq!(append_entries_deadline(ms(250), ms(1_000)), ms(1_000));
        assert_eq!(append_entries_deadline(ms(5_000), ms(1_000)), ms(5_000));
    }

    /// Answers AppendEntries with `Success` after `delay`, recording the
    /// transport deadline each request carried.
    struct AppendSink {
        delay: std::time::Duration,
        timeouts: Mutex<Vec<std::time::Duration>>,
    }

    impl RaftTransport for AppendSink {
        fn send<'a>(
            &'a self,
            _target: NodeId,
            _partition: u64,
            req: RaftRpcRequest,
        ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
            Box::pin(async move {
                tokio::time::sleep(self.delay).await;
                match req {
                    RaftRpcRequest::AppendEntries(_) => Ok(RaftRpcResponse::AppendEntries(
                        AppendEntriesResponse::Success,
                    )),
                    _ => Err(TransportError("unexpected rpc".into())),
                }
            })
        }

        fn send_within<'a>(
            &'a self,
            target: NodeId,
            partition: u64,
            req: RaftRpcRequest,
            timeout: std::time::Duration,
        ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
            self.timeouts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(timeout);
            self.send(target, partition, req)
        }
    }

    async fn stream_one_append(
        delay: std::time::Duration,
        ttl: std::time::Duration,
    ) -> (
        Result<AppendResult<RaftConfig>, RPCError<RaftConfig>>,
        Vec<std::time::Duration>,
    ) {
        use futures_util::StreamExt;
        let sink = Arc::new(AppendSink {
            delay,
            timeouts: Mutex::new(Vec::new()),
        });
        let mut conn = PartitionConnection {
            transport: sink.clone(),
            partition: 0,
            target: 2,
            snapshot_progress: Arc::new(SnapshotSendProgress::default()),
            outbound_open: Arc::new(AtomicBool::new(true)),
            log_io: None,
            copy_limit: |_, _| None,
            size_checks: SenderCodecGates::default().of(0, 2),
            failed_targets: Arc::default(),
        };
        let req = AppendEntriesRequest {
            vote: crate::oraft::Vote::new_committed(1, 0),
            prev_log_id: None,
            leader_commit: None,
            entries: vec![],
        };
        let res = {
            let mut strm = conn
                .stream_append(futures_util::stream::iter([req]), RPCOption::new(ttl))
                .await
                .expect("stream opened");
            strm.next().await.expect("one response")
        };
        let timeouts =
            std::mem::take(&mut *sink.timeouts.lock().unwrap_or_else(|e| e.into_inner()));
        (res, timeouts)
    }

    /// P2 (#3402): an AppendEntries opened with openraft's heartbeat ttl is
    /// sent with the decoupled deadline, so a follower that answers after one
    /// heartbeat (but within the deadline) is not cut off.
    #[tokio::test]
    async fn stream_append_outlives_the_heartbeat_ttl() {
        let heartbeat = std::time::Duration::from_millis(1);
        let configured = crate::raft::append_entries_timeout();
        assert!(configured > heartbeat * 20);
        let (res, timeouts) = stream_one_append(heartbeat * 20, heartbeat).await;
        assert!(
            res.is_ok(),
            "answered within the decoupled deadline: {res:?}"
        );
        assert_eq!(timeouts, vec![configured]);
    }

    /// ...and a follower that never answers within the deadline fails the RPC
    /// with a (backoff-free) `Network` error rather than hanging.
    #[tokio::test]
    async fn stream_append_times_out_at_the_deadline() {
        let configured = crate::raft::append_entries_timeout();
        let (res, _) =
            stream_one_append(configured * 3 / 2, std::time::Duration::from_millis(1)).await;
        assert!(matches!(res, Err(RPCError::Network(_))), "{res:?}");
    }

    /// Answers every InstallSnapshot chunk with `vote`, recording the chunks.
    struct SnapshotSink {
        chunks: Mutex<Vec<InstallSnapshotRequest<RaftConfig>>>,
        /// The per-request deadline each chunk was sent with.
        timeouts: Mutex<Vec<std::time::Duration>>,
        vote: crate::oraft::Vote,
    }

    impl RaftTransport for SnapshotSink {
        fn send<'a>(
            &'a self,
            _target: NodeId,
            _partition: u64,
            req: RaftRpcRequest,
        ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
            Box::pin(async move {
                match req {
                    RaftRpcRequest::InstallSnapshot(r) => {
                        self.chunks
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(r);
                        Ok(RaftRpcResponse::InstallSnapshot(InstallSnapshotResponse {
                            vote: self.vote,
                        }))
                    }
                    _ => Err(TransportError("unexpected rpc".into())),
                }
            })
        }

        fn send_within<'a>(
            &'a self,
            target: NodeId,
            partition: u64,
            req: RaftRpcRequest,
            timeout: std::time::Duration,
        ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
            self.timeouts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(timeout);
            self.send(target, partition, req)
        }
    }

    async fn send_snapshot_through(
        data: &[u8],
        chunk: usize,
        reply_vote: crate::oraft::Vote,
    ) -> (
        Result<SnapshotResponse<RaftConfig>, StreamingError<RaftConfig>>,
        Vec<InstallSnapshotRequest<RaftConfig>>,
        Arc<SnapshotSendProgress>,
        Vec<std::time::Duration>,
    ) {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "nb-raft-net-snap-{}-{}.bin",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::write(&path, data).expect("write");
        let snapshot = crate::oraft::Snapshot {
            meta: Default::default(),
            snapshot: crate::raft::SnapshotFile::open_for_test(path.clone())
                .await
                .expect("open"),
        };
        let sink = Arc::new(SnapshotSink {
            chunks: Mutex::new(Vec::new()),
            timeouts: Mutex::new(Vec::new()),
            vote: reply_vote,
        });
        let progress = Arc::new(SnapshotSendProgress::default());
        let conn = PartitionConnection {
            transport: sink.clone(),
            partition: 0,
            target: 2,
            snapshot_progress: progress.clone(),
            outbound_open: Arc::new(AtomicBool::new(true)),
            log_io: None,
            copy_limit: |_, _| None,
            size_checks: SenderCodecGates::default().of(0, 2),
            failed_targets: Arc::default(),
        };
        let leader = crate::oraft::Vote::new_committed(1, 0);
        let res = conn
            .send_snapshot_chunked(
                leader,
                snapshot,
                std::future::pending(),
                std::time::Duration::from_secs(5),
                chunk,
            )
            .await;
        let _ = std::fs::remove_file(&path);
        let chunks = std::mem::take(&mut *sink.chunks.lock().unwrap_or_else(|e| e.into_inner()));
        let timeouts =
            std::mem::take(&mut *sink.timeouts.lock().unwrap_or_else(|e| e.into_inner()));
        (res, chunks, progress, timeouts)
    }

    /// #3400: the app-side `full_snapshot` ships the file as contiguous
    /// 0.9-wire chunks of one transfer, the last flagged `done`, and records
    /// every acknowledged byte as transfer progress.
    #[tokio::test]
    async fn full_snapshot_sends_contiguous_v1_chunks() {
        let data: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        let leader = crate::oraft::Vote::new_committed(1, 0);
        let (res, chunks, progress, timeouts) = send_snapshot_through(&data, 300, leader).await;
        assert_eq!(res.expect("sent").vote, leader);
        assert_eq!(chunks.len(), 4);
        let mut joined = Vec::new();
        for (i, c) in chunks.iter().enumerate() {
            assert_eq!(c.offset, joined.len() as u64, "chunk {i} is contiguous");
            assert_eq!(c.done, i == 3, "only the last chunk is done");
            assert_eq!(c.vote, leader);
            assert_eq!(c.meta.snapshot_id, chunks[0].meta.snapshot_id);
            joined.extend_from_slice(&c.data);
        }
        assert_eq!(joined, data);
        assert_eq!(progress.bytes_sent(2), Some(1000));
        // Every chunk carries its deadline down to the transport request, so
        // the size-scaled final deadline is not capped by the link default.
        let unit = std::time::Duration::from_secs(5);
        assert_eq!(timeouts, vec![unit, unit, unit, unit * 4]);
    }

    /// A non-final chunk answered with a LOWER vote (the receiver adopts the
    /// leader's vote only on final install) must not end the transfer: every
    /// chunk is still sent and the final answer is reported.
    #[tokio::test]
    async fn full_snapshot_continues_past_a_lower_vote() {
        let lower = crate::oraft::Vote::new(0, 0);
        let (res, chunks, _, _) = send_snapshot_through(&[3u8; 900], 300, lower).await;
        assert!(res.is_ok());
        assert_eq!(chunks.len(), 3, "a lower vote does not stop the transfer");
        assert!(chunks[2].done);
    }

    /// An empty snapshot is still one `done` chunk; a higher vote from the
    /// target ends the transfer at once and is reported back.
    #[tokio::test]
    async fn full_snapshot_edge_cases() {
        let leader = crate::oraft::Vote::new_committed(1, 0);
        let (res, chunks, _, _) = send_snapshot_through(&[], 300, leader).await;
        assert!(res.is_ok());
        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].done && chunks[0].data.is_empty());

        let higher = crate::oraft::Vote::new(7, 2);
        let (res, chunks, _, _) = send_snapshot_through(&[1u8; 900], 300, higher).await;
        assert_eq!(res.expect("answered").vote, higher);
        assert_eq!(chunks.len(), 1, "a higher vote stops the transfer");
    }

    /// Never answers an RPC; signals once the first one is in flight.
    struct HangingSink(tokio::sync::Notify);

    impl RaftTransport for HangingSink {
        fn send<'a>(
            &'a self,
            _target: NodeId,
            _partition: u64,
            _req: RaftRpcRequest,
        ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
            self.0.notify_one();
            Box::pin(std::future::pending())
        }
    }

    /// A cancel that lands while a chunk RPC is pending (including the final,
    /// size-scaled one) ends the transfer at once instead of waiting out the
    /// chunk deadline.
    #[tokio::test]
    async fn full_snapshot_cancel_interrupts_pending_chunk() {
        for data_len in [100usize, 900] {
            let path = std::env::temp_dir().join(format!(
                "nb-raft-net-snap-cancel-{}-{data_len}.bin",
                std::process::id()
            ));
            std::fs::write(&path, vec![1u8; data_len]).expect("write");
            let snapshot = crate::oraft::Snapshot {
                meta: Default::default(),
                snapshot: crate::raft::SnapshotFile::open_for_test(path.clone())
                    .await
                    .expect("open"),
            };
            let sink = Arc::new(HangingSink(tokio::sync::Notify::new()));
            let conn = PartitionConnection {
                transport: sink.clone(),
                partition: 0,
                target: 2,
                snapshot_progress: Arc::new(SnapshotSendProgress::default()),
                outbound_open: Arc::new(AtomicBool::new(true)),
                log_io: None,
                copy_limit: |_, _| None,
                size_checks: SenderCodecGates::default().of(0, 2),
                failed_targets: Arc::default(),
            };
            let started = sink.clone();
            let cancel = async move {
                started.0.notified().await;
                ReplicationClosed::new("test cancel")
            };
            let res = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                conn.send_snapshot_chunked(
                    crate::oraft::Vote::new_committed(1, 0),
                    snapshot,
                    cancel,
                    std::time::Duration::from_secs(3600),
                    300,
                ),
            )
            .await
            .expect("cancel must interrupt the pending chunk RPC");
            let _ = std::fs::remove_file(&path);
            assert!(
                matches!(res, Err(StreamingError::Closed(_))),
                "cancelled transfer reports Closed"
            );
        }
    }

    thread_local! {
        /// Codec invocations that ran on the current OS thread. A
        /// current-thread runtime polls every task on the test thread, so an
        /// inline codec bumps the test thread's counter, while an offloaded
        /// one bumps a blocking-pool thread's — deterministic, no timing.
        static CODEC_ON_THREAD: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    pub(super) fn note_codec_on_this_thread() {
        CODEC_ON_THREAD.with(|c| c.set(c.get().saturating_add(1)));
    }

    fn codec_on_this_thread() -> u64 {
        CODEC_ON_THREAD.with(std::cell::Cell::get)
    }

    /// #1933 regression guard: the codec of a heavy Raft RPC must run OFF the
    /// async worker (on the blocking pool), so its CPU never stalls co-hosted
    /// partitions' replication tasks. Asserted structurally — the codec must
    /// not have executed on the runtime's own thread — rather than by racing a
    /// sentinel task against the payload's encode time.
    #[tokio::test(flavor = "current_thread")]
    async fn heavy_rpc_codec_runs_off_the_async_worker() {
        let req = heavy_append_entries(16, 256 * 1024);
        let before = codec_on_this_thread();
        let (wire, compressed) = encode_request_offloaded(req, &CodecGate::inbound())
            .await
            .expect("encode");
        assert_eq!(
            codec_on_this_thread(),
            before,
            "heavy AppendEntries encode ran inline on the async worker"
        );
        assert!(
            compressed,
            "a multi-MB AppendEntries is compressed for the wire"
        );

        let (back, _) = decode_request_offloaded(&wire, compressed, &CodecGate::inbound())
            .await
            .expect("decode");
        assert_eq!(
            codec_on_this_thread(),
            before,
            "heavy AppendEntries decode ran inline on the async worker"
        );
        assert_eq!(
            serde_json::to_string(&back).expect("ser"),
            serde_json::to_string(&heavy_append_entries(16, 256 * 1024)).expect("ser"),
            "offloaded codec round-trips the RPC unchanged"
        );
    }

    /// Guards the probe itself: an inline (small) codec IS counted on this
    /// thread, so the off-worker assertion above cannot pass vacuously.
    #[tokio::test(flavor = "current_thread")]
    async fn codec_probe_counts_inline_codec() {
        let req = RaftRpcRequest::Vote(openraft::raft::VoteRequest::new(
            crate::oraft::Vote::new(2, 1),
            None,
        ));
        let before = codec_on_this_thread();
        let (wire, compressed) = encode_request_offloaded(req, &CodecGate::inbound())
            .await
            .expect("encode");
        decode_request_offloaded(&wire, compressed, &CodecGate::inbound())
            .await
            .expect("decode");
        assert_eq!(codec_on_this_thread(), before + 2);
    }

    /// Small control RPCs keep the inline codec (no blocking-pool hop) and
    /// still round-trip.
    #[tokio::test(flavor = "current_thread")]
    async fn vote_codec_round_trips_inline() {
        let req = RaftRpcRequest::Vote(openraft::raft::VoteRequest::new(
            crate::oraft::Vote::new(2, 1),
            None,
        ));
        assert_eq!(req.kind(), "vote");
        let (wire, compressed) = encode_request_offloaded(req, &CodecGate::inbound())
            .await
            .expect("encode");
        assert!(!compressed);
        let (back, _) = decode_request_offloaded(&wire, compressed, &CodecGate::inbound())
            .await
            .expect("decode");
        assert_eq!(back.kind(), "vote");
    }

    /// #1933 review: an empty AppendEntries (heartbeat) is liveness traffic
    /// with no payload; it must encode inline (no blocking-pool hop), so it
    /// never queues behind large codecs or snapshot work.
    #[tokio::test(flavor = "current_thread")]
    async fn heartbeat_append_entries_encodes_inline() {
        let req = heavy_append_entries(0, 0);
        assert!(!req.heavy_codec(), "empty AppendEntries is not heavy");
        let before = codec_on_this_thread();
        let (wire, compressed) = encode_request_offloaded(req, &CodecGate::inbound())
            .await
            .expect("encode");
        assert_eq!(
            codec_on_this_thread(),
            before + 1,
            "heartbeat encode hopped to the blocking pool"
        );
        assert!(!compressed);
        let (back, _) = decode_request_offloaded(&wire, compressed, &CodecGate::inbound())
            .await
            .expect("decode");
        assert_eq!(back.kind(), "append_entries");
        assert!(heavy_append_entries(1, 8).heavy_codec());
    }

    /// A runtime whose one blocking thread is held until the sender is dropped
    /// or used, so every codec job queues behind it.
    fn stalled_pool() -> (tokio::runtime::Runtime, std::sync::mpsc::Sender<()>) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("runtime");
        let (release, held) = std::sync::mpsc::channel::<()>();
        rt.spawn_blocking(move || {
            let _ = held.recv();
        });
        (rt, release)
    }

    /// Codec jobs that ran on the pool's one thread, once its queue is empty.
    async fn pool_codecs() -> usize {
        let ran = tokio::task::spawn_blocking(codec_on_this_thread)
            .await
            .expect("the pool drains");
        usize::try_from(ran).expect("small")
    }

    const DEADLINE: std::time::Duration = std::time::Duration::from_millis(5);

    /// #4706 review: decodes whose callers gave up stay queued with their
    /// payload while the blocking pool is stalled, so they keep their slots
    /// and the next one is refused. Red before the fix: all of them queued.
    #[test]
    fn decodes_queued_on_a_stalled_pool_are_bounded() {
        let cap = codec_gate::MAX_LARGE_INBOUND_RPCS;
        let json = serde_json::to_string(&heavy_append_entries(1, 4096)).expect("ser");
        let (wire, zip) = encode_rpc_payload(json);
        assert!(zip);
        let gate = CodecGate::inbound();
        let (rt, release) = stalled_pool();
        rt.block_on(async {
            for _ in 0..cap {
                let decode = decode_request_offloaded(&wire, zip, &gate);
                assert!(tokio::time::timeout(DEADLINE, decode).await.is_err());
            }
            let extra = decode_request_offloaded(&wire, zip, &gate);
            let extra = tokio::time::timeout(DEADLINE, extra).await;
            assert!(
                matches!(extra, Ok(Err(DecodeError::Refused))),
                "refused at once"
            );
            // A control RPC is decoded inline and needs no slot.
            let vote = serde_json::to_string(&RaftRpcRequest::Vote(
                openraft::raft::VoteRequest::new(crate::oraft::Vote::new(2, 1), None),
            ))
            .expect("ser");
            let (_, slot) = decode_request_offloaded(&vote, false, &gate)
                .await
                .expect("a vote is decoded");
            assert!(slot.is_none());

            drop(release);
            assert_eq!(pool_codecs().await, cap);
            // The slot stays with the decoded request.
            let held = decode_request_offloaded(&wire, zip, &gate)
                .await
                .expect("a drained pool decodes again");
            assert_eq!(gate.available(), cap - 1);
            drop(held);
            assert_eq!(gate.available(), cap);
        });
    }

    /// The sending side of the same class: timed-out retries wait for a slot
    /// instead of queueing one more encode each.
    #[test]
    fn encodes_queued_on_a_stalled_pool_are_bounded() {
        let cap = codec_gate::MAX_SENDER_CODEC_JOBS;
        let gates = SenderCodecGates::default();
        let (rt, release) = stalled_pool();
        rt.block_on(async {
            for _ in 0..cap * 3 {
                let gate = gates.of(0, 1);
                let encode = encode_request_offloaded(heavy_append_entries(1, 4096), &gate);
                assert!(tokio::time::timeout(DEADLINE, encode).await.is_err());
            }
            assert_eq!(gates.of(0, 2).available(), cap, "targets are independent");
            drop(release);
            assert_eq!(pool_codecs().await, cap);
            encode_request_offloaded(heavy_append_entries(1, 4096), &gates.of(0, 1))
                .await
                .expect("a drained pool encodes again");
        });
    }

    /// The same for the size check in front of every AppendEntries.
    #[test]
    fn size_checks_queued_on_a_stalled_pool_are_bounded() {
        let mut network = PartitionNetwork::new(Arc::new(NullTransport), 0, Arc::default());
        let (rt, release) = stalled_pool();
        rt.block_on(async {
            for _ in 0..codec_gate::MAX_SENDER_CODEC_JOBS * 3 {
                // A fresh connection each time, as a leader change makes one.
                let mut conn = network.new_client(1, &BasicNode::default()).await;
                let RaftRpcRequest::AppendEntries(req) = heavy_append_entries(1, 4096) else {
                    unreachable!("an AppendEntries");
                };
                let send = conn.append_entries(req, RPCOption::new(DEADLINE));
                assert!(tokio::time::timeout(DEADLINE, send).await.is_err());
            }
            assert_eq!(network.size_checks.of(0, 1).available(), 0);
            drop(release);
            pool_codecs().await;
            assert_eq!(
                network.size_checks.of(0, 1).available(),
                codec_gate::MAX_SENDER_CODEC_JOBS
            );
        });
    }

    /// Acknowledges everything, or rejects each append with the newer vote, and
    /// keeps what it was asked to carry.
    #[derive(Default)]
    struct Carried(
        Mutex<Vec<RaftRpcRequest>>,
        Mutex<Option<crate::oraft::Vote>>,
    );

    impl RaftTransport for Carried {
        fn send<'a>(
            &'a self,
            _target: NodeId,
            _partition: u64,
            req: RaftRpcRequest,
        ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
            let resp = match &req {
                RaftRpcRequest::AppendEntries(_) => {
                    let newer = *self.1.lock().unwrap();
                    RaftRpcResponse::AppendEntries(newer.map_or(
                        AppendEntriesResponse::Success,
                        AppendEntriesResponse::HigherVote,
                    ))
                }
                RaftRpcRequest::Vote(v) | RaftRpcRequest::PreVote(v) => {
                    RaftRpcResponse::Vote(VoteResponse::new(v.vote, None, true))
                }
                RaftRpcRequest::InstallSnapshot(s) => {
                    RaftRpcResponse::InstallSnapshot(InstallSnapshotResponse { vote: s.vote })
                }
            };
            self.0.lock().unwrap().push(req);
            Box::pin(async move { Ok(resp) })
        }
    }

    /// #4995: a target on a release without the debug hook gets no state past
    /// its limit, neither as entries nor in a snapshot of a compacted log.
    #[tokio::test]
    async fn a_limited_target_is_sent_nothing_past_its_limit() {
        use crate::oraft::{Entry, EntryPayload, LogId, Vote, leader_id};

        let at = |index| LogId::new(leader_id(1, 0), index);
        let vote = Vote::new_committed(1, 0);
        let snapshot = |last| InstallSnapshotRequest {
            vote,
            meta: TransferMeta {
                last_log_id: Some(at(last)),
                last_membership: crate::oraft::StoredMembership::default(),
                snapshot_id: String::new(),
            },
            offset: 0,
            data: vec![0; 8],
            done: false,
        };
        let append = |entries: std::ops::Range<u64>| AppendEntriesRequest {
            vote,
            prev_log_id: None,
            entries: entries
                .map(|i| Entry {
                    log_id: at(i),
                    payload: EntryPayload::Blank,
                })
                .collect(),
            leader_commit: None,
        };
        let wait = std::time::Duration::from_secs(1);
        let option = RPCOption::new(wait);
        let carried = Arc::new(Carried::default());
        let mut network = PartitionNetwork::new(carried.clone(), 1, Arc::default());
        let mut to = network.new_client(2, &BasicNode::default()).await;
        to.copy_limit = |partition, to| (partition == 1 && to == Some(2)).then_some(3);

        let refused = to.install_snapshot_chunk(snapshot(3), wait).await;
        // Retryable: the transfer goes on once the limit is removed.
        assert!(
            matches!(refused, Err(StreamingError::Unreachable(_))),
            "{refused:?}"
        );
        let sent = std::mem::take(&mut *carried.0.lock().unwrap());
        assert!(
            matches!(&sent[..], [RaftRpcRequest::AppendEntries(a)]
                if a.vote == vote && a.entries.is_empty() && a.leader_commit.is_none()),
            "only the vote is sent: {sent:?}"
        );
        assert_eq!(to.snapshot_progress.bytes_sent(2), None);

        // A stale leader steps down on the newer vote, but retries an error.
        let newer = Vote::new_committed(2, 1);
        *carried.1.lock().unwrap() = Some(newer);
        let rejected = to.install_snapshot_chunk(snapshot(3), wait).await;
        assert_eq!(rejected.expect("a rejection, not an error").vote, newer);
        *carried.1.lock().unwrap() = None;
        carried.0.lock().unwrap().clear();

        let cut = to.append_entries_answered(append(0..5), &option).await;
        assert!(matches!(cut, Err(RPCError::Unreachable(_))), "{cut:?}");
        let sent = std::mem::take(&mut *carried.0.lock().unwrap());
        assert!(
            matches!(&sent[..], [RaftRpcRequest::AppendEntries(a)] if a.entries.len() == 3),
            "{sent:?}"
        );

        assert!(
            to.append_entries_answered(append(0..3), &option)
                .await
                .is_ok()
        );
        assert!(to.install_snapshot_chunk(snapshot(2), wait).await.is_ok());
        to.copy_limit = |_, _| None;
        assert!(
            to.append_entries_answered(append(0..5), &option)
                .await
                .is_ok()
        );
        assert!(to.install_snapshot_chunk(snapshot(3), wait).await.is_ok());
        assert_eq!(carried.0.lock().unwrap().len(), 4);
    }
}
