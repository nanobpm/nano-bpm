//! Peer uplink: a node acting as a falcon **client** to its cluster
//! peers.
//!
//! Stage 1 of the distributed-scaling design (`docs/distributed-scaling-design.md`)
//! makes every node a gateway: a client connects to any one node, which forwards
//! operations it does not own to the node that does. The forwarding transport is
//! the existing falcon WebSocket protocol — a gateway opens a
//! [`PeerLink`] to each peer and drives that peer's engine over the same frames
//! (`CreateInstance`, `CompleteJob`, …) a normal client would send, so no new
//! node-to-node protocol or serialization is introduced.
//!
//! This module provides the transport only: a connection to one peer plus a
//! correlated request/response over it ([`PeerLink::request`]). Routing the
//! right operations to the right peer (create-forward, by-key forward, deploy
//! broadcast, job aggregation) is layered on top in the forwarding seam.
//!
//! Scope of this increment: unary request/response (`CommandResult`-answered
//! frames). Job-push subscription aggregation (`Subscribe`/`Job`) and async
//! `InstanceCompleted` await routing build on the same link later.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures_util::SinkExt;
use futures_util::stream::StreamExt;
use nano_falcon_protocol::{ClientFrame, ProjectedThrough, ReadKind, ServerFrame, UserTaskOp};
use serde_json::Value;
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::Message;

use crate::cluster::Topology;

/// Default ceiling on how long a forwarded request waits for its peer's
/// `CommandResult` before giving up. Overridable via `NANOBPMN_PEER_TIMEOUT_MS`.
const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 30_000;

/// Default per-dial connect deadline. A peer that is process-killed answers with
/// a fast RST, but a host-down / black-holed peer (firewall drop, dead host)
/// leaves `connect_async` hanging at the OS TCP timeout (~75s). Bounding the
/// connect keeps a probe dial to a dead peer cheap. Override via
/// `NANOBPMN_PEER_CONNECT_TIMEOUT_MS`.
const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 2_000;

/// Default circuit-breaker cooldown. Once a peer's dial fails, `link()` fast-fails
/// to it (without redialing) for this window, allowing only a single probe dial
/// per cooldown to detect recovery. This collapses the redial storm a dead node
/// otherwise induces — every survivor-led partition retries AppendEntries to the
/// dead learner ~2×/s, and without the breaker each retry redials, inflating
/// peer-link acquisition cluster-wide. Override via
/// `NANOBPMN_PEER_BREAKER_COOLDOWN_MS`.
const DEFAULT_BREAKER_COOLDOWN_MS: u64 = 500;

/// A failure forwarding a request to a peer.
#[derive(Debug)]
pub enum PeerError {
    /// The WebSocket to the peer could not be established.
    Connect(String),
    /// A LOCAL setup failure before any peer was contacted (#3590): an
    /// invalid outbound header (cluster secret, API token), an underivable
    /// peer URL or address, or an unloadable cluster TLS client config. It
    /// says nothing about the peer's liveness, so a fail-closed liveness
    /// probe must not read it as "unreachable".
    Local(String),
    /// The peer ANSWERED the handshake but the link was refused: an HTTP
    /// rejection (cluster secret, upgrade boundary), or a partition-count,
    /// version, required-feature or observer-set mismatch (#3590). Unlike
    /// [`PeerError::Connect`], the peer is alive.
    Refused(String),
    /// The link closed (peer down, network drop) before the response arrived.
    Closed,
    /// No response within the request timeout.
    Timeout,
    /// The request was never handed to the link: the lane was already down,
    /// or outbound-queue admission failed or timed out. The owner cannot have
    /// seen it, so the outcome is known (not applied) and a retry is safe
    /// (#2093 review).
    NotSent,
}

impl std::fmt::Display for PeerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PeerError::Connect(e) => write!(f, "peer connect failed: {e}"),
            PeerError::Local(e) => write!(f, "peer link setup failed locally: {e}"),
            PeerError::Refused(e) => write!(f, "peer refused the link: {e}"),
            PeerError::Closed => write!(f, "peer link closed before response"),
            PeerError::Timeout => write!(f, "peer request timed out"),
            PeerError::NotSent => {
                write!(f, "peer request not sent (lane down or queue unavailable)")
            }
        }
    }
}

impl std::error::Error for PeerError {}

impl PeerError {
    /// Whether a client may safely retry the request that failed with this
    /// error (#1931). Every variant is a **transport** failure: the forwarding
    /// node could not reach the owner, or did not hear back in time. None of
    /// them is a semantic rejection by the owner (those arrive as an `Ok`
    /// [`PeerResult`] carrying the owner's 4xx), so all are transient —
    /// Zeebe/C8 parity: a gateway→broker timeout surfaces as gRPC
    /// `DEADLINE_EXCEEDED` / `UNAVAILABLE`, which clients retry. Exhaustive on
    /// purpose: a new variant must make an explicit retryability decision.
    pub fn is_retryable(&self) -> bool {
        match self {
            PeerError::Connect(_)
            | PeerError::Local(_)
            | PeerError::Refused(_)
            | PeerError::Closed
            | PeerError::Timeout
            | PeerError::NotSent => true,
        }
    }

    /// The HTTP status a gateway surfaces for this peer-forward failure: the
    /// single canonical mapping every forwarding path derives from (#1931).
    /// Retryable transport failures map to 503 Service Unavailable (the
    /// backpressure / leader-race status every SDK retries); never a 5xx that
    /// clients treat as non-retryable (500/502).
    pub fn http_status(&self) -> u16 {
        if self.is_retryable() { 503 } else { 500 }
    }

    /// Whether the request may already have reached (and been applied by) the
    /// owner: a link that closed or timed out **after** the send leaves the
    /// outcome unknown, while a connect failure or a request that never
    /// entered the outbound queue ([`PeerError::NotSent`]) is definitely
    /// pre-send. Exhaustive on purpose.
    pub fn outcome_unknown(&self) -> bool {
        match self {
            PeerError::Connect(_)
            | PeerError::Local(_)
            | PeerError::Refused(_)
            | PeerError::NotSent => false,
            PeerError::Closed | PeerError::Timeout => true,
        }
    }

    /// Whether the failure proves the peer is ALIVE: it answered the
    /// handshake and refused the link (#3590). Exhaustive on purpose: a
    /// liveness probe that must fail closed (a manual observer promotion)
    /// treats only a definite non-answer as unreachable.
    pub fn peer_answered(&self) -> bool {
        match self {
            PeerError::Refused(_) => true,
            PeerError::Connect(_)
            | PeerError::Local(_)
            | PeerError::Closed
            | PeerError::Timeout
            | PeerError::NotSent => false,
        }
    }

    /// Whether the failure PROVES the peer did not answer (#3590): a
    /// transport non-answer. Neither a peer that answered
    /// ([`PeerError::Refused`]) nor a local setup failure that never dialled
    /// ([`PeerError::Local`]) proves it; a fail-closed liveness probe (the
    /// manual observer promotion) counts a voter as lost only on this.
    /// Exhaustive on purpose.
    pub fn proves_unreachable(&self) -> bool {
        match self {
            PeerError::Connect(_) | PeerError::Closed | PeerError::Timeout | PeerError::NotSent => {
                true
            }
            PeerError::Refused(_) | PeerError::Local(_) => false,
        }
    }

    /// The HTTP status for a failed forwarded **command** whose retry is not
    /// idempotent (job complete / fail / throwError, #2093). A pre-send
    /// failure was not applied, so it is the retryable 503. A post-send
    /// failure (timeout, link dropped) has an unknown outcome — the owner may
    /// have applied it — so it is 504 Gateway Timeout, Zeebe's mapping of a
    /// gateway→broker `DEADLINE_EXCEEDED`. A 503 there makes HTTP clients
    /// auto-retry an applied completion and record a spurious 404.
    pub fn command_http_status(&self) -> u16 {
        if self.outcome_unknown() {
            504
        } else {
            self.http_status()
        }
    }

    /// The HTTP status for a failed **non-idempotent write** (e.g. an
    /// instance create): retrying an unknown-outcome write is only safe when
    /// the owner deduplicates it (`deduplicated`, e.g. a `businessId`).
    /// Otherwise an unknown outcome is surfaced as a non-retryable 500 so a
    /// client retry cannot mint a duplicate (#1931 review).
    pub fn write_http_status(&self, deduplicated: bool) -> u16 {
        if self.outcome_unknown() && !deduplicated {
            500
        } else {
            self.http_status()
        }
    }
}

/// Maps a failed WebSocket handshake to [`PeerError::Connect`], keeping the
/// peer's HTTP rejection **body** in the message. A gateway that enforces the
/// cluster secret or a determinism upgrade boundary (#1702) refuses the join
/// with HTTP 409 whose body names both versions, the boundary, and the
/// quiesce/upgrade procedure — the only instructions the joining node's
/// operator gets. `tungstenite::Error`'s `Display` keeps the status but drops
/// that body, so a refused join would surface as a bare `409 Conflict` with no
/// way to tell a secret mismatch from an upgrade boundary.
fn connect_error(e: tokio_tungstenite::tungstenite::Error) -> PeerError {
    use tokio_tungstenite::tungstenite::Error;
    match e {
        Error::Http(resp) => {
            let status = resp.status();
            let body = resp
                .body()
                .as_deref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            // The peer answered (with an HTTP rejection): it is alive.
            if body.is_empty() {
                PeerError::Refused(format!("HTTP error: {status}"))
            } else {
                PeerError::Refused(format!("HTTP error: {status}: {body}"))
            }
        }
        // A TLS handshake rejection (#3590 review): the peer accepted the
        // TCP connection and answered the handshake, so it is ALIVE even
        // though the link is refused (e.g. a CA mismatch). Counting it as
        // unreachable would let an observer promote beside a live quorum.
        Error::Tls(e) => PeerError::Refused(format!("TLS handshake rejected: {e}")),
        Error::Io(io) if is_tls_rejection(&io) => {
            PeerError::Refused(format!("TLS handshake rejected: {io}"))
        }
        other => PeerError::Connect(other.to_string()),
    }
}

/// Whether an I/O error carries a rustls protocol/certificate error, i.e. the
/// peer answered the TLS handshake (tokio-rustls surfaces those as `Io`).
fn is_tls_rejection(io: &std::io::Error) -> bool {
    io.get_ref()
        .is_some_and(|inner| inner.is::<nano_server_net::cluster_tls::rustls::Error>())
}

/// A peer's answer to a forwarded unary command — the `status`/`body` of its
/// `CommandResult` frame, mapped straight back to the originating client.
#[derive(Debug, Clone)]
pub struct PeerResult {
    pub status: u16,
    pub body: Option<Value>,
}

/// A fresh id for one sliced install transfer (#3166). The high 32 bits
/// are a per-process session nonce (wall clock and pid, fixed once at first
/// use), the low 32 bits a monotonic counter, so two ids minted by one
/// process never collide (until 2^32 transfers) and a restarted sender's ids
/// do not continue a stale reassembly on the receiver.
fn next_install_transfer_id() -> u64 {
    static SESSION: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let session = *SESSION.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or_default();
        (nanos ^ (u64::from(std::process::id()) << 20)) & 0xFFFF_FFFF
    });
    let count = NEXT.fetch_add(1, Ordering::Relaxed) & 0xFFFF_FFFF;
    (session << 32) | count
}

/// Outstanding forwarded requests awaiting a `CommandResult`, keyed by `corr`.
type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<PeerResult>>>>;

/// Encodes a request frame exactly as it goes on the wire: with the markers
/// of the task sending it. The ONE encoder every request uses
/// ([`PeerLink::request_on`]) and every outbound size check measures
/// ([`encode_within`]), so a size preflight can never compare a
/// frame other than the one that is sent against the receiver's cap (#4575).
fn encode_outbound(frame: &ClientFrame) -> String {
    // #2700: a forwarded command carries its ORIGINAL caller, never this
    // node's identity. Every forward funnels through here, so the caller
    // of the task forwarding it rides on every request frame.
    let caller = crate::caller::current();
    // #4092: a trusted operator action keeps its strict-mode exemption
    // on the owner it is forwarded to.
    let operator = crate::caller::is_operator_origin();
    // #4043: the task-local client mark does not cross the connection, so
    // internal work says so on the frame and the owner never sheds it.
    let internal = !nano_server_storage::caller_scope::is_client_command();
    // #4575: only an explicit continuation of an already-accepted request is
    // exempt from strict enforcement on the owner. Unscoped work is sent
    // without this mark, so a client path that lost its scope is held there
    // like any client command.
    let continuation = nano_server_storage::caller_scope::is_continuation();
    #[allow(
        clippy::expect_used,
        reason = "ClientFrame and CallerClaims are derived-Serialize wire types with no fallible fields; serialization cannot fail"
    )]
    nano_falcon_protocol::encode_forwarded_work(
        frame,
        caller.as_ref(),
        operator,
        internal,
        continuation,
    )
    .expect("ClientFrame serializes")
}

/// [`encode_outbound`] for a receiver that takes at most `cap` bytes: the
/// exact text to send, or its length when it does not fit. The ONE size check
/// for outbound frames, so whatever marks a frame carries are measured (#4575).
fn encode_within(frame: &ClientFrame, cap: usize) -> Result<String, usize> {
    let txt = encode_outbound(frame);
    if txt.len() <= cap {
        Ok(txt)
    } else {
        Err(txt.len())
    }
}

/// Removes one outstanding correlation from its [`Pending`] table on drop, making
/// [`PeerLink::request_on`] cancellation-safe (#1582). Removing an entry the
/// reader already resolved is a harmless no-op (correlation ids are unique).
struct PendingEntryGuard {
    pending: Pending,
    corr: u64,
}

impl Drop for PendingEntryGuard {
    fn drop(&mut self) {
        // Fast path: the table lock is almost always free.
        if let Ok(mut map) = self.pending.try_lock() {
            map.remove(&self.corr);
            return;
        }
        // Contended (the reader is resolving another frame): finish the removal
        // asynchronously rather than blocking inside `drop`.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let pending = self.pending.clone();
            let corr = self.corr;
            handle.spawn(async move {
                pending.lock().await.remove(&corr);
            });
        }
    }
}

/// Aborts the held task handles on drop unless [`disarm`](Self::disarm)ed.
/// Used by [`PeerLink::connect`] so a partially-dialed link (first socket up,
/// second failed or cancelled) never leaks the first socket's tasks (#1582).
struct AbortOnDrop(Option<Vec<tokio::task::AbortHandle>>);

impl AbortOnDrop {
    fn disarm(mut self) -> Vec<tokio::task::AbortHandle> {
        self.0.take().unwrap_or_default()
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for h in self.0.take().unwrap_or_default() {
            h.abort();
        }
    }
}

/// A live falcon connection to one peer node.
///
/// Cheap to clone (shares the underlying socket writer and correlation table).
/// Allocates its own `corr` space, independent of the peer's other clients.
#[derive(Clone)]
pub struct PeerLink {
    /// App-forwarding lane (forwarded creates, jobs, queries, user-task ops).
    out_app: mpsc::Sender<Message>,
    pending_app: Pending,
    /// Dedicated Raft lane: AppendEntries / Vote / InstallSnapshot ride their own
    /// socket so a backlog of forwarded app commands can never delay a
    /// replication RPC past its election deadline (head-of-line isolation).
    out_raft: mpsc::Sender<Message>,
    pending_raft: Pending,
    next_corr: Arc<AtomicU64>,
    /// Per-lane health (#1582): the app and Raft sockets fail independently, so
    /// an app-reader EOF (or an app-lane retirement) must never mark the
    /// healthy Raft lane down, and vice versa.
    app_connected: Arc<AtomicBool>,
    raft_connected: Arc<AtomicBool>,
    /// Abort handles for the APP lane's writer/reader tasks only, so a link
    /// retired after a stalled app request can tear down that lane without
    /// touching the independent Raft socket (#1582). The Raft lane is never
    /// aborted here: it self-terminates when the last sender clone drops.
    app_tasks: Arc<std::sync::Mutex<Vec<tokio::task::AbortHandle>>>,
    /// The replicated-command features the peer advertised on the `/cluster`
    /// handshake (#1661, [`nano_falcon_protocol::cluster_join`]). Empty for a
    /// pre-#1661 peer, which never advertises any.
    remote_features: Arc<Vec<String>>,
}

/// Body of the synthetic reply delivered to a waiter whose lane closed (or was
/// retired) before the peer answered. The request MAY have been applied by the
/// peer, so the outcome is ambiguous — see [`is_link_closed_result`].
pub const LINK_CLOSED_BODY: &str = "peer link closed";

fn link_closed_result() -> PeerResult {
    PeerResult {
        status: 502,
        body: Some(Value::String(LINK_CLOSED_BODY.into())),
    }
}

/// Whether `r` is the synthetic link-closed reply: the request was sent but
/// the connection died (or was retired) before an answer arrived, so the peer
/// may or may not have applied it. Non-idempotent callers must NOT blindly
/// retry such an outcome (#1582).
pub fn is_link_closed_result(r: &PeerResult) -> bool {
    r.status == 502 && matches!(&r.body, Some(Value::String(s)) if s == LINK_CLOSED_BODY)
}

/// The single choke point every awaited peer reply passes through (#1931):
/// the synthetic link-closed reply (lane closed / retired mid-request) is a
/// TRANSPORT failure, so it surfaces as `Err(PeerError::Closed)` — mapped by
/// [`PeerError::http_status`] to a retryable 503 — never as an `Ok` 502 that
/// forwarders would relay as a non-retryable 500/502. Non-idempotent callers
/// still treat any `Err` after send as an ambiguous outcome (#1582).
fn classify_reply(r: PeerResult) -> Result<PeerResult, PeerError> {
    if is_link_closed_result(&r) {
        Err(PeerError::Closed)
    } else {
        Ok(r)
    }
}

impl PeerLink {
    /// Retires the APP lane only: aborts the app socket's writer and reader
    /// tasks (dropping queued app frames and closing that socket) and fails
    /// every pending app waiter with a 502. The Raft lane, its pending
    /// requests and the shared `connected` flag are left untouched: an app
    /// request timing out behind a slow handler says nothing about the health
    /// of the separate replication socket, so it must never disrupt in-flight
    /// Raft RPCs (#1582). Idempotent.
    pub async fn retire_app_lane(&self) {
        let handles: Vec<_> = self
            .app_tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        for h in handles {
            h.abort();
        }
        self.app_connected.store(false, Ordering::Relaxed);
        let mut map = self.pending_app.lock().await;
        for (_, tx) in map.drain() {
            let _ = tx.send(link_closed_result());
        }
    }

    /// Whether `self` and `other` are clones of the same underlying connection.
    pub fn same_connection(&self, other: &PeerLink) -> bool {
        Arc::ptr_eq(&self.raft_connected, &other.raft_connected)
    }

    /// Opens a falcon client connection to `base_url` (a peer's HTTP base
    /// URL, e.g. `http://10.0.0.2:8080`). The reader/writer tasks run until the
    /// socket closes, at which point the link is marked disconnected and every
    /// outstanding request fails with [`PeerError::Closed`].
    pub async fn connect(base_url: &str) -> Result<Self, PeerError> {
        Self::connect_as(base_url, None).await
    }

    /// [`connect`](Self::connect), presenting this node's cluster-wide partition
    /// count on the join handshake (#1661): both sides refuse a link whose
    /// `NANOBPMN_PARTITIONS` differs. `None` skips the check (tests / tools
    /// dialing without a topology).
    pub async fn connect_as(
        base_url: &str,
        num_partitions: Option<u64>,
    ) -> Result<Self, PeerError> {
        Self::connect_requiring(base_url, num_partitions, &[]).await
    }

    /// [`connect_as`](Self::connect_as), additionally refusing the link (on
    /// BOTH lanes) unless the peer's handshake response advertises every
    /// replicated-command feature in `required_features` (#1661): once this
    /// node's replicated state depends on a feature, it must not open an
    /// outbound link to a member restarted on an older binary that could not
    /// decode the entries Raft would then send it.
    pub async fn connect_requiring(
        base_url: &str,
        num_partitions: Option<u64>,
        required_features: &[&'static str],
    ) -> Result<Self, PeerError> {
        Self::connect_member(base_url, num_partitions, None, required_features).await
    }

    /// [`connect_requiring`](Self::connect_requiring), additionally presenting
    /// this node's canonical observer set (ADR 0072) so both sides refuse a
    /// link whose `NANOBPMN_OBSERVERS` differs. `None` skips the check.
    pub async fn connect_member(
        base_url: &str,
        num_partitions: Option<u64>,
        observers: Option<&str>,
        required_features: &[&'static str],
    ) -> Result<Self, PeerError> {
        let transport = nano_server_net::cluster_tls::ClusterTls::effective();
        // The internal listener is TLS exactly when cluster TLS is enabled.
        let tls = transport.is_enabled();
        let linked =
            Self::connect_over(base_url, tls, num_partitions, observers, required_features).await;
        match linked {
            // Enabled but not enforced (#3045): TLS first, then plaintext for
            // a peer that has not enabled cluster TLS yet (rolling rollout).
            Err(e) if tls && transport.accepts_plaintext_peers() => {
                tracing::warn!(
                    peer = %nano_server_runtime::secret_env::redact_value(base_url),
                    "cluster TLS not enforced: TLS link failed ({e}); falling back to a PLAINTEXT peer link"
                );
                let fallback = Self::connect_over(
                    base_url,
                    false,
                    num_partitions,
                    observers,
                    required_features,
                )
                .await;
                Self::keep_answered(e, fallback)
            }
            other => other,
        }
    }

    /// One link attempt over TLS (`tls`) or plaintext.
    async fn connect_over(
        base_url: &str,
        tls: bool,
        num_partitions: Option<u64>,
        observers: Option<&str>,
        required_features: &[&'static str],
    ) -> Result<Self, PeerError> {
        let app_connected = Arc::new(AtomicBool::new(true));
        let raft_connected = Arc::new(AtomicBool::new(true));
        let pending_app: Pending = Arc::new(Mutex::new(HashMap::new()));
        let pending_raft: Pending = Arc::new(Mutex::new(HashMap::new()));
        // Present the shared cluster secret (ADR 0039) on the intra-cluster
        // handshake so the peer's authenticated `/cluster` channel admits us.
        let secret = nano_falcon_protocol::cluster_secret_from_env();
        // App-forwarding traffic and Raft RPCs ride separate sockets so a backlog
        // of forwarded creates/jobs can never delay an AppendEntries/Vote past its
        // election deadline (head-of-line isolation for the replication transport).
        let (out_app, app_tasks, remote_features) = Self::dial(
            &ws_url(base_url, tls)?,
            pending_app.clone(),
            app_connected.clone(),
            secret.as_deref(),
            num_partitions,
            observers,
            required_features,
        )
        .await?;
        // Until ownership transfers to the returned `PeerLink`, the app lane's
        // tasks are held by an abort-on-drop guard: if the Raft dial below fails
        // or this future is cancelled (e.g. by a forwarding deadline), the
        // already-spawned app socket tasks are aborted instead of leaking.
        let app_guard = AbortOnDrop(Some(app_tasks.to_vec()));
        // Raft-lane abort handles are deliberately dropped (not tracked): the
        // lane is never torn down by an app-lane retirement (#1582).
        let (out_raft, _raft_tasks, _) = Self::dial(
            &raft_ws_url(base_url, tls)?,
            pending_raft.clone(),
            raft_connected.clone(),
            secret.as_deref(),
            num_partitions,
            observers,
            required_features,
        )
        .await
        .map_err(Self::after_app_handshake)?;

        Ok(Self {
            out_app,
            pending_app,
            out_raft,
            pending_raft,
            next_corr: Arc::new(AtomicU64::new(1)),
            app_connected,
            raft_connected,
            app_tasks: Arc::new(std::sync::Mutex::new(app_guard.disarm())),
            remote_features: Arc::new(remote_features),
        })
    }

    /// Classifies a Raft-lane dial failure that follows a SUCCESSFUL app-lane
    /// handshake (#3590): the peer already answered, so a later transport
    /// failure must not erase that proof of liveness. A liveness probe (the
    /// manual observer promotion) would otherwise read a live voter as lost.
    fn after_app_handshake(e: PeerError) -> PeerError {
        match e {
            PeerError::Connect(m) => {
                PeerError::Refused(format!("app handshake answered, raft lane failed: {m}"))
            }
            other => other,
        }
    }

    /// Keeps the TLS attempt's proof that the peer answered when the
    /// plaintext fallback then fails without an answer (#3590).
    fn keep_answered(
        first: PeerError,
        fallback: Result<Self, PeerError>,
    ) -> Result<Self, PeerError> {
        match fallback {
            Err(e) if first.peer_answered() && !e.peer_answered() => Err(first),
            other => other,
        }
    }

    /// Whether the peer advertised replicated-command `feature` on its
    /// handshake (#1661). A leader emits a new command variant only once every
    /// member supports it.
    pub fn supports(&self, feature: &str) -> bool {
        self.remote_features.iter().any(|f| f == feature)
    }

    /// Opens one falcon socket to `ws_url`, spawning its writer and reader
    /// tasks. Returns the outbound sender; the reader resolves peer responses into
    /// `pending` and flips `connected` to false (failing every waiter) when the
    /// socket drops.
    async fn dial(
        ws_url: &str,
        pending: Pending,
        connected: Arc<AtomicBool>,
        secret: Option<&str>,
        num_partitions: Option<u64>,
        observers: Option<&str>,
        required_features: &[&'static str],
    ) -> Result<
        (
            mpsc::Sender<Message>,
            [tokio::task::AbortHandle; 2],
            Vec<String>,
        ),
        PeerError,
    > {
        use nano_falcon_protocol::cluster_join;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut request = ws_url
            .into_client_request()
            .map_err(|e| PeerError::Local(e.to_string()))?;
        if let Some(secret) = secret {
            let value = tokio_tungstenite::tungstenite::http::HeaderValue::from_str(secret)
                .map_err(|e| PeerError::Local(format!("invalid cluster secret: {e}")))?;
            request.headers_mut().insert(
                tokio_tungstenite::tungstenite::http::HeaderName::from_static(
                    nano_falcon_protocol::CLUSTER_SECRET_HEADER,
                ),
                value,
            );
        }
        // A peer exposed beyond loopback admits only the shared bearer token
        // or the cluster secret (issue #2299); present the token when set.
        if let Some(authz) = nano_server_net::remote_auth::outbound_authorization() {
            let value = tokio_tungstenite::tungstenite::http::HeaderValue::from_str(&authz)
                .map_err(|_| PeerError::Local("invalid NANOBPM_API_TOKEN value".to_string()))?;
            request.headers_mut().insert(
                tokio_tungstenite::tungstenite::http::header::AUTHORIZATION,
                value,
            );
        }
        // Join handshake (#1661): advertise our replicated-command features,
        // our release version (#1702), and (when known) our partition count,
        // so the peer can refuse a mismatch.
        {
            use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
            let headers = request.headers_mut();
            if let Ok(value) = HeaderValue::from_str(&cluster_join::local_features_header()) {
                headers.insert(
                    HeaderName::from_static(cluster_join::CLUSTER_FEATURES_HEADER),
                    value,
                );
            }
            if let Ok(value) = HeaderValue::from_str(&cluster_join::local_version_header()) {
                headers.insert(
                    HeaderName::from_static(cluster_join::CLUSTER_VERSION_HEADER),
                    value,
                );
            }
            if let Some(n) = num_partitions {
                headers.insert(
                    HeaderName::from_static(cluster_join::CLUSTER_PARTITIONS_HEADER),
                    HeaderValue::from(n),
                );
            }
            if let Some(o) = observers
                && let Ok(value) = HeaderValue::from_str(o)
            {
                headers.insert(
                    HeaderName::from_static(cluster_join::CLUSTER_OBSERVERS_HEADER),
                    value,
                );
            }
        }
        let (ws, resp) = match tokio::time::timeout(
            connect_timeout(),
            connect_cluster_ws(request, cluster_tls_connector(ws_url)?),
        )
        .await
        {
            Ok(res) => res.map_err(connect_error)?,
            Err(_) => {
                return Err(PeerError::Connect(format!(
                    "connect timed out after {:?}",
                    connect_timeout()
                )));
            }
        };
        // The peer answers with its own partition count + features + version:
        // refuse the link from this side too when the counts differ, when the
        // peer lacks a feature this node's replicated state requires (#1661),
        // or when the two versions straddle a determinism upgrade boundary
        // (#1702).
        let header = |name: &str| {
            resp.headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        let features_header = header(cluster_join::CLUSTER_FEATURES_HEADER);
        let remote_features = cluster_join::parse_features(features_header.as_deref());
        cluster_join::check_join(
            num_partitions.unwrap_or_default(),
            num_partitions
                .and(header(cluster_join::CLUSTER_PARTITIONS_HEADER))
                .as_deref(),
            features_header.as_deref(),
            required_features,
            &cluster_join::local_version_header(),
            header(cluster_join::CLUSTER_VERSION_HEADER).as_deref(),
        )
        .map_err(|e| PeerError::Refused(e.to_string()))?;
        // ADR 0072: refuse a peer whose observer set differs (only when it is
        // topology-aware, i.e. answered with its partition count).
        if let Some(local) = observers
            && header(cluster_join::CLUSTER_PARTITIONS_HEADER).is_some()
        {
            cluster_join::check_observers(
                local,
                header(cluster_join::CLUSTER_OBSERVERS_HEADER).as_deref(),
            )
            .map_err(|e| PeerError::Refused(e.to_string()))?;
        }
        // Disable Nagle on the peer socket: the Falcon protocol carries small,
        // latency-sensitive request/response frames (notably Raft AppendEntries),
        // and Nagle + delayed-ACK adds ~40ms per round-trip, collapsing Raft
        // commit throughput. The raft/app RPCs are explicitly framed, so there is
        // no benefit to coalescing them at the TCP layer.
        if let tokio_tungstenite::MaybeTlsStream::Plain(tcp) = ws.get_ref() {
            let _ = tcp.set_nodelay(true);
        }
        let (mut sink, mut stream) = ws.split();

        let (out, mut out_rx) = mpsc::channel::<Message>(1024);

        // Writer: serialize outbound frames onto the socket in submission order.
        let writer = tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                if sink.send(msg).await.is_err() {
                    break;
                }
            }
            let _ = sink.close().await;
        });

        // Reader: decode peer frames and resolve the matching pending request.
        let reader_pending = pending.clone();
        let reader_connected = connected.clone();
        let reader = tokio::spawn(async move {
            // Sliced committed replies in flight on this link (#3690).
            let mut slices = reply_reassembly();
            while let Some(frame) = stream.next().await {
                match frame {
                    Ok(Message::Text(txt)) => {
                        if let Ok(sf) = serde_json::from_str::<ServerFrame>(&txt) {
                            route_server_frame(sf, &reader_pending, &mut slices).await;
                        }
                    }
                    Ok(Message::Binary(bin)) => {
                        if let Ok(sf) = serde_json::from_slice::<ServerFrame>(&bin) {
                            route_server_frame(sf, &reader_pending, &mut slices).await;
                        }
                    }
                    Ok(Message::Close(_)) | Err(_) => break,
                    // The answer to `ping`, which carries its `corr`.
                    Ok(Message::Pong(payload)) => {
                        if let Ok(corr) = <[u8; 8]>::try_from(payload.as_ref())
                            && let Some(tx) = reader_pending
                                .lock()
                                .await
                                .remove(&u64::from_be_bytes(corr))
                        {
                            let _ = tx.send(PeerResult {
                                status: 200,
                                body: None,
                            });
                        }
                    }
                    // Ping/frame: tungstenite answers pings itself.
                    Ok(_) => {}
                }
            }
            // Link is down: fail every waiter so callers don't hang.
            reader_connected.store(false, Ordering::Relaxed);
            let mut map = reader_pending.lock().await;
            for (_, tx) in map.drain() {
                let _ = tx.send(link_closed_result());
            }
        });

        Ok((
            out,
            [writer.abort_handle(), reader.abort_handle()],
            remote_features,
        ))
    }

    /// Whether BOTH lanes are still up (the link is fully usable for app
    /// forwarding and replication).
    pub fn is_connected(&self) -> bool {
        self.app_connected.load(Ordering::Relaxed) && self.raft_connected.load(Ordering::Relaxed)
    }

    /// Whether the app-forwarding lane is still up.
    pub fn is_app_connected(&self) -> bool {
        self.app_connected.load(Ordering::Relaxed)
    }

    /// Whether the dedicated Raft lane is still up, independent of the app
    /// lane's health (#1582).
    pub fn is_raft_connected(&self) -> bool {
        self.raft_connected.load(Ordering::Relaxed)
    }

    /// Forwards a unary command and awaits the peer's `CommandResult`. `build`
    /// receives the freshly-allocated `corr` and must stamp it onto the frame so
    /// the response can be matched back. Fails if the link is down, the frame
    /// cannot be queued, or no response arrives within the request timeout.
    pub async fn request<F>(&self, build: F) -> Result<PeerResult, PeerError>
    where
        F: FnOnce(u64) -> ClientFrame,
    {
        self.request_on(
            &self.out_app,
            &self.pending_app,
            &self.app_connected,
            request_timeout(),
            build,
        )
        .await
    }

    /// Like [`request`](Self::request) but with an explicit per-call deadline,
    /// overriding the default 30s [`request_timeout`]. Used by the write-forward
    /// path so a create/job command routed to a momentarily-leaderless (e.g.
    /// just-failed) partition fails fast and is retried against the new leader,
    /// instead of pinning the caller for 30s.
    pub async fn request_within<F>(
        &self,
        timeout: Duration,
        build: F,
    ) -> Result<PeerResult, PeerError>
    where
        F: FnOnce(u64) -> ClientFrame,
    {
        self.request_on(
            &self.out_app,
            &self.pending_app,
            &self.app_connected,
            timeout,
            build,
        )
        .await
    }

    /// Sends `build(corr)` on the given lane and awaits the peer's matching
    /// `CommandResult`, giving up after `timeout`. Shared by the app-forwarding
    /// lane ([`request`]) and the dedicated Raft lane ([`raft_rpc`]); each lane
    /// carries its own socket and pending table, so neither can stall the other.
    ///
    /// The WHOLE request — outbound-queue admission included — is bounded by
    /// `timeout` (#1582): a stalled peer socket that fills the writer queue
    /// must not park the caller past its deadline (a bounded re-drive attempt
    /// would otherwise wait forever instead of failing fast and retrying).
    async fn request_on<F>(
        &self,
        out: &mpsc::Sender<Message>,
        pending: &Pending,
        lane_up: &AtomicBool,
        timeout: Duration,
        build: F,
    ) -> Result<PeerResult, PeerError>
    where
        F: FnOnce(u64) -> ClientFrame,
    {
        let corr = self.next_corr.fetch_add(1, Ordering::Relaxed);
        let txt = encode_outbound(&build(corr));
        self.send_encoded_on(out, pending, lane_up, timeout, corr, txt)
            .await
    }

    /// Sends an already [`encode_outbound`]-encoded request frame `txt`
    /// (whose correlation is `corr`) on the given lane and awaits its reply.
    /// The second half of [`request_on`](Self::request_on), shared with
    /// callers that must measure the exact outbound frame before sending it
    /// (`install_deployment_sized`), so the measured and the sent bytes are
    /// the same string.
    async fn send_encoded_on(
        &self,
        out: &mpsc::Sender<Message>,
        pending: &Pending,
        lane_up: &AtomicBool,
        timeout: Duration,
        corr: u64,
        txt: String,
    ) -> Result<PeerResult, PeerError> {
        // Admission is gated on THIS lane's health only (#1582).
        if !lane_up.load(Ordering::Relaxed) {
            return Err(PeerError::NotSent);
        }
        Self::await_reply(out, pending, corr, Message::Text(txt.into()), timeout).await
    }

    /// Queues `message` and awaits what the reader resolves `corr` with, all
    /// within `timeout`.
    async fn await_reply(
        out: &mpsc::Sender<Message>,
        pending: &Pending,
        corr: u64,
        message: Message,
        timeout: Duration,
    ) -> Result<PeerResult, PeerError> {
        let (tx, rx) = oneshot::channel();
        pending.lock().await.insert(corr, tx);
        // Cancellation safety (#1582): from here on, however this future ends —
        // a response, a link close, the deadline, or the caller DROPPING it
        // mid-await (an outer timeout, a cancelled task) — the guard removes the
        // correlation entry, so an abandoned request never lingers in the table.
        let _entry = PendingEntryGuard {
            pending: pending.clone(),
            corr,
        };

        // ONE absolute deadline covers queue admission AND the response: a
        // stalled socket whose writer queue never drains fails with `Timeout`,
        // and slow admission eats into (never extends) the response budget, so
        // an attempt never exceeds `timeout` in total. The guard above cleans
        // up the entry either way.
        let deadline = tokio::time::Instant::now() + timeout;
        let sent = match tokio::time::timeout_at(deadline, out.send(message)).await {
            Ok(sent) => sent,
            // Admission timed out: the frame never entered the queue.
            Err(_) => return Err(PeerError::NotSent),
        };
        if sent.is_err() {
            // The writer is gone: the frame was never queued.
            return Err(PeerError::NotSent);
        }

        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(result)) => classify_reply(result),
            Ok(Err(_)) => Err(PeerError::Closed),
            Err(_) => Err(PeerError::Timeout),
        }
    }

    /// Sends a fire-and-forget frame on the app lane without registering a pending
    /// correlation or awaiting a reply. Used by the best-effort lease digest
    /// broadcast: a partition leader pushes its current leases to a follower and
    /// never waits for an answer (loss/staleness is safe by construction). Returns
    /// `Err(Closed)` only if the link is down or the writer queue is full/closed.
    pub async fn send_oneway(&self, frame: ClientFrame) -> Result<(), PeerError> {
        if !self.is_app_connected() {
            return Err(PeerError::Closed);
        }
        #[allow(
            clippy::expect_used,
            reason = "ClientFrame is a derived-Serialize wire type with no fallible fields; serialization cannot fail"
        )]
        let txt = serde_json::to_string(&frame).expect("ClientFrame serializes");
        self.out_app
            .send(Message::Text(txt.into()))
            .await
            .map_err(|_| PeerError::Closed)
    }

    /// Nonblocking variant of [`send_oneway`](Self::send_oneway) for the
    /// best-effort digest broadcasts (#3620): enqueues the frame only when the
    /// app lane's writer queue has room, else drops it with `Err(Closed)`. A
    /// slow or stalled peer (e.g. an observer on a slow link) then costs the
    /// broadcasting leader's clock loop nothing — the next round resends.
    pub fn try_send_oneway(&self, frame: ClientFrame) -> Result<(), PeerError> {
        if !self.is_app_connected() {
            return Err(PeerError::Closed);
        }
        #[allow(
            clippy::expect_used,
            reason = "ClientFrame is a derived-Serialize wire type with no fallible fields; serialization cannot fail"
        )]
        let txt = serde_json::to_string(&frame).expect("ClientFrame serializes");
        self.out_app
            .try_send(Message::Text(txt.into()))
            .map_err(|_| PeerError::Closed)
    }

    /// Broadcasts a best-effort lease digest for `partition` to this follower.
    pub async fn send_lease_digest(
        &self,
        partition: u64,
        leases: Vec<(u64, u64)>,
        workers: Vec<(u64, String)>,
        activated_at: Vec<(u64, u64)>,
        sent_at: u64,
    ) -> Result<(), PeerError> {
        self.try_send_oneway(ClientFrame::LeaseDigest {
            partition,
            leases,
            sent_at,
            workers,
            activated_at,
        })
    }

    /// Fire-and-forget a best-effort retirement digest for `partition` to this
    /// follower: the instance keys the leader has completed + exporter-evicted, so
    /// the follower drops them from its replica engine. See
    /// [`ClientFrame::RetirementDigest`].
    pub async fn send_retirement_digest(
        &self,
        partition: u64,
        keys: Vec<u64>,
    ) -> Result<(), PeerError> {
        self.try_send_oneway(ClientFrame::RetirementDigest { partition, keys })
    }

    /// Fire-and-forget the retirement low-water mark to this peer (a follower
    /// replica), which drops the ended replica instances it covers. The
    /// loss-tolerant reconciliation backstop for the per-key retirement digest.
    /// See [`ClientFrame::RetirementWatermark`].
    pub async fn send_retirement_watermark(
        &self,
        partition: u64,
        low_water: u64,
        projected: Option<ProjectedThrough>,
    ) -> Result<(), PeerError> {
        self.try_send_oneway(ClientFrame::RetirementWatermark {
            partition,
            low_water,
            projected,
        })
    }

    /// Fire-and-forget a leader-durable promotion announcement to this peer (ADR
    /// 0003): this node has app-promoted itself leader of `partition` at `epoch`
    /// after the previous sole-voter leader was lost. See [`ClientFrame::Promote`].
    pub async fn send_promote(
        &self,
        partition: u64,
        epoch: u64,
        leader_node: u64,
        leader_addr: String,
    ) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::Promote {
            partition,
            epoch,
            leader_node,
            leader_addr,
        })
        .await
    }

    /// Request/response variant of [`send_promote`](Self::send_promote) (issue
    /// #228): tell this peer we promoted ourselves leader of `partition` at `epoch`
    /// and WAIT until it has adopted the epoch and rebuilt as our receiver before
    /// returning. The promoting leader gates its `add_learner` on this ack so it
    /// never ships the fresh lineage into the peer's still-live prior-epoch group
    /// (where two committed `idx-1` entries would collide). `Ok` iff the peer
    /// confirmed the step-down within `timeout`; on timeout/link failure the caller
    /// defers the learner add to the recovery tick's reconcile.
    ///
    /// `Ok(false)` when the peer answered but REFUSED the promotion (it holds
    /// a lineage that wins the fence, #3590): it did not step down, so the
    /// caller must not treat it as a receiver of the fresh lineage.
    pub async fn promote_sync(
        &self,
        partition: u64,
        epoch: u64,
        leader_node: u64,
        leader_addr: String,
        timeout: Duration,
    ) -> Result<bool, PeerError> {
        self.request_within(timeout, |corr| ClientFrame::PromoteSync {
            corr,
            partition,
            epoch,
            leader_node,
            leader_addr,
        })
        .await
        .map(|r| r.status == 200)
    }

    /// Fire-and-forget the runtime SLA-mode switch to this peer, so the cluster
    /// applies a single uniform admission policy. `mode` is the
    /// `SlaMode` (`nano-server-runtime` `backpressure`) string. See
    /// [`ClientFrame::SetSlaMode`].
    pub async fn send_sla_mode(&self, mode: String) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::SetSlaMode { mode }).await
    }

    /// Fire-and-forget this node's current create-load index to a peer (ADR 0014
    /// `balanced`), so the peer's weighted placement can steer creates toward
    /// nodes with headroom. See [`ClientFrame::PressureReport`].
    pub async fn send_pressure(&self, node: u32, load: i64) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::PressureReport { node, load })
            .await
    }

    /// Asks this peer to answer the awaited creates forwarded to it now, because
    /// this node shuts down (#5138). The caller checks that the link supports
    /// [`FEATURE_END_COMPLETION_WAITS`](nano_falcon_protocol::cluster_join::FEATURE_END_COMPLETION_WAITS).
    pub async fn end_completion_waits(&self) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::EndCompletionWaits).await
    }

    /// Fire-and-forget a promotion-epoch solicitation to this peer (leader-durable
    /// reclaim): ask it to re-announce the promotion epochs it currently leads so
    /// this node can reclaim its owned partitions at incumbent+1. See
    /// [`ClientFrame::SolicitPromotions`].
    pub async fn send_solicit_promotions(&self, from_node: u64) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::SolicitPromotions { from_node })
            .await
    }

    /// Fire-and-forget a leadership-hand-off request to this peer (the incumbent
    /// leader), asking it to hand `partition` back to `requester_node` via an
    /// openraft membership change. See [`ClientFrame::RequestHandoff`].
    pub async fn send_request_handoff(
        &self,
        partition: u64,
        requester_node: u64,
        requester_addr: String,
    ) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::RequestHandoff {
            partition,
            requester_node,
            requester_addr,
        })
        .await
    }

    /// Fire-and-forget a hand-off acknowledgement to the requesting owner (accept
    /// + our epoch, or decline). See [`ClientFrame::HandoffAck`].
    pub async fn send_handoff_ack(
        &self,
        partition: u64,
        incumbent_epoch: u64,
        accepted: bool,
        incumbent_node: u64,
    ) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::HandoffAck {
            partition,
            incumbent_epoch,
            accepted,
            incumbent_node: Some(incumbent_node),
        })
        .await
    }

    /// Fire-and-forget the owner's confirmation that it durably reserved the
    /// hand-off epoch. See [`ClientFrame::HandoffReserved`].
    pub async fn send_handoff_reserved(
        &self,
        partition: u64,
        epoch: u64,
        requester_node: u64,
    ) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::HandoffReserved {
            partition,
            epoch,
            requester_node,
        })
        .await
    }

    /// Fire-and-forget a hand-off completion to the requesting owner (it now leads
    /// `partition` at `epoch`). See [`ClientFrame::HandoffComplete`].
    pub async fn send_handoff_complete(
        &self,
        partition: u64,
        epoch: u64,
        new_leader: u64,
    ) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::HandoffComplete {
            partition,
            epoch,
            new_leader,
        })
        .await
    }

    /// Fire-and-forget a hand-off failure to the requesting owner. See
    /// [`ClientFrame::HandoffFailed`].
    pub async fn send_handoff_failed(
        &self,
        partition: u64,
        joint_suspected: bool,
        reason: String,
    ) -> Result<(), PeerError> {
        self.send_oneway(ClientFrame::HandoffFailed {
            partition,
            joint_suspected,
            reason,
        })
        .await
    }

    /// Forwards a `createProcessInstance` to this peer (it creates on one of its
    /// own partitions). `await_completion` is intentionally unsupported here —
    /// it resolves over an async `InstanceCompleted` frame, wired in a later
    /// increment.
    pub async fn create_instance(
        &self,
        process_definition_id: Option<String>,
        process_definition_key: Option<String>,
        variables: Option<serde_json::Map<String, Value>>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::CreateInstance {
            corr,
            process_definition_id,
            process_definition_key,
            variables,
            await_completion: Some(false),
            fetch_variables: None,
            request_timeout: None,
            rest: Default::default(),
        })
        .await
    }

    /// Forwards a `completeJob` to the peer that owns the job's partition.
    pub async fn complete_job(
        &self,
        job_key: String,
        lease_token: Option<String>,
        variables: Option<serde_json::Map<String, Value>>,
        adhoc_result: Option<nanobpmn_engine_core::AdHocJobResult>,
        task_result: Option<nanobpmn_engine_core::TaskListenerJobResult>,
        business_id: Option<String>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::CompleteJob {
            corr,
            job_key,
            lease_token,
            job_lease_token: None,
            variables,
            adhoc_result,
            task_result,
            business_id,
        })
        .await
    }

    /// Asks the peer to activate up to `max_jobs` of `job_type` on its OWN
    /// partitions for `worker` (job-stream aggregation). The peer leases the jobs
    /// under `timeout` and replies a `CommandResult` whose body is the JSON array
    /// of `ActivatedJobResult`.
    pub async fn activate_jobs(
        &self,
        job_type: String,
        worker: String,
        max_jobs: i64,
        timeout: u64,
        fetch_variable: Option<Vec<String>>,
        with_lease: bool,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::ActivateJobs {
            corr,
            job_type,
            worker,
            max_jobs,
            timeout: Some(timeout),
            fetch_variable,
            with_lease,
        })
        .await
    }

    /// Forwards a GET-by-key read to the peer that owns the key's partition
    /// (query forwarding). The peer answers from its local read model.
    pub async fn get_by_key(&self, kind: ReadKind, key: u64) -> Result<PeerResult, PeerError> {
        self.get_by_key_within(kind, key, fast_forward_timeout())
            .await
    }

    /// [`get_by_key`](Self::get_by_key) with an explicit deadline, for a read
    /// the peer may take longer to answer than a fast forward.
    pub async fn get_by_key_within(
        &self,
        kind: ReadKind,
        key: u64,
        timeout: Duration,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(timeout, |corr| ClientFrame::GetByKey { corr, kind, key })
            .await
    }

    /// Carries one Raft RPC (AppendEntries/Vote/InstallSnapshot, serialized to
    /// `rpc`) for `partition`'s replica group to this peer, which hosts a replica
    /// of that partition. Answered by a `CommandResult` whose body is the
    /// serialized `RaftRpcResponse`. This is the falcon binding of the
    /// per-partition Raft network (stage 3 leader routing).
    pub async fn raft_rpc(
        &self,
        partition: u64,
        rpc: String,
        zip: bool,
    ) -> Result<PeerResult, PeerError> {
        self.raft_rpc_within(partition, rpc, zip, None).await
    }

    /// [`raft_rpc`](Self::raft_rpc) with an explicit deadline replacing the
    /// default [`request_timeout`] (`None` keeps it). Snapshot chunks pass
    /// their size-scaled deadline so a long final install is not cut off at
    /// the fixed 30s budget; other Raft RPCs keep the default.
    pub async fn raft_rpc_within(
        &self,
        partition: u64,
        rpc: String,
        zip: bool,
        timeout: Option<Duration>,
    ) -> Result<PeerResult, PeerError> {
        self.request_on(
            &self.out_raft,
            &self.pending_raft,
            &self.raft_connected,
            timeout.unwrap_or_else(request_timeout),
            |corr| ClientFrame::Raft {
                corr,
                partition,
                rpc,
                zip,
            },
        )
        .await
    }

    /// Forwards a user-task by-key mutation to the peer that owns the task's
    /// partition. `payload` is the original REST request body.
    pub async fn forward_user_task(
        &self,
        op: UserTaskOp,
        user_task_key: String,
        payload: Option<Value>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::ForwardUserTask {
                corr,
                op,
                user_task_key,
                payload,
            }
        })
        .await
    }

    /// Forwards the external "activate ad-hoc activities" mutation (#614 gap 3)
    /// to the peer that owns the ad-hoc container's partition. `payload` is the
    /// original REST request body.
    pub async fn forward_ad_hoc_activation(
        &self,
        ad_hoc_instance_key: String,
        payload: Option<Value>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::ForwardAdHocActivation {
                corr,
                ad_hoc_instance_key,
                payload,
            }
        })
        .await
    }

    /// Forwards a client deploy to this peer (the deployment-partition owner),
    /// which processes it centrally and broadcasts it. Used when a gateway that
    /// does not own partition 0 receives a deploy.
    pub async fn deploy(
        &self,
        resources: Vec<(String, String)>,
        tenant_id: Option<String>,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::Deploy {
            corr,
            resources,
            tenant_id,
        })
        .await
    }

    /// Forwards a process-definition suspend/resume (#2179) to this peer (the
    /// deploy-partition owner), which applies it like a deployment and fans
    /// it out. A 200 reply carries the outcomes as a JSON array.
    pub async fn set_process_definition_suspension(
        &self,
        selection: nano_falcon_protocol::DefinitionSelection,
        suspended: bool,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::SetProcessDefinitionSuspension {
            corr,
            selection,
            suspended,
        })
        .await
    }

    /// Forwards a resource deletion (#1954) to this peer (the deploy-partition
    /// owner), which applies it like a deployment and fans it out. A 200 reply
    /// carries the deleted resource's kind. `operation_reference` is stamped
    /// on every record the deletion produces. It always asks for the owner's
    /// `deleteHistory` cleanup disposition (#3476): an upgraded owner then
    /// answers `{"kind", "historyCleanupDeferred"}`, an older one the bare kind.
    pub async fn delete_resource(
        &self,
        resource_key: u64,
        operation_reference: Option<i64>,
        delete_history: bool,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::DeleteResource {
            corr,
            resource_key,
            operation_reference,
            delete_history,
            history_disposition: true,
        })
        .await
    }

    /// Asks this peer for the keys of the instances of `process_definition_keys`
    /// its read model projects in the state a definition suspend
    /// (`suspended = false`: ACTIVE) or resume (`suspended = true`: SUSPENDED)
    /// changes (#2205). A 200 reply carries the keys as a JSON array.
    pub async fn list_definition_instances(
        &self,
        process_definition_keys: Vec<u64>,
        suspended: bool,
        terminating: bool,
        ended: bool,
        page: Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::ListDefinitionInstances {
            corr,
            process_definition_keys,
            suspended,
            terminating,
            ended,
            page,
        })
        .await
    }

    /// Asks this peer for the decision evaluation keys of
    /// `decision_requirements_key` its read model holds, live and archived,
    /// behind its Raft fence (#2478 review). A 200 reply carries the keys as a
    /// JSON array.
    pub async fn list_decision_requirements_evaluations(
        &self,
        decision_requirements_key: u64,
        page: Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::ListDecisionRequirementsEvaluations {
            corr,
            decision_requirements_key,
            page,
        })
        .await
    }

    /// Asks this peer for the decision evaluation keys whose decision
    /// instances match `filter` (a REST `DecisionInstanceFilter` as JSON) in
    /// its read model, live and archived, behind its Raft fence (#3206
    /// review). A 200 reply carries the keys as a JSON array.
    pub async fn list_decision_evaluations(
        &self,
        filter: serde_json::Value,
        page: Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::ListDecisionEvaluations { corr, filter, page })
            .await
    }

    /// Asks this peer for the instance facts its owned shards hold for
    /// `query` (#3282), behind its Raft fence. A 200 reply carries the facts
    /// as a JSON array, or — with a `page` request (#3411) — one
    /// byte-bounded `FactPage`.
    pub async fn collect_instance_facts(
        &self,
        query: serde_json::Value,
        page: Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::CollectInstanceFacts { corr, query, page })
            .await
    }

    /// Asks this peer for the usage-ledger totals of the partitions it owns
    /// over the inclusive `[start_time, end_time]` window (#3278). A 200 reply
    /// carries one page (`{"totals": …, "next": …}`): the first page
    /// (`assignee_after: None`) the counts, every page a byte-bounded slice of
    /// the assignees after `assignee_after`, and `next` the cursor of the
    /// following page (`None` on the last one). Continuations pass the
    /// `snapshot` id the first page's reply carried.
    pub async fn query_usage_metrics(
        &self,
        start_time: u64,
        end_time: u64,
        assignee_after: Option<(String, String)>,
        snapshot: Option<u64>,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::QueryUsageMetrics {
            corr,
            start_time,
            end_time,
            assignee_after,
            snapshot,
        })
        .await
    }

    /// Broadcasts an already-minted deployment's `ProcessDeployed` events to this
    /// peer so it durably installs the definition(s) on its owned partitions.
    /// `operation_reference` is the deploying request's `operationReference`
    /// (#1600), stamped on the peer's durable copies of the records.
    ///
    /// This is the ONLY install sender (#3166): there is deliberately no
    /// unsliced variant, so no caller can send an oversized frame the peer
    /// would reject. Any size is accepted: one `InstallDeployment` frame when it fits `cap`
    /// (the receiver's cluster WebSocket message cap), else the event
    /// vector's JSON in ordered `InstallDeploymentSlice` frames that the peer
    /// reassembles and installs atomically on the last one. A peer that does
    /// not advertise
    /// [`FEATURE_INSTALL_DEPLOYMENT_TRANSFER`](nano_falcon_protocol::cluster_join::FEATURE_INSTALL_DEPLOYMENT_TRANSFER)
    /// would reject the oversized frame, so it is answered here with a 413
    /// and nothing is sent. A non-2xx slice reply ends the transfer with that
    /// reply; the caller's retry starts a fresh transfer.
    ///
    /// `step_limit` bounds each frame's reply (one slice at a time), so the
    /// whole transfer's deadline scales with its size while a stalled peer
    /// still fails within one step; `None` uses the default request timeout.
    pub async fn install_deployment_sized(
        &self,
        events: Vec<nanobpmn_engine_core::Event>,
        operation_reference: Option<i64>,
        cap: usize,
        step_limit: Option<Duration>,
    ) -> Result<PeerResult, PeerError> {
        use nano_falcon_protocol::install_transfer::slice_json;
        let step = step_limit.unwrap_or_else(request_timeout);
        // #4575: the decision measures the frame AS SENT (caller, operator and
        // internal-work markers included), and that same string is sent.
        let corr = self.next_corr.fetch_add(1, Ordering::Relaxed);
        let whole = ClientFrame::InstallDeployment {
            corr,
            events,
            operation_reference,
        };
        let frame_len = match encode_within(&whole, cap) {
            Ok(txt) => {
                return self
                    .send_encoded_on(
                        &self.out_app,
                        &self.pending_app,
                        &self.app_connected,
                        step,
                        corr,
                        txt,
                    )
                    .await;
            }
            Err(frame_len) => frame_len,
        };
        let ClientFrame::InstallDeployment { events, .. } = whole else {
            return Err(PeerError::NotSent);
        };
        let too_large = |why: &str| PeerResult {
            status: 413,
            body: Some(Value::from(format!(
                "deployment install of {frame_len} bytes exceeds the {cap}-byte cluster frame \
                 cap and {why}"
            ))),
        };
        if !self.supports(nano_falcon_protocol::cluster_join::FEATURE_INSTALL_DEPLOYMENT_TRANSFER) {
            return Ok(too_large(
                "the peer lacks install-deployment-transfer-v1; upgrade every peer",
            ));
        }
        let Ok(json) = serde_json::to_string(&events) else {
            return Ok(too_large("does not serialize"));
        };
        // A slice's envelope is measured the same way: the widest slice frame
        // with no payload, markers included, so `envelope + payload <= cap`.
        let envelope = encode_outbound(&ClientFrame::InstallDeploymentSlice {
            corr: u64::MAX,
            transfer: u64::MAX,
            seq: u64::MAX,
            bytes: String::new(),
            last: false,
            operation_reference,
        })
        .len();
        let Some(slices) = slice_json(&json, cap.saturating_sub(envelope)) else {
            return Ok(too_large("the cap leaves no room for a slice"));
        };
        let transfer = next_install_transfer_id();
        let last_seq = slices.len().saturating_sub(1);
        let mut reply = PeerResult {
            status: 200,
            body: None,
        };
        for (seq, bytes) in slices.into_iter().enumerate() {
            let corr = self.next_corr.fetch_add(1, Ordering::Relaxed);
            let slice = ClientFrame::InstallDeploymentSlice {
                corr,
                transfer,
                seq: seq as u64,
                bytes: bytes.to_string(),
                last: seq == last_seq,
                operation_reference,
            };
            let Ok(txt) = encode_within(&slice, cap) else {
                return Ok(too_large("a slice frame exceeds the cap"));
            };
            reply = self
                .send_encoded_on(
                    &self.out_app,
                    &self.pending_app,
                    &self.app_connected,
                    step,
                    corr,
                    txt,
                )
                .await?;
            if !(200..300).contains(&reply.status) {
                return Ok(reply);
            }
        }
        Ok(reply)
    }

    /// Asks this peer, the leader of `partition`, to propose `events` into
    /// that partition's OWN Raft log as a `Command::InstallDeployment`
    /// (#2284). Answers 200 once the install is committed and applied there.
    /// Sent as the distinct, versioned `InstallDeploymentIntoPartition` frame,
    /// which a peer predating #2284 rejects rather than acknowledging as a
    /// legacy broadcast.
    pub async fn install_deployment_into_partition(
        &self,
        events: Vec<nanobpmn_engine_core::Event>,
        stage: nanobpmn_engine_core::InstallStage,
        fragment: Option<nanobpmn_engine_core::InstallFragment>,
        partition: u64,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::InstallDeploymentIntoPartition {
            corr,
            version: nano_falcon_protocol::install_into_partition_version_for(
                stage,
                fragment.as_ref(),
            ),
            partition,
            events,
            stage,
            fragment,
        })
        .await
    }

    /// Fans a published message out to this peer so it correlates against the
    /// subscriptions on its owned partitions. The peer answers with
    /// `{messageKey, correlatedInstanceKey}`. `only_partitions` scopes the apply
    /// to just those target partitions (the ones the fan-out has not yet
    /// delivered); `None` applies every locally led target partition (legacy
    /// behaviour for a peer predating the field). `operation_reference` is the
    /// publishing request's `operationReference` (#1600), stamped on every
    /// record the publish produces on the peer's partitions. `message_key` is
    /// the publication's already-minted key (#1434), reused by the peer.
    /// `time_to_live` / `message_id` are the publication's Zeebe buffering
    /// options (#1943); only send them to a peer that `supports`
    /// `message-buffering-v1` (an older peer ignores them).
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_message(
        &self,
        name: String,
        correlation_key: String,
        variables: Option<serde_json::Map<String, Value>>,
        business_id: Option<String>,
        only_partitions: Option<Vec<u64>>,
        operation_reference: Option<i64>,
        message_key: Option<u64>,
        time_to_live: Option<u64>,
        message_id: Option<String>,
        deadline: Option<u64>,
        synchronous_correlation: bool,
    ) -> Result<PeerResult, PeerError> {
        // #3454 rolling upgrade: a peer without correlation authorization
        // would authorize the correlation as a publication. Refuse pre-send
        // (definitely not applied; the partitions stay owed).
        if synchronous_correlation
            && !self.supports(nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_AUTHZ)
        {
            return Err(PeerError::NotSent);
        }
        self.request(|corr| ClientFrame::PublishMessage {
            corr,
            name,
            correlation_key,
            variables,
            business_id,
            only_partitions,
            operation_reference,
            message_key: message_key.map(|k| k.to_string()),
            time_to_live,
            message_id,
            deadline,
            synchronous_correlation,
        })
        .await
    }

    /// Fans a broadcast signal out to this peer (#2168) so it correlates the
    /// signal on `only_partitions` (the partitions it is expected to lead).
    /// The peer answers with `{signalKey, appliedPartitions}`. `signal_key` is
    /// the broadcast's already-minted key, reused by the peer.
    pub async fn broadcast_signal(
        &self,
        signal_name: String,
        variables: Option<serde_json::Map<String, Value>>,
        only_partitions: Vec<u64>,
        operation_reference: Option<i64>,
        signal_key: Option<u64>,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::BroadcastSignal {
            corr,
            signal_name,
            variables,
            only_partitions,
            operation_reference,
            signal_key: signal_key.map(|k| k.to_string()),
        })
        .await
    }

    /// Forwards a `failJob` to the peer that owns the job's partition.
    pub async fn fail_job(
        &self,
        job_key: String,
        lease_token: Option<String>,
        retries: i32,
        error_message: String,
        retry_back_off: i64,
        variables: Option<serde_json::Map<String, Value>>,
    ) -> Result<PeerResult, PeerError> {
        // #2614 rolling upgrade: an owner without failure-variable support
        // would ignore the field and acknowledge the failure without the
        // write. Refuse pre-send (retryable, definitely not applied).
        if variables.as_ref().is_some_and(|v| !v.is_empty())
            && !self.supports(nano_falcon_protocol::cluster_join::FEATURE_FAIL_JOB_VARIABLES)
        {
            return Err(PeerError::NotSent);
        }
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::FailJob {
            corr,
            job_key,
            lease_token,
            job_lease_token: None,
            retries: Some(retries),
            error_message: Some(error_message),
            // Off the wire when zero: keeps backoff-less forwards byte-identical.
            retry_back_off: (retry_back_off != 0).then_some(retry_back_off),
            variables,
        })
        .await
    }

    /// Forwards a `throwError` to the peer that owns the job's partition.
    pub async fn throw_error(
        &self,
        job_key: String,
        lease_token: Option<String>,
        error_code: String,
        error_message: String,
        variables: Option<serde_json::Map<String, Value>>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::ThrowError {
            corr,
            job_key,
            lease_token,
            job_lease_token: None,
            error_code,
            error_message: Some(error_message),
            variables,
        })
        .await
    }

    /// Forwards a `cancelProcessInstance` to the peer that owns the instance.
    pub async fn cancel_instance(
        &self,
        instance_key: String,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::CancelInstance {
            corr,
            instance_key,
            operation_reference,
        })
        .await
    }

    /// Forwards a `suspendProcessInstance` to the peer that owns the instance.
    pub async fn suspend_instance(
        &self,
        instance_key: String,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::SuspendInstance {
                corr,
                instance_key,
                operation_reference,
            }
        })
        .await
    }

    /// Forwards a process-instance history deletion (#1948) to the instance's
    /// leader.
    pub async fn delete_instance_history(
        &self,
        instance_key: String,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::DeleteInstanceHistory {
                corr,
                instance_key,
                operation_reference,
            }
        })
        .await
    }

    /// Forwards a decision-instance deletion (#2478) to the owning
    /// partition's leader.
    pub async fn delete_decision_instance(
        &self,
        decision_evaluation_key: String,
        instance_key: String,
        operation_reference: Option<i64>,
        no_fan_out: bool,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::DeleteDecisionInstance {
                corr,
                decision_evaluation_key,
                instance_key,
                operation_reference,
                no_fan_out,
            }
        })
        .await
    }

    /// Forwards an instance-less create command (a decision evaluation or a
    /// conditional start evaluation, #3680) to a partition leader; the reply
    /// carries the journaled events. `deadline` bounds the whole exchange: the
    /// caller derives it from the command (a conditional start also waits for
    /// its subscription routing on the leader). `forward_id` / `recover_only`
    /// drive the leader's dedupe (#3692).
    pub async fn forward_instance_less_create(
        &self,
        command: nanobpmn_engine_core::Command,
        forward_id: Option<String>,
        recover_only: bool,
        deadline: Duration,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(deadline, |corr| ClientFrame::ForwardInstanceLessCreate {
            corr,
            command,
            max_reply_bytes: Some(own_reply_limit()),
            forward_id,
            recover_only,
        })
        .await
    }

    /// Forwards a `resumeProcessInstance` to the peer that owns the instance.
    pub async fn resume_instance(
        &self,
        instance_key: String,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::ResumeInstance {
            corr,
            instance_key,
            operation_reference,
        })
        .await
    }

    /// Forwards a `migrateProcessInstance` to the peer that owns the instance.
    pub async fn migrate_instance(
        &self,
        instance_key: String,
        target_process_definition_key: String,
        mapping_instructions: Vec<(String, String)>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::MigrateInstance {
                corr,
                instance_key,
                target_process_definition_key,
                mapping_instructions,
            }
        })
        .await
    }

    /// Forwards a `modifyProcessInstance` to the peer that owns the instance.
    pub async fn modify_instance(
        &self,
        instance_key: String,
        instructions: nano_falcon_protocol::ModifyInstanceInstructions,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::ModifyInstance {
            corr,
            instance_key,
            instructions,
        })
        .await
    }

    /// Forwards a cross-partition subscription follow-up event (a
    /// `MessageSubscriptionOpening` or `RemoteMessageCorrelation`) to the peer
    /// that owns the target partition, so it applies the corresponding routed
    /// command on its own engine. Answered by a `CommandResult` (200 applied,
    /// 503 not the target's leader). Bounded by the fast write-forward deadline:
    /// this is one attempt of the caller's bounded re-drive (#1582), so a
    /// leaderless target fails fast and is retried against the new leader.
    /// `operation_reference` is the `operationReference` of the request whose
    /// records produced the follow-up (#1600), stamped on every record the
    /// routed command produces on the peer.
    pub async fn route_subscription(
        &self,
        event: nanobpmn_engine_core::Event,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::RouteSubscription {
                corr,
                event,
                operation_reference,
            }
        })
        .await
    }

    /// Cluster-wide publication gate (#1845): asks this peer to wait, bounded
    /// by `deadline`, until no subscription open for `(name, correlation_key)`
    /// is pending in its node-local publication gate. The request itself is
    /// bounded by `deadline` plus the fast write-forward margin, so a stalled
    /// peer cannot hold the publish past its gate budget by more than that.
    /// Answered by `{"outcome": "clear" | "released" | "failed" | "timedOut"}`.
    pub async fn await_pending_opens(
        &self,
        name: String,
        correlation_key: String,
        deadline: Duration,
    ) -> Result<PeerResult, PeerError> {
        let deadline_ms = u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX);
        self.request_within(await_pending_opens_budget(deadline), |corr| {
            ClientFrame::AwaitPendingOpens {
                corr,
                name,
                correlation_key,
                deadline_ms,
            }
        })
        .await
    }

    /// Leader-quorum probe (#2863, #2925 review): asks this peer whether it
    /// leads Raft `partition` with a quorum round-trip confirmed within
    /// `deadline`. The request is bounded by `deadline` plus the fast
    /// write-forward margin. Answered 200 (confirmed) or 503.
    pub async fn confirm_leader_quorum(
        &self,
        partition: u64,
        deadline: Duration,
    ) -> Result<PeerResult, PeerError> {
        let deadline_ms = u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX);
        self.request_within(await_pending_opens_budget(deadline), |corr| {
            ClientFrame::ConfirmLeaderQuorum {
                corr,
                partition,
                deadline_ms,
            }
        })
        .await
    }

    /// Follower read index (#3529): asks this peer, the leader of Raft
    /// `partition`, for a leader-confirmed read index within `deadline`. The
    /// request is bounded by `deadline` plus the fast write-forward margin.
    /// Answered 200 with `{"readIndex": n}`, or 503 when the peer does not
    /// lead with a live majority.
    ///
    /// Sent on the dedicated RAFT lane, never the app lane: the probe is
    /// issued while serving a forwarded request (a `deleteHistory` cleanup
    /// enumerating history), and the leader may be the very node whose app
    /// socket reader is awaiting that forwarded request inline. On the app
    /// lane the probe would queue behind its own caller and time out; the
    /// Raft lane's reader spawns every request, so it is always served.
    pub async fn raft_read_index(
        &self,
        partition: u64,
        deadline: Duration,
    ) -> Result<PeerResult, PeerError> {
        let deadline_ms = u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX);
        self.request_on(
            &self.out_raft,
            &self.pending_raft,
            &self.raft_connected,
            await_pending_opens_budget(deadline),
            |corr| ClientFrame::RaftReadIndex {
                corr,
                partition,
                deadline_ms,
            },
        )
        .await
    }

    /// Sends a read-model request (#4603) and waits up to `timeout`.
    pub async fn read_model_peer(
        &self,
        request: serde_json::Value,
        timeout: Duration,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(timeout, |corr| ClientFrame::ReadModelPeer {
            corr,
            request,
            max_reply_bytes: Some(own_reply_limit()),
        })
        .await
    }

    /// Asks this peer how much of each partition it holds (#4684), within
    /// `budget`. With `seal`, it first stops taking replication for that
    /// partition. On the Raft lane, which never queues behind app requests.
    pub async fn replica_lineage(
        &self,
        budget: Duration,
        seal: Option<nano_falcon_protocol::LineageSeal>,
    ) -> Result<PeerResult, PeerError> {
        self.request_on(
            &self.out_raft,
            &self.pending_raft,
            &self.raft_connected,
            budget,
            |corr| ClientFrame::ReplicaLineage { corr, seal },
        )
        .await
    }

    /// Whether this peer still answers on the Raft lane, within `budget`. The
    /// connected flags do not tell: they stay set when a host is lost without
    /// closing its sockets. A WebSocket ping, so every release answers it.
    pub async fn ping(&self, budget: Duration) -> Result<(), PeerError> {
        if !self.is_raft_connected() {
            return Err(PeerError::NotSent);
        }
        let corr = self.next_corr.fetch_add(1, Ordering::Relaxed);
        let ping = Message::Ping(corr.to_be_bytes().to_vec().into());
        Self::await_reply(&self.out_raft, &self.pending_raft, corr, ping, budget)
            .await
            .map(|_| ())
    }

    /// Asks this peer for the role and health of its own replicas (#4888). On
    /// the Raft lane, like [`replica_lineage`](Self::replica_lineage).
    pub async fn replica_status(&self, budget: Duration) -> Result<PeerResult, PeerError> {
        self.request_on(
            &self.out_raft,
            &self.pending_raft,
            &self.raft_connected,
            budget,
            |corr| ClientFrame::ReplicaStatus { corr },
        )
        .await
    }

    /// Sends a layout-group request (ADR 0076) on the Raft lane, like
    /// [`raft_read_index`](Self::raft_read_index).
    pub async fn layout_group(
        &self,
        rpc: Value,
        timeout: Duration,
    ) -> Result<PeerResult, PeerError> {
        self.request_on(
            &self.out_raft,
            &self.pending_raft,
            &self.raft_connected,
            timeout,
            |corr| ClientFrame::LayoutGroup { corr, rpc },
        )
        .await
    }

    /// Forwards a job-retries update to the peer that owns the job's partition.
    pub async fn update_job_retries(
        &self,
        job_key: String,
        lease_token: Option<String>,
        retries: i32,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::UpdateJobRetries {
                corr,
                job_key,
                lease_token,
                job_lease_token: None,
                retries,
                operation_reference,
            }
        })
        .await
    }

    /// Forwards a job lock-extension (timeout) to the peer that owns the job's
    /// partition.
    pub async fn update_job_timeout(
        &self,
        job_key: String,
        lease_token: Option<String>,
        timeout: i64,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::UpdateJobTimeout {
                corr,
                job_key,
                lease_token,
                job_lease_token: None,
                timeout,
                operation_reference,
            }
        })
        .await
    }

    /// Forwards a job update to the peer that owns the job's partition. A
    /// `priority` needs a link that supports
    /// [`FEATURE_JOB_PRIORITY`](nano_falcon_protocol::cluster_join::FEATURE_JOB_PRIORITY)
    /// (the caller checks: an older peer would drop it).
    pub async fn update_job(
        &self,
        job_key: String,
        retries: Option<i32>,
        timeout: Option<i64>,
        priority: Option<i32>,
        operation_reference: Option<i64>,
        lease_token: Option<String>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::UpdateJob {
            corr,
            job_key,
            retries,
            timeout,
            priority,
            operation_reference,
            lease_token,
            job_lease_token: None,
        })
        .await
    }

    /// Gives up an undelivered activation on the leader of the job's partition
    /// (#4902). The caller checks that the link supports
    /// [`FEATURE_JOB_ACTIVATION_RELEASE`](nano_falcon_protocol::cluster_join::FEATURE_JOB_ACTIVATION_RELEASE).
    pub async fn release_job_activation(
        &self,
        job_key: String,
        activation: nanobpmn_engine_core::ActivationIdentity,
        deadline: u64,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::ReleaseJobActivation {
                corr,
                job_key,
                worker: activation.worker,
                activated_at: activation.activated_at,
                deadline,
                lease_token: activation.lease_token,
            }
        })
        .await
    }

    pub async fn forward_agent_instance(
        &self,
        agent_instance_key: Option<String>,
        body: Value,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::ForwardAgentInstance {
                corr,
                agent_instance_key,
                body,
            }
        })
        .await
    }

    /// Forwards an incident resolution to the peer that owns the incident.
    pub async fn resolve_incident(
        &self,
        incident_key: String,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::ResolveIncident {
                corr,
                incident_key,
                operation_reference,
            }
        })
        .await
    }

    /// Forwards an identity command (#2702) to this peer, the deploy-partition
    /// leader, which applies it with `caller` and fans it out. A 200 reply
    /// carries the committed events.
    pub async fn apply_identity_command(
        &self,
        command: nanobpmn_engine_core::identity::IdentityCommand,
        caller: Option<nanobpmn_engine_core::CallerClaims>,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::ApplyIdentityCommand {
            corr,
            command,
            caller,
        })
        .await
    }

    /// Applies a cluster-variable command (#1657) on global `partition`, which
    /// the peer leads, through the peer's replicated funnel.
    pub async fn apply_cluster_variable(
        &self,
        partition: u64,
        command: nanobpmn_engine_core::Command,
    ) -> Result<PeerResult, PeerError> {
        self.apply_cluster_variable_within(partition, command, fast_forward_timeout())
            .await
    }

    /// [`Self::apply_cluster_variable`] under an explicit `deadline`, for a
    /// forward whose reply waits on more than one commit (an authoritative
    /// configuration write also drains its cross-partition distribution
    /// before answering, #3606).
    pub async fn apply_cluster_variable_within(
        &self,
        partition: u64,
        command: nanobpmn_engine_core::Command,
        deadline: Duration,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(deadline, |corr| ClientFrame::ApplyClusterVariable {
            corr,
            partition,
            command,
        })
        .await
    }

    /// Sets (`Some`) and/or reads the replicated exporting phase (#3276) of
    /// global `partition`, which the peer leads.
    pub async fn exporting_phase(
        &self,
        partition: u64,
        phase: Option<nanobpmn_engine_core::ExportingPhase>,
        revision: u64,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(exporting_phase_timeout(phase), |corr| {
            ClientFrame::ExportingPhase {
                corr,
                partition,
                phase,
                revision,
            }
        })
        .await
    }

    /// Reads the peer's own APPLIED exporting phase (#3740) of global
    /// `partition`, which it hosts as a leader or a follower (no leader read
    /// barrier).
    pub async fn exporting_replica_phase(&self, partition: u64) -> Result<PeerResult, PeerError> {
        self.request_within(exporting_phase_timeout(None), |corr| {
            ClientFrame::ExportingReplicaPhase { corr, partition }
        })
        .await
    }

    /// Sends partition `partition`, which the peer owns, what partition `from`
    /// has for its history (ADR 0075). A 204 means it is durable there.
    pub async fn history_exchange(
        &self,
        partition: u64,
        from: u64,
        update: Value,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::HistoryExchange {
                corr,
                partition,
                from,
                update,
            }
        })
        .await
    }

    /// Asks a peer observer which nodes lead or vote in the partitions'
    /// current lineages (#3782), for a manual observer promotion's witness
    /// discovery.
    pub async fn promotion_lineages(&self) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::PromotionLineages { corr }
        })
        .await
    }

    /// Applies the per-partition copy of a committed resource deletion
    /// (#1954) on global `partition`, which the peer leads, through that
    /// partition's Raft log. Idempotent on the receiver.
    pub async fn apply_resource_deletion(
        &self,
        partition: u64,
        resource_key: u64,
        kind: nanobpmn_engine_core::DeletedResourceKind,
        operation_reference: Option<i64>,
        drain: bool,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::ApplyResourceDeletion {
                corr,
                partition,
                resource_key,
                kind,
                operation_reference,
                drain,
            }
        })
        .await
    }

    /// Installs or lifts the cross-partition start fence of a resource
    /// deletion (#2279) on global `partition`, which the peer leads, through
    /// that partition's Raft log. Idempotent on the receiver.
    pub async fn apply_resource_deletion_fence(
        &self,
        partition: u64,
        resource_key: u64,
        release: bool,
        attempt: u64,
        operation_reference: Option<i64>,
        drain: bool,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| {
            ClientFrame::ApplyResourceDeletionFence {
                corr,
                partition,
                resource_key,
                release,
                operation_reference,
                attempt,
                drain,
            }
        })
        .await
    }

    /// Forwards a by-key variable merge to the peer that owns the scope.
    pub async fn set_variables(
        &self,
        scope_key: String,
        variables: Option<serde_json::Map<String, Value>>,
        local: bool,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(fast_forward_timeout(), |corr| ClientFrame::SetVariables {
            corr,
            scope_key,
            variables,
            local,
            operation_reference,
        })
        .await
    }

    /// Forwards a `createProcessInstance` to this peer for cluster-wide create
    /// placement. The peer creates on one of its own partitions and answers with
    /// the full `CreateProcessInstanceResult` JSON.
    #[allow(clippy::too_many_arguments)]
    pub async fn forward_create(
        &self,
        process_definition_id: Option<String>,
        process_definition_key: Option<String>,
        variables: Option<serde_json::Map<String, Value>>,
        tags: Vec<String>,
        business_id: Option<String>,
        await_completion: bool,
        fetch_variables: Option<Vec<String>>,
        request_timeout: Option<i64>,
        origin_protocol: &str,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request(|corr| ClientFrame::ForwardCreate {
            corr,
            process_definition_id,
            process_definition_key,
            variables,
            tags,
            business_id,
            await_completion,
            fetch_variables,
            request_timeout,
            origin_protocol: Some(origin_protocol.to_string()),
            operation_reference,
            max_reply_bytes: Some(own_reply_limit()),
        })
        .await
    }

    /// Like [`forward_create`](Self::forward_create) but bounded by an explicit
    /// `deadline` instead of the 30s default. The write-forward path uses a short
    /// deadline so a create routed to a just-failed partition leader returns
    /// `PeerError::Timeout` quickly and can be retried against the newly elected
    /// leader, rather than pinning the producer connection until the partition
    /// recovers. Only safe for non-`await_completion` creates, where the response
    /// arrives as soon as the instance commits.
    #[allow(clippy::too_many_arguments)]
    pub async fn forward_create_within(
        &self,
        deadline: Duration,
        process_definition_id: Option<String>,
        process_definition_key: Option<String>,
        variables: Option<serde_json::Map<String, Value>>,
        tags: Vec<String>,
        business_id: Option<String>,
        fetch_variables: Option<Vec<String>>,
        request_timeout: Option<i64>,
        origin_protocol: &str,
        operation_reference: Option<i64>,
    ) -> Result<PeerResult, PeerError> {
        self.request_within(deadline, |corr| ClientFrame::ForwardCreate {
            corr,
            process_definition_id,
            process_definition_key,
            variables,
            tags,
            business_id,
            await_completion: false,
            fetch_variables,
            request_timeout,
            origin_protocol: Some(origin_protocol.to_string()),
            operation_reference,
            max_reply_bytes: Some(own_reply_limit()),
        })
        .await
    }
}

/// This node's peer-link receive limit, advertised on a forwarded create so
/// the owner slices the committed reply to fit it (#3690 review).
fn own_reply_limit() -> u64 {
    u64::try_from(crate::raft_net::max_cluster_ws_message_bytes()).unwrap_or(u64::MAX)
}

/// A link's reassembly of sliced committed replies (#3690), bounded per reply
/// by the largest atomic frame a node commits.
fn reply_reassembly() -> nano_falcon_protocol::reply_transfer::ReplyReassembly {
    nano_falcon_protocol::reply_transfer::ReplyReassembly::new(
        usize::try_from(nanobpmn_engine_core::MAX_ATOMIC_FRAME_BYTES)
            .unwrap_or(usize::MAX)
            .saturating_mul(2),
    )
}

/// Resolves a `CommandResult`/`InstanceCompleted` (or the last slice of a
/// sliced `CommandResult`, #3690) to its waiting request; other frames (job
/// pushes, credits, heartbeats) are not used by the unary uplink.
async fn route_server_frame(
    frame: ServerFrame,
    pending: &Pending,
    slices: &mut nano_falcon_protocol::reply_transfer::ReplyReassembly,
) {
    // Forget sliced replies whose request is gone (timed out, cancelled) on
    // EVERY frame the link reads (heartbeats included), not only on further
    // slices, so an abandoned transfer never outlives its waiter.
    if slices.pending() > 0 {
        let map = pending.lock().await;
        slices.retain(|c| map.contains_key(&c));
    }
    match frame {
        ServerFrame::CommandResult { corr, status, body } => {
            if let Some(tx) = pending.lock().await.remove(&corr) {
                let _ = tx.send(PeerResult { status, body });
            }
        }
        ServerFrame::CommandResultSlice {
            corr,
            seq,
            bytes,
            last,
        } => {
            let mut map = pending.lock().await;
            if !map.contains_key(&corr) {
                return;
            }
            let result = match slices.accept(corr, seq, &bytes, last) {
                Ok(None) => return,
                Ok(Some((status, body))) => PeerResult { status, body },
                // The peer committed but its reply is lost: the outcome is
                // unknown, exactly like a link that closed mid-request, so a
                // non-idempotent caller must not blindly retry it.
                Err(e) => {
                    tracing::warn!(error = %e, "dropping a sliced peer reply");
                    link_closed_result()
                }
            };
            if let Some(tx) = map.remove(&corr) {
                let _ = tx.send(result);
            }
        }
        // Async await-completion: surfaces as a 200 with the completion payload.
        ServerFrame::InstanceCompleted {
            corr,
            process_instance_key,
            process_completed,
            variables,
        } => {
            if let Some(tx) = pending.lock().await.remove(&corr) {
                let _ = tx.send(PeerResult {
                    status: 200,
                    body: Some(serde_json::json!({
                        "processInstanceKey": process_instance_key,
                        "processCompleted": process_completed,
                        "variables": variables,
                    })),
                });
            }
        }
        _ => {}
    }
}

/// The set of falcon uplinks to a node's cluster peers, built from the
/// [`Topology`]. The forwarding seam asks it for the link to a partition's owning
/// node; links are established lazily on first use and re-established
/// transparently after a drop, so a peer that is briefly down does not need a
/// restart to rejoin.
///
/// A single-node cluster has no peers, so this is empty and never dialed —
/// preserving the zero-overhead single-node path.
#[derive(Clone)]
pub struct PeerSet {
    topology: Topology,
    /// One slot per node id; `Some` once a link has been established. Guarded by
    /// an async mutex so concurrent forwards to the same peer share one dial.
    links: Arc<Mutex<HashMap<u32, PeerLink>>>,
    /// Fault-injection set: node ids treated as unreachable. Empty in production
    /// (never populated outside tests); lets a failover test faithfully simulate
    /// a peer's death from a survivor's point of view without having to tear down
    /// the dead node's already-accepted connections (which `axum::serve` drives on
    /// detached per-connection tasks that outlive an aborted serve task).
    unreachable: Arc<Mutex<HashSet<u32>>>,
    /// Per-peer reachability circuit-breaker. Once a dial to a peer fails, the
    /// peer is marked down and `link()` fast-fails to it — without redialing — for
    /// a cooldown, admitting only one probe dial per cooldown to detect recovery.
    /// This kills the redial storm a dead node otherwise induces (every
    /// survivor-led partition retries AppendEntries to the dead learner ~2×/s;
    /// without the breaker each retry redials, inflating peer-link acquisition
    /// cluster-wide — the measured onset amplifier of the node-down oscillation).
    breaker: Arc<Mutex<HashMap<u32, Breaker>>>,
    /// Per-peer connect serialization. Concurrent callers for the *same* peer
    /// share one in-flight dial, but the (possibly slow) connect is awaited under
    /// this per-peer lock — NOT under the global `links` mutex — so a stalled dial
    /// to one peer never freezes cache hits or dials to other peers. This removes
    /// the connect-under-global-lock head-of-line stall.
    connect_locks: Arc<Mutex<HashMap<u32, Arc<Mutex<()>>>>>,
    /// Links whose APP lane was retired by [`drop_link_if_same`](Self::drop_link_if_same)
    /// but whose Raft lane is still healthy. [`raft_link`](Self::raft_link) keeps
    /// replicating over it — without first redialing the app socket — until a
    /// fresh link is dialed or the Raft socket itself drops (#1582).
    retired_raft: Arc<Mutex<HashMap<u32, PeerLink>>>,
    /// Replicated-command features this node's replicated state depends on
    /// (#1661): every outbound dial is refused unless the peer advertises all
    /// of them. Monotonic — see [`require_feature`](Self::require_feature).
    /// A watch, so a socket a peer dialled before the requirement existed is
    /// closed when it appears (#4304): see
    /// [`watch_required_features`](Self::watch_required_features).
    required_features: Arc<watch::Sender<Vec<&'static str>>>,
}

/// Circuit-breaker state for one down peer.
struct Breaker {
    /// When the peer was first observed down (diagnostics only).
    down_since: std::time::Instant,
    /// Start of the current cooldown; the next probe dial is admitted once this
    /// is at least `breaker_cooldown()` old. Reserving it (setting it to `now`)
    /// under the breaker lock makes "one probe per cooldown" race-free.
    last_probe: std::time::Instant,
}

impl PeerSet {
    /// Builds the uplink set for `topology`. No connections are opened until a
    /// peer is first needed.
    pub fn new(topology: Topology) -> Self {
        Self {
            topology,
            links: Arc::new(Mutex::new(HashMap::new())),
            unreachable: Arc::new(Mutex::new(HashSet::new())),
            breaker: Arc::new(Mutex::new(HashMap::new())),
            connect_locks: Arc::new(Mutex::new(HashMap::new())),
            retired_raft: Arc::new(Mutex::new(HashMap::new())),
            required_features: Arc::new(watch::Sender::new(Vec::new())),
        }
    }

    /// Records that this node's replicated state now depends on `feature`
    /// (#1661). One-way: from now on every outbound dial (both lanes) is
    /// refused unless the peer advertises it, and any cached link to a peer
    /// that did not advertise it is dropped so the next use redials (and is
    /// refused) instead of streaming entries the peer cannot decode.
    pub async fn require_feature(&self, feature: &'static str) {
        let added = self.required_features.send_if_modified(|required| {
            let new = !required.contains(&feature);
            if new {
                required.push(feature);
            }
            new
        });
        if !added {
            return;
        }
        self.links
            .lock()
            .await
            .retain(|_, link| link.supports(feature));
        self.retired_raft
            .lock()
            .await
            .retain(|_, link| link.supports(feature));
    }

    /// Follows the features recorded by [`require_feature`](Self::require_feature).
    /// The `/cluster` server watches it to end a socket whose peer does not
    /// advertise a feature that became required after its join (#4304).
    pub fn watch_required_features(&self) -> watch::Receiver<Vec<&'static str>> {
        self.required_features.subscribe()
    }

    /// Whether `link`'s peer advertised every currently required feature.
    /// Checked on EVERY cache admission and publication, so a link can never
    /// be handed out against a stale requirement list (#1661).
    fn meets_requirements(&self, link: &PeerLink) -> bool {
        self.required_features
            .borrow()
            .iter()
            .all(|f| link.supports(f))
    }

    /// Whether `peer`'s CURRENT cached link advertised `feature` on its join
    /// handshake (#1664). Never dials: no link (unknown) answers `false`, so a
    /// gate built on it fails toward "not supported".
    pub async fn peer_advertises(&self, peer: u32, feature: &str) -> bool {
        if let Some(link) = self.links.lock().await.get(&peer) {
            return link.supports(feature);
        }
        self.retired_raft
            .lock()
            .await
            .get(&peer)
            .is_some_and(|link| link.supports(feature))
    }

    /// Whether `peer`'s CURRENT cached link is known NOT to advertise `feature`.
    /// Never dials: a peer without a link is unknown and answers `false`.
    pub async fn peer_lacks(&self, peer: u32, feature: &str) -> bool {
        if let Some(link) = self.links.lock().await.get(&peer) {
            return !link.supports(feature);
        }
        self.retired_raft
            .lock()
            .await
            .get(&peer)
            .is_some_and(|link| !link.supports(feature))
    }

    /// The per-member capability verdict every envelope gate consults
    /// ([`RaftTransport::peer_supports`](crate::raft_net::RaftTransport::peer_supports)).
    /// Observers (ADR 0072, #3620) always answer `true`, exactly as
    /// [`all_peers_support`](Self::all_peers_support) skips them: an
    /// unreachable or unlinked observer must neither block gateway writes nor
    /// make the batcher strip envelope fields (caller attribution, deadlines,
    /// …) the gateway already admitted. Their compatibility is enforced
    /// outbound instead: every AppendEntries records its required features
    /// before the link is chosen, so an observer that lacks one is refused,
    /// never streamed an entry it cannot decode.
    pub async fn member_gate_supports(&self, peer: u32, feature: &str) -> bool {
        if self.topology.is_observer(peer) {
            return true;
        }
        self.peer_advertises(peer, feature).await
    }

    /// Whether some peer's CURRENT cached link is known NOT to advertise
    /// `feature` (#3209). Never dials: a peer without a link is unknown and
    /// does not count, unlike [`all_peers_support`](Self::all_peers_support),
    /// which counts it as unsupported.
    pub async fn some_linked_peer_lacks(&self, feature: &str) -> bool {
        if self
            .links
            .lock()
            .await
            .values()
            .any(|link| !link.supports(feature))
        {
            return true;
        }
        self.retired_raft
            .lock()
            .await
            .values()
            .any(|link| !link.supports(feature))
    }

    /// Whether [`require_feature`](Self::require_feature) recorded `feature`.
    pub fn requires_feature(&self, feature: &str) -> bool {
        self.required_features.borrow().contains(&feature)
    }

    /// Whether this node has any peers (false for a single-node cluster).
    pub fn has_peers(&self) -> bool {
        !self.topology.is_single_node()
    }

    /// Whether EVERY other cluster member is reachable and advertised
    /// replicated-command `feature` on its join handshake (#1661, ADR 0066
    /// "Rolling upgrade"). Gates the first emission of a command variant an
    /// older binary cannot decode: a leader proposes it only once this holds.
    /// Conservative by construction — it checks the whole static topology (a
    /// superset of every partition's voters and learners), and an unreachable
    /// peer counts as unsupported. Trivially `true` on a single node.
    ///
    /// Observers (ADR 0072, #3620) are excluded: an unreachable observer must
    /// never block gateway writes. Their compatibility is enforced on rejoin
    /// instead: once the leader replicates a feature-bearing entry it records
    /// the requirement ([`require_feature`](Self::require_feature)), and every
    /// later dial to an observer that does not advertise it is refused, so it
    /// is never streamed an entry it cannot decode.
    pub async fn all_peers_support(&self, feature: &str) -> bool {
        for node_id in 0..self.topology.num_nodes() {
            if node_id == self.topology.node_id || self.topology.is_observer(node_id) {
                continue;
            }
            match self.link(node_id).await {
                Ok(link) if link.supports(feature) => {}
                _ => return false,
            }
        }
        true
    }

    /// Fault injection (tests only): cache a detached link to `node_id` that
    /// advertises exactly `features` on its handshake, modelling a peer on a
    /// given binary version without dialing it. Its sockets are closed
    /// channels, so any request on it fails. Production code never calls this.
    pub async fn seed_link_with_features(&self, node_id: u32, features: &[&str]) {
        let (out_app, _) = mpsc::channel::<Message>(1);
        let (out_raft, _) = mpsc::channel::<Message>(1);
        let link = PeerLink {
            out_app,
            pending_app: Arc::new(Mutex::new(HashMap::new())),
            out_raft,
            pending_raft: Arc::new(Mutex::new(HashMap::new())),
            next_corr: Arc::new(AtomicU64::new(1)),
            app_connected: Arc::new(AtomicBool::new(true)),
            raft_connected: Arc::new(AtomicBool::new(true)),
            app_tasks: Arc::new(std::sync::Mutex::new(Vec::new())),
            // Through the handshake parser, so implied tokens (#3597) apply.
            remote_features: Arc::new(nano_falcon_protocol::cluster_join::parse_features(Some(
                &features.join(","),
            ))),
        };
        self.links.lock().await.insert(node_id, link);
    }

    /// Fault injection (tests only): mark `node_id` unreachable, dropping any
    /// cached link so subsequent `link`/reachability probes fail as if the peer
    /// had died. Production code never calls this.
    pub async fn fail_node(&self, node_id: u32) {
        self.unreachable.lock().await.insert(node_id);
        self.links.lock().await.remove(&node_id);
        self.retired_raft.lock().await.remove(&node_id);
    }

    /// Fault injection (tests only): clear a prior `fail_node`, restoring
    /// reachability so the peer can be dialed again (models a node rejoining
    /// after an outage). Production code never calls this.
    pub async fn heal_node(&self, node_id: u32) {
        self.unreachable.lock().await.remove(&node_id);
        self.breaker.lock().await.remove(&node_id);
    }

    /// Drops the cached link to `node_id` so the next `link()` redials. Used by
    /// the message-publish fan-out when a publish answered by the addressed node
    /// proved it is not the partition's writer (a 200 with no minted key): the
    /// cached connection may pin a stale, pre-failover peer, so a retry must
    /// redial rather than replay the same dead link (#1307). A no-op when no
    /// link is cached.
    pub async fn drop_link(&self, node_id: u32) {
        self.links.lock().await.remove(&node_id);
    }

    /// Drops the cached link to `node_id` only if it is still the very link
    /// `used` (same connection identity). A caller abandoning a stalled attempt
    /// (#1582) must evict the link IT used — never a fresh link a concurrent
    /// caller has since dialed — so the next attempt redials instead of
    /// reusing a connected-but-stalled socket.
    pub async fn drop_link_if_same(&self, node_id: u32, used: &PeerLink) {
        {
            let mut links = self.links.lock().await;
            if links.get(&node_id).is_some_and(|l| l.same_connection(used)) {
                links.remove(&node_id);
                // Keep the still-healthy Raft lane reachable for replication so
                // it is not blocked behind an app-socket redial (#1582).
                self.retired_raft.lock().await.insert(node_id, used.clone());
            }
        }
        // Retire the abandoned connection's APP lane, not just its cache entry:
        // otherwise its socket tasks and queued frames outlive the attempt and
        // accumulate across re-drives. The Raft lane is left intact so in-flight
        // replication RPCs are never failed by an app-request timeout (#1582).
        used.retire_app_lane().await;
    }

    /// Returns a live link to peer `node_id`, dialing it if there is no cached
    /// link or the cached one has dropped. Concurrent callers for the same peer
    /// share the single in-flight dial (serialized by the map lock).
    pub async fn link(&self, node_id: u32) -> Result<PeerLink, PeerError> {
        let link_start = std::time::Instant::now();
        let result = self.link_inner(node_id, true).await;
        crate::metrics::record_peer_link(link_start.elapsed());
        result
    }

    /// Like [`link`](Self::link), but never short-circuits on the circuit
    /// breaker: with no cached live link it always dials (#3590). For a
    /// liveness probe that must not read a cooldown as "peer down" — a manual
    /// observer promotion must contact every voter, because an open breaker
    /// (opened by an earlier refusal) says nothing about the voter now.
    ///
    /// It also never answers from the link cache: a cached link's connected
    /// flags can stay set after a voter host loses power without a FIN/RST, so
    /// a cached link proves nothing about the voter now. Every call performs a
    /// fresh, bounded dial + handshake; the probe link is torn down afterwards
    /// and never published, so it cannot displace the cached link.
    pub async fn link_fresh_probe(&self, node_id: u32) -> Result<PeerLink, PeerError> {
        if self.unreachable.lock().await.contains(&node_id) {
            return Err(PeerError::Connect(format!(
                "node {node_id} marked unreachable (fault injection)"
            )));
        }
        let addr = self
            .topology
            .peer_addr(node_id)
            .ok_or_else(|| PeerError::Local(format!("no address for node {node_id}")))?;
        let required = self.required_features.borrow().clone();
        let dial = PeerLink::connect_member(
            addr,
            Some(self.topology.num_partitions),
            Some(&crate::cluster::observers_header(&self.topology.observers)),
            &required,
        )
        .await;
        crate::metrics::record_peer_connect_attempt(node_id, dial.is_ok());
        let link = dial?;
        let answered_ok = self.meets_requirements(&link);
        link.retire_app_lane().await;
        if !answered_ok {
            return Err(PeerError::Refused(format!(
                "node {node_id} does not advertise a required cluster feature"
            )));
        }
        Ok(link)
    }

    /// Returns a link whose RAFT lane is live, for replication RPCs. Prefers the
    /// cached link; otherwise reuses a link whose app lane was retired but whose
    /// Raft socket is still connected, so replication never waits on (or fails
    /// with) an app-socket redial. Falls back to [`link`](Self::link).
    pub async fn raft_link(&self, node_id: u32) -> Result<PeerLink, PeerError> {
        if self.unreachable.lock().await.contains(&node_id) {
            return Err(PeerError::Connect(format!(
                "node {node_id} marked unreachable (fault injection)"
            )));
        }
        // A cached link whose RAFT lane is up serves replication even if its app
        // lane has dropped (e.g. app-reader EOF): never redial the app socket
        // first just to reach a healthy Raft socket (#1582).
        if let Some(link) = self
            .links
            .lock()
            .await
            .get(&node_id)
            .filter(|l| l.is_raft_connected() && self.meets_requirements(l))
        {
            return Ok(link.clone());
        }
        {
            let mut retired = self.retired_raft.lock().await;
            if let Some(link) = retired.get(&node_id) {
                if link.is_raft_connected() && self.meets_requirements(link) {
                    return Ok(link.clone());
                }
                retired.remove(&node_id);
            }
        }
        self.link(node_id).await
    }

    async fn link_inner(&self, node_id: u32, honour_breaker: bool) -> Result<PeerLink, PeerError> {
        if self.unreachable.lock().await.contains(&node_id) {
            return Err(PeerError::Connect(format!(
                "node {node_id} marked unreachable (fault injection)"
            )));
        }
        // Fast path: a cached, live link. Only the global map lock is held, and
        // never across a connect, so this can never be blocked by a stalled dial.
        if let Some(link) = self.cached_live_link(node_id).await {
            return Ok(link);
        }
        // Circuit-breaker fast path removed here: the admit check *reserves* the
        // cooldown probe (advances `last_probe`), so it must run exactly once per
        // dial attempt. Running it here as well as under the lock would make the
        // reserving caller fail its own second check and never dial. We instead
        // gate once, under the connect lock, below.
        //
        // Serialize the dial per-peer WITHOUT the global `links` lock, so a slow
        // connect to this peer cannot freeze cache hits or dials to other peers.
        let connect_lock = self.connect_lock_for(node_id).await;
        let _guard = connect_lock.lock().await;
        // Re-check: another caller may have connected while we waited on the lock.
        if let Some(link) = self.cached_live_link(node_id).await {
            return Ok(link);
        }
        // Circuit-breaker gate, *under* the connect lock. Placing it here (rather
        // than before the lock) collapses the redial storm to a dead peer to one
        // dial per cooldown even on the first failure wave: when a healthy peer
        // dies, a whole concurrent burst of callers passes `cached_live_link` and
        // queues on the lock; the first to acquire it dials and — on failure —
        // marks the peer down, so every subsequent caller in the burst re-checks
        // here, finds the breaker open, and fast-fails instead of redialing.
        if honour_breaker && !self.breaker_admit_dial(node_id).await {
            return Err(PeerError::Connect(format!(
                "node {node_id} circuit-open (unreachable, cooling down)"
            )));
        }
        let addr = self
            .topology
            .peer_addr(node_id)
            .ok_or_else(|| PeerError::Local(format!("no address for node {node_id}")))?;
        // Onset-diagnosis instrument: count every dial to a peer, split by outcome.
        // A survivor's redial rate to a *dead* peer is the "wasted send work" signal.
        let required = self.required_features.borrow().clone();
        let dial = PeerLink::connect_member(
            addr,
            Some(self.topology.num_partitions),
            Some(&crate::cluster::observers_header(&self.topology.observers)),
            &required,
        )
        .await;
        crate::metrics::record_peer_connect_attempt(node_id, dial.is_ok());
        match dial {
            Ok(link) => {
                self.breaker_clear(node_id).await;
                // Publish under the `links` lock and re-validate against the
                // CURRENT requirements there (#1661): `require_feature` records
                // the requirement before pruning under this same lock, so a
                // requirement added while this dial awaited its handshakes is
                // either seen here (refused) or prunes the link right after.
                {
                    let mut links = self.links.lock().await;
                    if !self.meets_requirements(&link) {
                        drop(links);
                        link.retire_app_lane().await;
                        return Err(PeerError::Refused(format!(
                            "node {node_id} does not advertise a required cluster feature"
                        )));
                    }
                    links.insert(node_id, link.clone());
                }
                // A fresh link carries its own Raft lane; release the retired one.
                self.retired_raft.lock().await.remove(&node_id);
                Ok(link)
            }
            Err(e) => {
                self.breaker_mark_down(node_id).await;
                Err(e)
            }
        }
    }

    /// Returns the cached link to `node_id` iff it exists and is still connected;
    /// evicts a stale (dropped) link. Holds only the global map lock, briefly.
    async fn cached_live_link(&self, node_id: u32) -> Option<PeerLink> {
        let mut links = self.links.lock().await;
        if let Some(existing) = links.get(&node_id) {
            if !self.meets_requirements(existing) {
                links.remove(&node_id);
                return None;
            }
            if existing.is_connected() {
                return Some(existing.clone());
            }
            if let Some(stale) = links.remove(&node_id) {
                // Only the app lane may have dropped: keep a still-healthy Raft
                // lane reachable via `raft_link` instead of discarding it (#1582).
                if stale.is_raft_connected() {
                    drop(links);
                    self.retired_raft.lock().await.insert(node_id, stale);
                }
            }
        }
        None
    }

    /// Circuit-breaker gate. Returns `true` if a dial should proceed:
    /// - peer not marked down (healthy) → always;
    /// - peer down but its cooldown has elapsed → admits exactly one probe by
    ///   reserving the cooldown (advancing `last_probe`) under the lock;
    /// - peer down and mid-cooldown → `false` (fast-fail, no redial).
    async fn breaker_admit_dial(&self, node_id: u32) -> bool {
        let mut breaker = self.breaker.lock().await;
        match breaker.get_mut(&node_id) {
            None => true,
            Some(state) => {
                if state.last_probe.elapsed() >= breaker_cooldown() {
                    state.last_probe = std::time::Instant::now();
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Marks `node_id` down (a dial just failed), arming the cooldown. Keeps the
    /// existing `down_since`/`last_probe` if the peer was already flagged.
    async fn breaker_mark_down(&self, node_id: u32) {
        let now = std::time::Instant::now();
        self.breaker.lock().await.entry(node_id).or_insert(Breaker {
            down_since: now,
            last_probe: now,
        });
    }

    /// Clears `node_id`'s breaker (a dial just succeeded — the peer is back).
    async fn breaker_clear(&self, node_id: u32) {
        if let Some(state) = self.breaker.lock().await.remove(&node_id) {
            tracing::info!(
                node = node_id,
                down_ms = state.down_since.elapsed().as_millis() as u64,
                "peer circuit-breaker closed: node {node_id} reachable again"
            );
        }
    }

    /// Fetches (or lazily creates) the per-peer connect serialization lock.
    async fn connect_lock_for(&self, node_id: u32) -> Arc<Mutex<()>> {
        self.connect_locks
            .lock()
            .await
            .entry(node_id)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

/// The uplink's TLS client configuration, loaded once from the installed
/// cluster transport (issues #2302, #2575). `Ok(None)` for plaintext.
fn cluster_tls_client()
-> Result<Option<Arc<nano_server_net::cluster_tls::rustls::ClientConfig>>, String> {
    static CONFIG: std::sync::OnceLock<
        Result<Option<Arc<nano_server_net::cluster_tls::rustls::ClientConfig>>, String>,
    > = std::sync::OnceLock::new();
    CONFIG
        .get_or_init(|| {
            nano_server_net::cluster_tls::ClusterTls::effective()
                .client_config()
                .map_err(|e| e.to_string())
        })
        .clone()
}

/// Chooses the connector for one peer URL (issue #2302): `wss://` dials TLS
/// with the cluster TLS client configuration; `ws://` is refused when cluster
/// TLS is configured, so a misconfigured `http://` peer URL can never send the
/// cluster secret in the clear.
fn cluster_tls_connector(ws_url: &str) -> Result<tokio_tungstenite::Connector, PeerError> {
    // Enabled but not enforced (#3045): the plaintext fallback of
    // `PeerLink::connect_requiring` dials `ws://` on purpose.
    if !ws_url.starts_with("wss://")
        && nano_server_net::cluster_tls::ClusterTls::effective().accepts_plaintext_peers()
    {
        return select_connector(ws_url, None);
    }
    let tls = cluster_tls_client().map_err(PeerError::Local)?;
    select_connector(ws_url, tls)
}

/// Pure connector choice behind [`cluster_tls_connector`].
fn select_connector(
    ws_url: &str,
    tls: Option<Arc<nano_server_net::cluster_tls::rustls::ClientConfig>>,
) -> Result<tokio_tungstenite::Connector, PeerError> {
    let secure = ws_url.starts_with("wss://");
    match (secure, tls) {
        (true, Some(config)) => Ok(tokio_tungstenite::Connector::Rustls(config)),
        (true, None) => {
            let paths = nano_server_net::cluster_tls::ClusterTlsPaths::default();
            nano_server_net::cluster_tls::client_config(&paths)
                .map(tokio_tungstenite::Connector::Rustls)
                .map_err(|e| PeerError::Local(e.to_string()))
        }
        (false, Some(_)) => Err(PeerError::Local(
            nano_server_net::cluster_tls::refuse_plaintext_peer(false, true)
                .err()
                .unwrap_or_default(),
        )),
        (false, None) => Ok(tokio_tungstenite::Connector::Plain),
    }
}

/// Opens one `/cluster` WebSocket with the bounded frame sizes (issue #2302)
/// over `connector`.
pub async fn connect_cluster_ws(
    request: tokio_tungstenite::tungstenite::handshake::client::Request,
    connector: tokio_tungstenite::Connector,
) -> Result<
    (
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        tokio_tungstenite::tungstenite::handshake::client::Response,
    ),
    tokio_tungstenite::tungstenite::Error,
> {
    // Host and port only: the full URI may carry userinfo or credentials.
    let peer = {
        let uri = request.uri();
        let host = uri.host().unwrap_or("?");
        match uri.port_u16() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        }
    };
    let connected = tokio_tungstenite::connect_async_tls_with_config(
        request,
        Some(
            tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
                .max_message_size(Some(crate::raft_net::max_cluster_ws_message_bytes()))
                .max_frame_size(Some(crate::raft_net::max_cluster_ws_message_bytes())),
        ),
        // TCP_NODELAY before the (TLS) handshake: the post-dial set_nodelay
        // only reaches `MaybeTlsStream::Plain`, so WSS lanes need it here.
        true,
        Some(connector),
    )
    .await?;
    // Log and count the negotiated signature scheme and key-exchange group
    // of every TLS peer link (#2454).
    if let tokio_tungstenite::MaybeTlsStream::Rustls(tls) = connected.0.get_ref() {
        nano_server_net::cluster_link::record_link(
            nano_server_net::cluster_link::LinkDirection::Outbound,
            tls.get_ref().1,
            &peer,
        );
    }
    Ok(connected)
}

/// Maps a peer's public base URL (its `NANOBPMN_NODES` entry) to the WebSocket
/// URL of its dedicated internal cluster listener (#2674): the same host, on the
/// derived internal port, path `/cluster`. `http://h:8080` →
/// `ws://h:9080/cluster`.
///
/// The scheme follows the **cluster transport** (`tls`), never the public
/// URL's scheme: the internal listener is TLS exactly when cluster TLS is
/// enabled, whatever the public listener serves. So `https://h:8443` with
/// cluster TLS off dials `ws://h:9443/cluster`, and `http://h:8080` with
/// cluster TLS on dials `wss://h:9080/cluster`.
///
/// Targets the authenticated `/cluster` channel (ADR 0039), never the public
/// client port: a peer whose internal port cannot be derived is refused rather
/// than dialled on its public port.
fn ws_url(base_url: &str, tls: bool) -> Result<String, PeerError> {
    let internal = nano_server_net::cluster_addr::internal_base_url(base_url).ok_or_else(|| {
        PeerError::Local(format!(
            "peer {}: cannot derive its internal cluster port (#2674)",
            nano_server_runtime::secret_env::redact_value(base_url)
        ))
    })?;
    let trimmed = internal.trim_end_matches('/');
    // Drop whatever scheme the public URL carried (any case); a bare
    // `host:port` has none.
    let rest = match trimmed.find("://") {
        Some(i) => &trimmed[i + 3..],
        None => trimmed,
    };
    let scheme = if tls { "wss" } else { "ws" };
    Ok(format!("{scheme}://{rest}/cluster"))
}

/// The dedicated Raft-lane socket URL: the falcon WS tagged `?raft=1`.
/// The tag lets the peer (and operators reading logs) tell the replication
/// socket apart from app-forwarding sockets; functionally the server serves both
/// identically, but isolating Raft RPCs on their own connection keeps them clear
/// of any app-command backlog.
fn raft_ws_url(base_url: &str, tls: bool) -> Result<String, PeerError> {
    Ok(format!("{}?raft=1", ws_url(base_url, tls)?))
}

fn request_timeout() -> Duration {
    let ms = std::env::var("NANOBPMN_PEER_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_REQUEST_TIMEOUT_MS);
    Duration::from_millis(ms)
}

/// Per-dial connect deadline (see [`DEFAULT_CONNECT_TIMEOUT_MS`]).
fn connect_timeout() -> Duration {
    let ms = std::env::var("NANOBPMN_PEER_CONNECT_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_CONNECT_TIMEOUT_MS);
    Duration::from_millis(ms)
}

/// Circuit-breaker cooldown between probe dials to a down peer (see
/// [`DEFAULT_BREAKER_COOLDOWN_MS`]).
fn breaker_cooldown() -> Duration {
    let ms = std::env::var("NANOBPMN_PEER_BREAKER_COOLDOWN_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_BREAKER_COOLDOWN_MS);
    Duration::from_millis(ms)
}

/// The whole budget of one `AwaitPendingOpens` probe (#1845): the remote gate
/// deadline plus the fast-forward transport margin. The single source for both
/// the request timeout and a caller bounding link acquisition + request.
pub fn await_pending_opens_budget(deadline: Duration) -> Duration {
    deadline.saturating_add(fast_forward_timeout())
}

/// Per-call deadline for *fast*, non-await peer forwards (job complete/fail/throw,
/// activation pulls, by-key reads, simple mutations). Env
/// `NANOBPMN_WRITE_FORWARD_TIMEOUT_MS` (default 2500ms) — a little above the Raft
/// election ceiling so a forward racing a leader failure fails fast and is retried
/// against the new leader (or, for activation, simply skipped that cycle), instead
/// of pinning the caller for the 30s general [`request_timeout`]. The only forward
/// that keeps the long timeout is an `await_completion` create, which legitimately
/// blocks until the instance finishes.
/// How long the leader of a partition waits for its exporter to acknowledge
/// a hard pause (#3448) before failing the request retryably.
pub const EXPORTER_PAUSE_ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// The deadline of a forwarded `ExportingPhase` frame (#3448 review): a hard
/// pause waits on the leader for the exporter's acknowledgement, so its
/// forward covers that wait on top of the usual forward budget.
pub fn exporting_phase_timeout(phase: Option<nanobpmn_engine_core::ExportingPhase>) -> Duration {
    exporting_phase_timeout_with(phase, fast_forward_timeout())
}

fn exporting_phase_timeout_with(
    phase: Option<nanobpmn_engine_core::ExportingPhase>,
    base: Duration,
) -> Duration {
    if phase == Some(nanobpmn_engine_core::ExportingPhase::Paused) {
        base.saturating_add(EXPORTER_PAUSE_ACK_TIMEOUT)
    } else {
        base
    }
}

#[cfg(test)]
mod exporting_phase_timeout_tests {
    use super::*;

    #[test]
    fn hard_pause_forward_outlasts_the_ack_wait() {
        let base = Duration::from_millis(2500);
        let paused =
            exporting_phase_timeout_with(Some(nanobpmn_engine_core::ExportingPhase::Paused), base);
        assert!(paused > EXPORTER_PAUSE_ACK_TIMEOUT);
        for other in [
            None,
            Some(nanobpmn_engine_core::ExportingPhase::Exporting),
            Some(nanobpmn_engine_core::ExportingPhase::SoftPaused),
        ] {
            assert_eq!(exporting_phase_timeout_with(other, base), base);
        }
    }
}

pub fn fast_forward_timeout() -> Duration {
    parse_forward_timeout(
        std::env::var("NANOBPMN_WRITE_FORWARD_TIMEOUT_MS")
            .ok()
            .as_deref(),
    )
}

/// Default for [`fast_forward_timeout`] (`NANOBPMN_WRITE_FORWARD_TIMEOUT_MS`).
pub const DEFAULT_WRITE_FORWARD_TIMEOUT_MS: u64 = 2500;

/// Pure parse of the fast-forward timeout override: unset, unparseable or zero
/// falls back to [`DEFAULT_WRITE_FORWARD_TIMEOUT_MS`].
pub fn parse_forward_timeout(raw: Option<&str>) -> Duration {
    let ms = raw
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_WRITE_FORWARD_TIMEOUT_MS);
    Duration::from_millis(ms)
}

#[cfg(test)]
mod fast_forward_timeout_tests {
    use std::time::Duration;

    use super::{DEFAULT_WRITE_FORWARD_TIMEOUT_MS, parse_forward_timeout};
    use crate::raft::DEFAULT_APPEND_ENTRIES_TIMEOUT_MS;

    /// #2094: job complete/fail/throw forwards are bounded by this default, NOT the
    /// 30 s `NANOBPMN_PEER_TIMEOUT_MS`; it must stay above the AppendEntries RPC
    /// timeout so one aborted replication round does not by itself fail a forward.
    #[test]
    fn default_exceeds_append_entries_timeout() {
        const _: () = assert!(DEFAULT_WRITE_FORWARD_TIMEOUT_MS > DEFAULT_APPEND_ENTRIES_TIMEOUT_MS);
        let d = Duration::from_millis(DEFAULT_WRITE_FORWARD_TIMEOUT_MS);
        assert_eq!(parse_forward_timeout(None), d);
    }

    #[test]
    fn invalid_or_zero_falls_back_and_valid_overrides() {
        let d = Duration::from_millis(DEFAULT_WRITE_FORWARD_TIMEOUT_MS);
        assert_eq!(parse_forward_timeout(Some("0")), d);
        assert_eq!(parse_forward_timeout(Some("abc")), d);
        assert_eq!(
            parse_forward_timeout(Some("4000")),
            Duration::from_millis(4000)
        );
    }
}

#[cfg(test)]
mod write_status_tests {
    use super::PeerError;

    #[test]
    fn unknown_outcome_unkeyed_write_is_not_retryable() {
        for e in [PeerError::Closed, PeerError::Timeout] {
            assert_eq!(e.write_http_status(false), 500, "{e}");
            assert_eq!(e.write_http_status(true), 503, "{e}");
        }
        for c in [PeerError::Connect("refused".into()), PeerError::NotSent] {
            assert_eq!(c.write_http_status(false), 503, "{c}");
            assert_eq!(c.write_http_status(true), 503, "{c}");
        }
    }

    /// #2093: a forwarded job command whose outcome is unknown (post-send
    /// timeout / link drop) is 504, never the auto-retried 503; a pre-send
    /// connect failure was not applied and stays the retryable 503.
    #[test]
    fn unknown_outcome_command_is_gateway_timeout() {
        for e in [PeerError::Closed, PeerError::Timeout] {
            assert_eq!(e.command_http_status(), 504, "{e}");
        }
        assert_eq!(
            PeerError::Connect("refused".into()).command_http_status(),
            503
        );
        // A request that never entered the outbound queue (lane down,
        // admission failed / timed out) was not applied: retryable 503.
        assert_eq!(PeerError::NotSent.command_http_status(), 503);
    }
}

#[cfg(test)]
mod tests {
    /// #3166 review: install transfer ids minted by one process never
    /// collide (a wall-clock term mixed into every id used to let two ids
    /// coincide, so overlapping reassemblies could mix payloads).
    #[test]
    fn install_transfer_ids_are_unique_within_a_process() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..200_000 {
            assert!(seen.insert(super::next_install_transfer_id()));
        }
    }

    use super::*;

    /// #3690: a committed reply larger than the peer message cap arrives as
    /// in-order slices and resolves its waiter with exactly the reply; a
    /// broken transfer fails the waiter as an unknown outcome (never hangs it
    /// until the timeout, never reports a fabricated result).
    #[tokio::test]
    async fn sliced_reply_resolves_its_waiter_exactly() {
        let body = serde_json::json!({"output": "é\"x".repeat(5000)});
        let frames =
            nano_falcon_protocol::reply_transfer::slice_reply(11, 200, Some(body.clone()), 4096)
                .unwrap();
        assert!(frames.len() > 1, "the reply must actually be sliced");
        let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
        let (tx, rx) = oneshot::channel();
        pending.lock().await.insert(11, tx);
        let mut slices = reply_reassembly();
        for f in frames {
            route_server_frame(f, &pending, &mut slices).await;
        }
        let got = rx.await.unwrap();
        assert_eq!((got.status, got.body), (200, Some(body)));
        assert_eq!(slices.pending(), 0);

        // A gap in the transfer: the waiter fails as link-closed (unknown).
        let (tx, rx) = oneshot::channel();
        pending.lock().await.insert(12, tx);
        for (seq, last) in [(0, false), (2, true)] {
            let f = ServerFrame::CommandResultSlice {
                corr: 12,
                seq,
                bytes: "{".into(),
                last,
            };
            route_server_frame(f, &pending, &mut slices).await;
        }
        assert!(is_link_closed_result(&rx.await.unwrap()));

        // A slice for a request that is gone is not retained.
        let f = ServerFrame::CommandResultSlice {
            corr: 13,
            seq: 0,
            bytes: "{".into(),
            last: false,
        };
        route_server_frame(f, &pending, &mut slices).await;
        assert_eq!(slices.pending(), 0);

        // A transfer abandoned mid-way (its waiter timed out) is released by
        // the next frame of any kind, e.g. a heartbeat.
        let (tx, rx) = oneshot::channel();
        pending.lock().await.insert(14, tx);
        let f = ServerFrame::CommandResultSlice {
            corr: 14,
            seq: 0,
            bytes: "{".into(),
            last: false,
        };
        route_server_frame(f, &pending, &mut slices).await;
        assert_eq!(slices.pending(), 1);
        pending.lock().await.remove(&14);
        drop(rx);
        route_server_frame(ServerFrame::Heartbeat, &pending, &mut slices).await;
        assert_eq!(slices.pending(), 0);
    }

    /// #1931: every `PeerError` variant is classified as a class — transport
    /// failures are retryable and surface as 503, never 500/502 (which SDKs
    /// mark `nonRetryable` and drop, stranding jobs until their timeout).
    #[test]
    fn peer_error_mapping_is_retryable_for_transport_failures() {
        let table: [(PeerError, bool, u16); 4] = [
            (PeerError::NotSent, true, 503),
            (PeerError::Connect("refused".into()), true, 503),
            (PeerError::Closed, true, 503),
            (PeerError::Timeout, true, 503),
        ];
        for (err, retryable, status) in table {
            assert_eq!(err.is_retryable(), retryable, "{err}");
            assert_eq!(err.http_status(), status, "{err}");
        }
    }

    /// A link whose app lane is answered by a fake peer that records every
    /// frame it receives and replies 200 to each.
    fn recording_link() -> (PeerLink, Arc<std::sync::Mutex<Vec<String>>>) {
        let (out_app, mut out_app_rx) = mpsc::channel::<Message>(64);
        let (out_raft, _out_raft_rx) = mpsc::channel::<Message>(16);
        let pending_app: Pending = Arc::new(Mutex::new(HashMap::new()));
        let link = PeerLink {
            out_app,
            pending_app: pending_app.clone(),
            out_raft,
            pending_raft: Arc::new(Mutex::new(HashMap::new())),
            // Wide correlations, so every frame in a test has the same width.
            next_corr: Arc::new(AtomicU64::new(1_000_000)),
            app_connected: Arc::new(AtomicBool::new(true)),
            raft_connected: Arc::new(AtomicBool::new(true)),
            app_tasks: Arc::new(std::sync::Mutex::new(Vec::new())),
            remote_features: Arc::new(vec![
                nano_falcon_protocol::cluster_join::FEATURE_INSTALL_DEPLOYMENT_TRANSFER.to_string(),
            ]),
        };
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = seen.clone();
        tokio::spawn(async move {
            while let Some(Message::Text(txt)) = out_app_rx.recv().await {
                let corr = serde_json::from_str::<Value>(&txt)
                    .ok()
                    .and_then(|v| v.get("corr").and_then(Value::as_u64))
                    .unwrap();
                record.lock().unwrap().push(txt.to_string());
                if let Some(tx) = pending_app.lock().await.remove(&corr) {
                    let _ = tx.send(PeerResult {
                        status: 200,
                        body: None,
                    });
                }
            }
        });
        (link, seen)
    }

    fn install_events() -> Vec<nanobpmn_engine_core::Event> {
        (0..40)
            .map(|k| nanobpmn_engine_core::Event::ProcessInstanceCompleted { instance_key: k })
            .collect()
    }

    /// The whole install frame exactly as the next request would send it.
    fn next_whole_frame(link: &PeerLink) -> String {
        encode_outbound(&ClientFrame::InstallDeployment {
            corr: link.next_corr.load(Ordering::Relaxed),
            events: install_events(),
            operation_reference: Some(7),
        })
    }

    /// #4575 (R9319): the install size preflight measures the frame as sent,
    /// internal-work marker included. At exactly that length it goes whole;
    /// one byte under it, although the BARE frame still fits, it is sliced,
    /// every slice frame (markers included) fits the cap, and the sliced
    /// install completes.
    #[tokio::test]
    async fn install_size_preflight_measures_the_frame_as_sent() {
        // A continuation's frames carry the marker.
        nano_server_storage::caller_scope::continuation(assert_install_size_preflight()).await;
    }

    async fn assert_install_size_preflight() {
        let (link, seen) = recording_link();
        let exact = next_whole_frame(&link);
        assert!(nano_falcon_protocol::decode_frame_internal_work(&exact));
        let reply = link
            .install_deployment_sized(install_events(), Some(7), exact.len(), None)
            .await
            .unwrap();
        assert_eq!(reply.status, 200);
        {
            let frames = seen.lock().unwrap();
            assert_eq!(frames.len(), 1, "sent whole at exactly the cap");
            assert_eq!(frames[0], exact, "the measured frame is the sent frame");
        }
        seen.lock().unwrap().clear();

        let sent = next_whole_frame(&link);
        let cap = sent.len() - 1;
        let bare = serde_json::to_string(&ClientFrame::InstallDeployment {
            corr: link.next_corr.load(Ordering::Relaxed),
            events: install_events(),
            operation_reference: Some(7),
        })
        .unwrap();
        assert!(
            bare.len() <= cap,
            "precondition: only the marker breaks the cap"
        );
        let reply = link
            .install_deployment_sized(install_events(), Some(7), cap, None)
            .await
            .unwrap();
        assert_eq!(reply.status, 200, "the sliced install completes");
        let frames = seen.lock().unwrap().clone();
        assert!(
            frames.len() > 1,
            "one byte over once the marker is added: sliced"
        );
        let mut joined = String::new();
        for (i, f) in frames.iter().enumerate() {
            assert!(
                f.len() <= cap,
                "slice {i} of {} bytes exceeds cap {cap}",
                f.len()
            );
            assert!(nano_falcon_protocol::decode_frame_internal_work(f));
            let v: Value = serde_json::from_str(f).unwrap();
            assert_eq!(v["seq"].as_u64(), Some(i as u64));
            assert_eq!(v["last"].as_bool(), Some(i + 1 == frames.len()));
            joined.push_str(v["bytes"].as_str().unwrap());
        }
        assert_eq!(joined, serde_json::to_string(&install_events()).unwrap());
    }

    /// #4575 (R9319, R9356): the size check measures a frame with BOTH marks:
    /// it fits at exactly the cap and not one byte over, although the frame
    /// with either mark alone would. (An install frame is never a client's
    /// command, so `internalOrigin` is not added to it and only `internalWork`
    /// widens it; `install_size_preflight_measures_the_frame_as_sent`.)
    #[tokio::test]
    async fn the_size_check_measures_both_marks() {
        use nano_falcon_protocol::{INTERNAL_MEMBER, INTERNAL_WORK_MEMBER};
        nano_server_storage::caller_scope::continuation(async {
            let frame = ClientFrame::BroadcastSignal {
                corr: 1,
                signal_name: "go".into(),
                variables: None,
                only_partitions: vec![1],
                operation_reference: None,
                signal_key: Some("7".into()),
            };
            let sent = encode_outbound(&frame);
            let bare = serde_json::to_string(&frame).unwrap();
            let marks = format!(r#","{INTERNAL_MEMBER}":true,"{INTERNAL_WORK_MEMBER}":true"#);
            assert_eq!(sent.len(), bare.len() + marks.len(), "{sent}");
            let len = sent.len();
            assert_eq!(encode_within(&frame, len), Ok(sent), "exactly the cap");
            assert_eq!(encode_within(&frame, len - 1), Err(len), "one byte over");
        })
        .await;
    }

    /// #4575 (R9335, R9356): the two marks have separate jobs. `internalWork`
    /// (strict-enforcement exemption) is opt-in: only an explicit continuation
    /// carries it, never unscoped work, a client's or an operator's command, a
    /// bare spawn that lost the client's scope, or cleared internal work.
    /// `internalOrigin` (never shed) is on everything but a client's command.
    #[tokio::test]
    async fn only_an_explicit_continuation_is_sent_with_internal_work() {
        use nano_server_storage::caller_scope::{continuation, ingress, internal};
        /// `(internalOrigin, internalWork)` of one forwarded broadcast.
        async fn marks() -> (bool, bool) {
            let (link, seen) = recording_link();
            let measured = encode_outbound(&ClientFrame::BroadcastSignal {
                corr: link.next_corr.load(Ordering::Relaxed),
                signal_name: "go".into(),
                variables: None,
                only_partitions: vec![1],
                operation_reference: None,
                signal_key: Some("7".into()),
            });
            link.broadcast_signal("go".into(), None, vec![1], None, Some(7))
                .await
                .unwrap();
            let frames = seen.lock().unwrap();
            assert_eq!(*frames, [measured], "a size check measures what is sent");
            (
                nano_falcon_protocol::decode_frame_origin(&frames[0])
                    .unwrap()
                    .internal,
                nano_falcon_protocol::decode_frame_internal_work(&frames[0]),
            )
        }
        assert_eq!(marks().await, (true, false), "unscoped");
        assert_eq!(ingress(None, marks()).await, (false, false), "client");
        assert_eq!(
            crate::caller::operator_origin(ingress(None, marks())).await,
            (false, false),
            "operator request"
        );
        let bare = ingress(None, async { tokio::spawn(marks()).await.unwrap() }).await;
        assert_eq!(bare, (true, false), "bare spawn from a client path");
        let cleared = ingress(None, internal(marks())).await;
        assert_eq!(cleared, (true, false), "internal work");
        let accepted = ingress(None, continuation(marks())).await;
        assert_eq!(accepted, (true, true), "continuation");
    }

    /// #1582: dropping an in-flight `request_on` future (a caller-side timeout,
    /// a cancelled task, a `select!` loser) must remove its pending-correlation
    /// entry immediately. Otherwise the entry lingers until the inner timeout —
    /// or forever while a stalled socket stays connected — leaking one slot per
    /// abandoned request.
    #[tokio::test]
    async fn dropped_request_future_removes_its_pending_entry() {
        let (out_app, _out_app_rx) = mpsc::channel::<Message>(16);
        let (out_raft, _out_raft_rx) = mpsc::channel::<Message>(16);
        let link = PeerLink {
            out_app,
            pending_app: Arc::new(Mutex::new(HashMap::new())),
            out_raft,
            pending_raft: Arc::new(Mutex::new(HashMap::new())),
            next_corr: Arc::new(AtomicU64::new(1)),
            app_connected: Arc::new(AtomicBool::new(true)),
            raft_connected: Arc::new(AtomicBool::new(true)),
            app_tasks: Arc::new(std::sync::Mutex::new(Vec::new())),
            remote_features: Arc::default(),
        };
        // The stalled peer never answers; the inner deadline is far away, so
        // only the drop of the outer future can clean the entry up.
        let outer = tokio::time::timeout(
            Duration::from_millis(50),
            link.request_within(Duration::from_secs(3600), |corr| {
                ClientFrame::RouteSubscription {
                    corr,
                    event: nanobpmn_engine_core::Event::ProcessInstanceCompleted {
                        instance_key: 1,
                    },
                    operation_reference: None,
                }
            }),
        )
        .await;
        assert!(
            outer.is_err(),
            "the stalled request must still be in flight"
        );
        assert!(
            link.pending_app.lock().await.is_empty(),
            "a dropped request future must not leave a pending correlation behind"
        );
    }

    /// #1582: the request deadline covers OUTBOUND-QUEUE ADMISSION, not just the
    /// response wait. A stalled peer socket whose writer queue is full must fail
    /// the attempt with `Timeout` (so a bounded re-drive retries or drops the
    /// link) instead of parking the caller in `out.send` forever — and the
    /// pending-correlation entry the attempt registered must be cleaned up.
    #[tokio::test]
    async fn full_outbound_queue_fails_the_attempt_within_its_deadline() {
        // Capacity 1, and the receiver is NEVER polled: the first send fills
        // the queue, the second parks on admission.
        let (out_app, _out_app_rx) = mpsc::channel::<Message>(1);
        let (out_raft, _out_raft_rx) = mpsc::channel::<Message>(1);
        let link = PeerLink {
            out_app,
            pending_app: Arc::new(Mutex::new(HashMap::new())),
            out_raft,
            pending_raft: Arc::new(Mutex::new(HashMap::new())),
            next_corr: Arc::new(AtomicU64::new(1)),
            app_connected: Arc::new(AtomicBool::new(true)),
            raft_connected: Arc::new(AtomicBool::new(true)),
            app_tasks: Arc::new(std::sync::Mutex::new(Vec::new())),
            remote_features: Arc::default(),
        };
        let frame = |corr| ClientFrame::RouteSubscription {
            corr,
            event: nanobpmn_engine_core::Event::ProcessInstanceCompleted { instance_key: 1 },
            operation_reference: None,
        };
        // Occupy the single queue slot with an in-flight request (spawned so
        // it actually runs while the test body continues).
        let first = tokio::spawn({
            let link = link.clone();
            async move { link.request_within(Duration::from_secs(3600), frame).await }
        });
        // Let the first request enqueue and park on its (far-away) response.
        let mut parked = false;
        for _ in 0..100 {
            if link.pending_app.lock().await.len() == 1 {
                parked = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            parked,
            "the first request is queued and awaiting a response"
        );

        // The second request cannot even enter the queue; its 50ms deadline
        // must fire on ADMISSION, long before the 3600s response timeout.
        let started = std::time::Instant::now();
        let second = link.request_within(Duration::from_millis(50), frame).await;
        assert!(
            matches!(second, Err(PeerError::NotSent)),
            "a full outbound queue must fail as NotSent (pre-send), got {second:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the admission wait must be bounded by the attempt deadline"
        );
        // Its pending entry is gone (the guard cleaned up on the timeout).
        assert_eq!(
            link.pending_app.lock().await.len(),
            1,
            "only the first (still parked) request may hold a pending entry"
        );

        // Abort the parked request: its future is dropped, so the guard cleans
        // its entry up.
        first.abort();
        let _ = first.await;
        assert!(
            link.pending_app.lock().await.is_empty(),
            "aborting the parked request cleans up its entry too"
        );
    }

    #[tokio::test]
    async fn late_admission_does_not_extend_the_response_deadline() {
        // Capacity 1, pre-filled: admission blocks until a slot drains at ~80%
        // of the deadline; the peer then never answers. One absolute deadline
        // means the attempt ends at ~400ms; separate per-phase budgets would
        // run ~750ms (350ms admission + a fresh 400ms response wait).
        let (out_app, mut out_app_rx) = mpsc::channel::<Message>(1);
        let (out_raft, _out_raft_rx) = mpsc::channel::<Message>(1);
        out_app
            .send(Message::Text("filler".into()))
            .await
            .expect("prefill");
        let link = PeerLink {
            out_app,
            pending_app: Arc::new(Mutex::new(HashMap::new())),
            out_raft,
            pending_raft: Arc::new(Mutex::new(HashMap::new())),
            next_corr: Arc::new(AtomicU64::new(1)),
            app_connected: Arc::new(AtomicBool::new(true)),
            raft_connected: Arc::new(AtomicBool::new(true)),
            app_tasks: Arc::new(std::sync::Mutex::new(Vec::new())),
            remote_features: Arc::default(),
        };
        let frame = |corr| ClientFrame::RouteSubscription {
            corr,
            event: nanobpmn_engine_core::Event::ProcessInstanceCompleted { instance_key: 1 },
            operation_reference: None,
        };
        let timeout = Duration::from_millis(400);
        let drain = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(350)).await;
            let _ = out_app_rx.recv().await;
            // Keep the receiver alive and never answer.
            tokio::time::sleep(Duration::from_secs(3600)).await;
            drop(out_app_rx);
        });
        let started = tokio::time::Instant::now();
        let res = link.request_within(timeout, frame).await;
        let elapsed = started.elapsed();
        assert!(matches!(res, Err(PeerError::Timeout)), "got {res:?}");
        assert!(
            elapsed < Duration::from_millis(650),
            "admission + response must share ONE deadline, took {elapsed:?}"
        );
        drain.abort();
    }

    fn cluster_tls_fixture(name: &str) -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../nano-server-net/tests/fixtures/cluster-tls")
            .join(name)
    }

    fn cluster_tls_paths(who: &str) -> nano_server_net::cluster_tls::ClusterTlsPaths {
        nano_server_net::cluster_tls::ClusterTlsPaths {
            cert: Some(cluster_tls_fixture(&format!("{who}.pem"))),
            key: Some(cluster_tls_fixture(&format!("{who}.key"))),
            ca: Some(cluster_tls_fixture("ca.pem")),
        }
    }

    #[test]
    fn select_connector_refuses_plaintext_when_cluster_tls_is_configured() {
        let tls =
            nano_server_net::cluster_tls::client_config(&cluster_tls_paths("client")).unwrap();
        assert!(matches!(
            select_connector("ws://10.0.0.2:8080/cluster", Some(tls.clone())),
            Err(PeerError::Local(_))
        ));
        // The refusal never echoes the URL, which may carry credentials.
        match select_connector(
            "ws://user:pw@10.0.0.2:8080/cluster?token=s3cret",
            Some(tls.clone()),
        ) {
            Err(PeerError::Local(msg)) => {
                assert!(
                    !msg.contains("pw") && !msg.contains("s3cret") && !msg.contains("10.0.0.2"),
                    "{msg}"
                );
            }
            _ => panic!("expected refusal"),
        }
        assert!(matches!(
            select_connector("wss://node:443/cluster", Some(tls)),
            Ok(tokio_tungstenite::Connector::Rustls(_))
        ));
        assert!(matches!(
            select_connector("ws://10.0.0.2:8080/cluster", None),
            Ok(tokio_tungstenite::Connector::Plain)
        ));
        assert!(matches!(
            select_connector("wss://node:443/cluster", None),
            Ok(tokio_tungstenite::Connector::Rustls(_))
        ));
    }

    /// A `wss://` peer link over mutual TLS carries frames end to end, and a
    /// peer whose certificate is not from the cluster CA never gets a socket
    /// (issue #2302).
    #[tokio::test]
    async fn cluster_ws_dials_over_mutual_tls() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
        let server = nano_server_net::cluster_tls::server_config(&cluster_tls_paths("node"))
            .unwrap()
            .unwrap();
        let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = tcp.local_addr().unwrap().port();
        let acceptor = tokio_rustls::TlsAcceptor::from(server);
        tokio::spawn(async move {
            while let Ok((stream, _)) = tcp.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(stream).await else {
                        return;
                    };
                    let Ok(mut ws) = tokio_tungstenite::accept_async(tls).await else {
                        return;
                    };
                    while let Some(Ok(msg)) = ws.next().await {
                        if msg.is_text() && ws.send(msg).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let url = format!("wss://localhost:{port}/cluster");
        let good =
            nano_server_net::cluster_tls::client_config(&cluster_tls_paths("client")).unwrap();
        // Every wait is bounded (issue #2422): a handshake or echo that never
        // completes fails this test instead of hanging the suite.
        let bound = std::time::Duration::from_secs(10);
        let (mut ws, _) = tokio::time::timeout(
            bound,
            connect_cluster_ws(
                url.as_str().into_client_request().unwrap(),
                select_connector(&url, Some(good)).unwrap(),
            ),
        )
        .await
        .expect("mutual-TLS dial within bound")
        .unwrap();
        tokio::time::timeout(bound, ws.send(Message::Text("ping".into())))
            .await
            .expect("send within bound")
            .unwrap();
        let echoed = tokio::time::timeout(bound, ws.next())
            .await
            .expect("echo within bound")
            .unwrap()
            .unwrap();
        assert_eq!(echoed.into_text().unwrap().as_str(), "ping");

        let rogue = nano_server_net::cluster_tls::client_config(
            &nano_server_net::cluster_tls::ClusterTlsPaths {
                ca: Some(cluster_tls_fixture("ca.pem")),
                ..cluster_tls_paths("rogue")
            },
        )
        .unwrap();
        let refused = tokio::time::timeout(
            bound,
            connect_cluster_ws(
                url.as_str().into_client_request().unwrap(),
                select_connector(&url, Some(rogue)).unwrap(),
            ),
        )
        .await
        .expect("rogue dial resolves within bound");
        assert!(
            refused.is_err(),
            "a rogue client certificate must not open a peer link"
        );
    }

    /// A configured peer URL's credentials never reach an error message.
    #[test]
    fn ws_url_error_redacts_peer_credentials() {
        let err = ws_url("http://alice:hunter2@host:65000/?token=s3cr3t", false)
            .unwrap_err()
            .to_string();
        assert!(!err.contains("hunter2") && !err.contains("alice"), "{err}");
        assert!(!err.contains("s3cr3t"), "{err}");
        assert!(err.contains("host:65000"), "{err}");
    }

    /// #3590 review: every local setup failure (never dialled) is
    /// [`PeerError::Local`], which neither proves the peer answered nor that
    /// it is unreachable, so a fail-closed liveness probe refuses on it.
    #[test]
    fn local_setup_failures_never_prove_a_peer_unreachable() {
        let underivable = ws_url("http://host:65000", false).unwrap_err();
        assert!(matches!(underivable, PeerError::Local(_)), "{underivable}");
        let tls =
            nano_server_net::cluster_tls::client_config(&cluster_tls_paths("client")).unwrap();
        let plaintext = select_connector("ws://10.0.0.2:8080/cluster", Some(tls))
            .err()
            .expect("plaintext refused");
        assert!(matches!(plaintext, PeerError::Local(_)), "{plaintext}");
        for e in [
            underivable,
            plaintext,
            PeerError::Local("bad header".into()),
        ] {
            assert!(!e.proves_unreachable(), "{e}");
            assert!(!e.peer_answered(), "{e}");
        }
        assert!(!PeerError::Refused("x".into()).proves_unreachable());
        for e in [
            PeerError::Connect("x".into()),
            PeerError::Closed,
            PeerError::Timeout,
            PeerError::NotSent,
        ] {
            assert!(e.proves_unreachable(), "{e}");
        }
    }

    #[test]
    fn ws_url_maps_scheme_and_appends_path() {
        let url = |u: &str| ws_url(u, false).unwrap();
        // #2674: peers dial the derived internal cluster port, never the public one.
        assert_eq!(url("http://10.0.0.2:8080"), "ws://10.0.0.2:9080/cluster");
        assert_eq!(url("http://10.0.0.2:8080/"), "ws://10.0.0.2:9080/cluster");
        assert_eq!(url("host:9000"), "ws://host:10000/cluster");
        assert!(ws_url("http://host:65000", false).is_err());
        assert!(ws_url("http://host:65000", true).is_err());
        // Implicit port 80 is kept, not silently switched to 443.
        assert_eq!(
            ws_url("http://node-a", true).unwrap(),
            "wss://node-a:1080/cluster"
        );
    }

    /// The internal WS scheme follows the cluster transport, never the public
    /// URL's scheme: native public HTTPS with cluster TLS off dials plaintext
    /// (the internal listener is plaintext then), and cluster TLS on dials TLS
    /// for a plaintext public URL.
    #[test]
    fn ws_url_scheme_follows_the_cluster_transport_not_the_public_scheme() {
        for (base, tls, want) in [
            ("https://node:8443", false, "ws://node:9443/cluster"),
            ("HTTPS://node:8443", false, "ws://node:9443/cluster"),
            ("https://node", false, "ws://node:1443/cluster"),
            ("https://node:8443", true, "wss://node:9443/cluster"),
            ("http://node:8080", true, "wss://node:9080/cluster"),
            ("HTTP://node:8080", true, "wss://node:9080/cluster"),
            ("node:8080", true, "wss://node:9080/cluster"),
            ("http://node:8080", false, "ws://node:9080/cluster"),
        ] {
            assert_eq!(ws_url(base, tls).unwrap(), want, "{base} tls={tls}");
            assert_eq!(
                raft_ws_url(base, tls).unwrap(),
                format!("{want}?raft=1"),
                "{base} tls={tls}"
            );
        }
    }

    /// #3590 review: an app handshake that succeeded followed by a failed
    /// Raft-lane dial (or a failed plaintext fallback after an answered TLS
    /// attempt) must keep the proof that the peer answered.
    #[test]
    fn answered_evidence_survives_a_later_dial_failure() {
        let raft_failed = PeerLink::after_app_handshake(PeerError::Connect("refused".into()));
        assert!(raft_failed.peer_answered(), "{raft_failed}");
        let refused = PeerLink::after_app_handshake(PeerError::Refused("x".into()));
        assert!(refused.peer_answered());
        let kept = PeerLink::keep_answered(
            PeerError::Refused("tls answered".into()),
            Err(PeerError::Connect("plaintext dead".into())),
        );
        assert!(matches!(kept, Err(ref e) if e.peer_answered()));
        let dead = PeerLink::keep_answered(
            PeerError::Connect("tls dead".into()),
            Err(PeerError::Connect("plaintext dead".into())),
        );
        assert!(matches!(dead, Err(ref e) if !e.peer_answered()));
        let answered_later = PeerLink::keep_answered(
            PeerError::Connect("tls dead".into()),
            Err(PeerError::Refused("plaintext answered".into())),
        );
        assert!(matches!(answered_later, Err(ref e) if e.peer_answered()));
    }

    /// A forwarded request to an unreachable peer fails cleanly (connect error),
    /// never hangs.
    #[tokio::test]
    async fn peer_link_connect_failure_is_reported() {
        // Port 1 is privileged/unused — connect must fail, not hang.
        let err = PeerLink::connect("http://127.0.0.1:1").await;
        assert!(matches!(err, Err(PeerError::Connect(_))));
    }

    /// #3590 review: a peer that ANSWERS the handshake with an HTTP rejection
    /// is alive ([`PeerError::Refused`], `peer_answered`), unlike a peer
    /// that cannot be reached at all, so a fail-closed liveness probe never
    /// mistakes a refusing voter for a lost one.
    #[tokio::test]
    async fn an_http_refusal_is_an_answer_and_a_dead_port_is_not() {
        let resp = tokio_tungstenite::tungstenite::http::Response::builder()
            .status(409)
            .body(Some(b"version boundary".to_vec()))
            .expect("response");
        let refused = connect_error(tokio_tungstenite::tungstenite::Error::Http(Box::new(resp)));
        let tls_io = connect_error(tokio_tungstenite::tungstenite::Error::Io(
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                nano_server_net::cluster_tls::rustls::Error::InvalidCertificate(
                    nano_server_net::cluster_tls::rustls::CertificateError::UnknownIssuer,
                ),
            ),
        ));
        assert!(
            tls_io.peer_answered(),
            "a TLS cert rejection proves the voter answered: {tls_io:?}"
        );
        let plain_io = connect_error(tokio_tungstenite::tungstenite::Error::Io(
            std::io::ErrorKind::ConnectionRefused.into(),
        ));
        assert!(
            !plain_io.peer_answered(),
            "a TCP refusal is unreachability: {plain_io:?}"
        );
        assert!(matches!(&refused, PeerError::Refused(m) if m.contains("version boundary")));
        assert!(refused.peer_answered());
        let dead = PeerLink::connect("http://127.0.0.1:1")
            .await
            .err()
            .expect("port 1 refuses");
        assert!(!dead.peer_answered(), "{dead}");
        for e in [PeerError::Closed, PeerError::Timeout, PeerError::NotSent] {
            assert!(!e.peer_answered());
        }
    }

    /// #3529 review: the follower read-index probe rides the RAFT lane, so
    /// it is served even while the leader's app socket reader is awaiting
    /// the forwarded `deleteHistory` that issued it (a self-deadlock on the
    /// app lane). It must work with the app lane down and never touch it.
    #[tokio::test]
    async fn raft_read_index_rides_the_raft_lane() {
        let (out_app, mut rx_app) = mpsc::channel::<Message>(4);
        let (out_raft, mut rx_raft) = mpsc::channel::<Message>(4);
        let mut link = stalled_link();
        link.out_app = out_app;
        link.out_raft = out_raft;
        link.app_connected.store(false, Ordering::Relaxed);

        let probe =
            tokio::spawn(async move { link.raft_read_index(3, Duration::from_millis(20)).await });
        let queued = tokio::time::timeout(Duration::from_secs(5), rx_raft.recv())
            .await
            .expect("the probe must be queued on the raft lane promptly");
        probe.abort();
        let Some(Message::Text(txt)) = queued else {
            panic!("the probe must be a text frame on the raft lane");
        };
        let frame: ClientFrame = serde_json::from_str(&txt).expect("decodes");
        assert!(matches!(
            frame,
            ClientFrame::RaftReadIndex { partition: 3, .. }
        ));
        assert!(rx_app.try_recv().is_err(), "the app lane is never used");
    }

    fn stalled_link() -> PeerLink {
        let (out_app, _rx) = mpsc::channel::<Message>(1);
        let (out_raft, _rx2) = mpsc::channel::<Message>(1);
        PeerLink {
            out_app,
            pending_app: Arc::new(Mutex::new(HashMap::new())),
            out_raft,
            pending_raft: Arc::new(Mutex::new(HashMap::new())),
            next_corr: Arc::new(AtomicU64::new(1)),
            app_connected: Arc::new(AtomicBool::new(true)),
            raft_connected: Arc::new(AtomicBool::new(true)),
            app_tasks: Arc::new(std::sync::Mutex::new(Vec::new())),
            remote_features: Arc::default(),
        }
    }

    /// #1582: an abandoned (timed-out) attempt evicts the connected-but-stalled
    /// link it used, so the next `link()` cannot hand the same stalled socket
    /// back; but it must never evict a different, fresher link.
    #[tokio::test]
    async fn drop_link_if_same_evicts_only_the_used_link() {
        let peers = peers_with_dead_peer();
        let stalled = stalled_link();
        peers.links.lock().await.insert(1, stalled.clone());
        assert!(peers.cached_live_link(1).await.is_some());
        peers.drop_link_if_same(1, &stalled).await;
        assert!(
            peers.cached_live_link(1).await.is_none(),
            "the stalled link must be evicted"
        );

        let fresh = stalled_link();
        peers.links.lock().await.insert(1, fresh.clone());
        peers.drop_link_if_same(1, &stalled).await;
        let kept = peers.cached_live_link(1).await.expect("fresh link kept");
        assert!(kept.same_connection(&fresh));
    }

    /// #1582: retiring an abandoned link tears down its APP lane (tasks
    /// aborted, app waiters failed) so re-drives cannot accumulate stalled
    /// tasks — but a stalled app request must leave active Raft requests and
    /// the link's connected state intact.
    #[tokio::test]
    async fn drop_link_if_same_retires_app_lane_but_keeps_raft_intact() {
        let peers = peers_with_dead_peer();
        let stalled = stalled_link();
        let task = tokio::spawn(std::future::pending::<()>());
        stalled.app_tasks.lock().unwrap().push(task.abort_handle());
        let (tx_app, rx_app) = tokio::sync::oneshot::channel();
        let (tx_raft, mut rx_raft) = tokio::sync::oneshot::channel();
        stalled.pending_app.lock().await.insert(7, tx_app);
        stalled.pending_raft.lock().await.insert(8, tx_raft);
        peers.links.lock().await.insert(1, stalled.clone());

        peers.drop_link_if_same(1, &stalled).await;

        assert!(
            task.await.unwrap_err().is_cancelled(),
            "app socket task aborted"
        );
        assert_eq!(rx_app.await.unwrap().status, 502);
        assert!(stalled.app_tasks.lock().unwrap().is_empty());
        // Raft lane untouched: its waiter is still pending, not failed.
        assert!(matches!(
            rx_raft.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert!(stalled.pending_raft.lock().await.contains_key(&8));
        assert!(stalled.is_raft_connected(), "raft lane stays usable");
        assert!(!stalled.is_app_connected(), "app lane retired");
    }

    /// After an app-lane retirement, replication must keep using the retired
    /// link's healthy Raft lane WITHOUT redialing the app socket: node 1 is a
    /// dead port here, so any dial would fail (#1582).
    #[tokio::test]
    async fn raft_link_reuses_retired_raft_lane_without_redialing() {
        let peers = peers_with_dead_peer();
        let stalled = stalled_link();
        peers.links.lock().await.insert(1, stalled.clone());
        peers.drop_link_if_same(1, &stalled).await;

        let raft = peers.raft_link(1).await.expect("retired raft lane reused");
        assert!(raft.same_connection(&stalled));
        // The app path still redials (and fails against the dead port).
        assert!(peers.link(1).await.is_err());
    }

    /// #1582: an app-reader EOF marks only the APP lane down. The cached link's
    /// healthy Raft lane must still serve replication without any redial (the
    /// peer port is dead, so a redial would fail), even after an app-path
    /// lookup evicts the link from the app cache.
    #[tokio::test]
    async fn app_lane_eof_keeps_raft_lane_usable() {
        let peers = peers_with_dead_peer();
        let link = stalled_link();
        peers.links.lock().await.insert(1, link.clone());
        link.app_connected.store(false, Ordering::Relaxed); // app reader saw EOF

        assert!(link.is_raft_connected());
        assert!(!link.is_connected());
        let raft = peers.raft_link(1).await.expect("cached raft lane reused");
        assert!(raft.same_connection(&link));
        // App path evicts the link and redials (fails against the dead port)...
        assert!(peers.link(1).await.is_err());
        // ...but the healthy Raft lane survives the eviction.
        let raft = peers.raft_link(1).await.expect("evicted raft lane kept");
        assert!(raft.same_connection(&link));
        assert!(!link.is_app_connected());
    }

    /// #1582: the synthetic link-closed reply is recognised as an ambiguous
    /// outcome; a genuine peer 502 is not.
    #[test]
    fn link_closed_result_is_classified() {
        assert!(is_link_closed_result(&link_closed_result()));
        assert!(!is_link_closed_result(&PeerResult {
            status: 502,
            body: Some(Value::String("bad gateway".into())),
        }));
        assert!(!is_link_closed_result(&PeerResult {
            status: 503,
            body: Some(Value::String(LINK_CLOSED_BODY.into())),
        }));
    }

    /// #1931: a lane closing mid-request reaches callers as a retryable
    /// transport error (503), not an `Ok` 502 that bypasses the mapping;
    /// genuine peer replies (including a real 502) pass through untouched.
    #[test]
    fn link_closed_reply_surfaces_as_retryable_closed_error() {
        let e = classify_reply(link_closed_result()).expect_err("link-closed is a transport error");
        assert!(matches!(e, PeerError::Closed));
        assert_eq!(e.http_status(), 503);
        let real = PeerResult {
            status: 502,
            body: Some(Value::String("bad gateway".into())),
        };
        assert_eq!(classify_reply(real).map(|r| r.status).ok(), Some(502));
    }

    /// A partially-built link (first socket dialed, second failed/cancelled)
    /// must abort the first socket's tasks rather than leak them (#1582).
    #[tokio::test]
    async fn abort_on_drop_aborts_unless_disarmed() {
        let leaked = tokio::spawn(std::future::pending::<()>());
        drop(AbortOnDrop(Some(vec![leaked.abort_handle()])));
        assert!(leaked.await.unwrap_err().is_cancelled());

        let kept = tokio::spawn(std::future::pending::<()>());
        let handles = AbortOnDrop(Some(vec![kept.abort_handle()])).disarm();
        tokio::task::yield_now().await;
        assert!(!kept.is_finished());
        for h in handles {
            h.abort();
        }
    }

    /// A single-node cluster has no peers, so `PeerSet` is inert.
    #[tokio::test]
    async fn peer_set_single_node_has_no_peers() {
        let peers = PeerSet::new(crate::cluster::Topology::single(1));
        assert!(!peers.has_peers());
        assert!(
            peers.link(0).await.is_err(),
            "single node has no peer to dial"
        );
    }

    /// A connected link whose peer advertised `features` (no real socket).
    fn fake_link(features: &[&str]) -> PeerLink {
        let (out_app, _) = mpsc::channel::<Message>(1);
        let (out_raft, _) = mpsc::channel::<Message>(1);
        PeerLink {
            out_app,
            pending_app: Arc::new(Mutex::new(HashMap::new())),
            out_raft,
            pending_raft: Arc::new(Mutex::new(HashMap::new())),
            next_corr: Arc::new(AtomicU64::new(1)),
            app_connected: Arc::new(AtomicBool::new(true)),
            raft_connected: Arc::new(AtomicBool::new(true)),
            app_tasks: Arc::new(std::sync::Mutex::new(Vec::new())),
            remote_features: Arc::new(features.iter().map(|f| f.to_string()).collect()),
        }
    }

    /// #1661: a legacy link published into the caches by a dial that raced a
    /// requirement update (so the prune in `require_feature` missed it) must
    /// never be handed out — every cache admission (app `link`, Raft
    /// `raft_link`, retired-Raft fallback) revalidates against the CURRENT
    /// requirements, so the stale-requirement publication window is closed.
    #[tokio::test]
    async fn cached_legacy_link_is_never_admitted_after_requirement_race() {
        const F: &str = nano_falcon_protocol::cluster_join::FEATURE_REPLICATED_LENIENT_COMPLETION;
        for retired in [false, true] {
            let peers = peers_with_dead_peer();
            if retired {
                peers.retired_raft.lock().await.insert(1, fake_link(&[]));
            } else {
                peers.links.lock().await.insert(1, fake_link(&[]));
            }
            // The racing dial's publication landed AFTER the prune: model it
            // by recording the requirement without pruning.
            peers
                .required_features
                .send_modify(|required| required.push(F));
            assert!(
                peers.raft_link(1).await.is_err(),
                "raft_link must not admit a legacy link (retired={retired})"
            );
            assert!(
                peers.link(1).await.is_err(),
                "link must not admit a legacy link (retired={retired})"
            );
        }
        // A supporting cached link is still admitted.
        let peers = peers_with_dead_peer();
        peers.links.lock().await.insert(1, fake_link(&[F]));
        peers.require_feature(F).await;
        assert!(peers.raft_link(1).await.is_ok());
        assert!(peers.link(1).await.is_ok());
    }

    /// #2614 rolling upgrade: a variables-bearing `failJob` is never forwarded
    /// to an owner that does not advertise failure variables (it would ack
    /// without the write) — refused pre-send as retryable `NotSent`. A bare
    /// failure is unaffected (it reaches the link, whose closed lane fails).
    #[tokio::test]
    async fn fail_job_with_variables_is_not_forwarded_to_a_legacy_owner() {
        use nano_falcon_protocol::cluster_join::FEATURE_FAIL_JOB_VARIABLES as F;
        let peers = peers_with_dead_peer();
        peers.seed_link_with_features(1, &[]).await;
        let link = peers.link(1).await.expect("seeded link");
        let mut vars = serde_json::Map::new();
        vars.insert("x".into(), Value::from(1));
        let err = link
            .fail_job("1".into(), None, 1, String::new(), 0, Some(vars.clone()))
            .await
            .expect_err("legacy owner must be refused");
        assert!(matches!(err, PeerError::NotSent), "{err}");
        assert!(!err.outcome_unknown());

        // An empty map is a bare failure: no capability needed.
        let err = link
            .fail_job(
                "1".into(),
                None,
                1,
                String::new(),
                0,
                Some(serde_json::Map::new()),
            )
            .await
            .expect_err("closed seeded lane");
        let _ = err;

        // A peer advertising the feature is not refused by the gate.
        let peers = peers_with_dead_peer();
        peers.seed_link_with_features(1, &[F]).await;
        let link = peers.link(1).await.expect("seeded link");
        assert!(link.supports(F));
    }

    /// #3620 item 1: an unreachable OBSERVER never blocks the per-request
    /// capability admission (`all_peers_support`), while an unreachable voter
    /// still does. Red before the fix: node 2 (the observer) was dialed and
    /// counted as unsupported.
    #[tokio::test]
    async fn unreachable_observer_does_not_block_capability_admission() {
        const F: &str = "some-feature";
        let topology = |observers: Vec<u32>| {
            crate::cluster::Topology::genesis(crate::cluster::ClusterSettings {
                node_id: 0,
                peers: vec![
                    "http://self-unused".to_string(),
                    "http://127.0.0.1:1".to_string(),
                    "http://127.0.0.1:1".to_string(),
                ],
                num_partitions: 4,
                replication_factor: 2,
                observers,
            })
        };
        // Voter 1 supports F; observer 2 is unreachable (dead port).
        let peers = PeerSet::new(topology(vec![2]));
        peers.seed_link_with_features(1, &[F]).await;
        peers.fail_node(2).await;
        assert!(
            peers.all_peers_support(F).await,
            "an unreachable observer must not gate gateway writes"
        );
        // The same node as a VOTER still gates.
        let peers = PeerSet::new(topology(Vec::new()));
        peers.seed_link_with_features(1, &[F]).await;
        peers.fail_node(2).await;
        assert!(!peers.all_peers_support(F).await);
        // Compatibility is enforced on the observer's rejoin instead: once
        // required, a cached observer link lacking F is never handed out.
        let peers = PeerSet::new(topology(vec![2]));
        peers.seed_link_with_features(1, &[F]).await;
        peers.seed_link_with_features(2, &[]).await;
        peers.require_feature(F).await;
        assert!(peers.link(2).await.is_err());
    }

    /// #3620 review: the per-member envelope gate (the batcher's
    /// `peer_supports`, which decides whether caller attribution, deadlines,
    /// … stay in an entry) must treat observers exactly as the gateway's
    /// admission (`all_peers_support`) does. Red before the fix: an unlinked
    /// observer answered `false` there, so a write the gateway admitted was
    /// stripped of its caller — and the engine then skipped the permission
    /// check as internal work.
    #[tokio::test]
    async fn envelope_gate_agrees_with_admission_on_observers() {
        const F: &str = "some-feature";
        let topology = |observers: Vec<u32>| {
            crate::cluster::Topology::genesis(crate::cluster::ClusterSettings {
                node_id: 0,
                peers: vec![
                    "http://self-unused".to_string(),
                    "http://127.0.0.1:1".to_string(),
                    "http://127.0.0.1:1".to_string(),
                ],
                num_partitions: 4,
                replication_factor: 2,
                observers,
            })
        };
        // Observer 2: unlinked, or linked without F — never gates.
        for linked in [false, true] {
            let peers = PeerSet::new(topology(vec![2]));
            peers.seed_link_with_features(1, &[F]).await;
            if linked {
                peers.seed_link_with_features(2, &[]).await;
            }
            assert!(peers.all_peers_support(F).await);
            for id in [1, 2] {
                assert!(
                    peers.member_gate_supports(id, F).await,
                    "member {id} (observer linked={linked}) must not gate envelopes"
                );
            }
        }
        // The same node as a VOTER without a link still gates.
        let peers = PeerSet::new(topology(Vec::new()));
        peers.seed_link_with_features(1, &[F]).await;
        assert!(!peers.member_gate_supports(2, F).await);
        assert!(peers.member_gate_supports(1, F).await);
    }

    /// #3620 item 3: the best-effort digest sends never await writer-queue
    /// capacity, so a stalled observer app lane (full queue, nobody draining)
    /// cannot stall the voters' clock loop.
    #[tokio::test]
    async fn digest_send_to_a_stalled_app_lane_does_not_block() {
        let (out_app, _rx_kept_undrained) = mpsc::channel::<Message>(1);
        let mut link = fake_link(&[]);
        link.out_app = out_app;
        // Fill the queue: the first frame fits, the lane is now stalled.
        assert!(
            link.send_lease_digest(0, vec![(1, 2)], Vec::new(), Vec::new(), 0)
                .await
                .is_ok()
        );
        let sends = async {
            let a = link
                .send_lease_digest(0, vec![(1, 2)], Vec::new(), Vec::new(), 0)
                .await;
            let b = link.send_retirement_digest(0, vec![1]).await;
            let c = link.send_retirement_watermark(0, 1, None).await;
            (a, b, c)
        };
        let (a, b, c) = tokio::time::timeout(std::time::Duration::from_secs(5), sends)
            .await
            .expect("digest sends to a stalled lane must not block");
        assert!(matches!(a, Err(PeerError::Closed)));
        assert!(matches!(b, Err(PeerError::Closed)));
        assert!(matches!(c, Err(PeerError::Closed)));
    }

    /// Two-node topology whose peer node 1 points at a dead port, for exercising
    /// the reachability circuit-breaker without a live peer.
    fn peers_with_dead_peer() -> PeerSet {
        PeerSet::new(crate::cluster::Topology::genesis(
            crate::cluster::ClusterSettings {
                node_id: 0,
                // Port 1 is unused → connect refuses fast (ECONNREFUSED).
                peers: vec![
                    "http://self-unused".to_string(),
                    "http://127.0.0.1:1".to_string(),
                ],
                num_partitions: 4,
                replication_factor: 1,
                observers: Vec::new(),
            },
        ))
    }

    /// The first dial to a dead peer really dials (and fails); an immediate second
    /// dial is fast-failed by the open circuit — no redial — so a survivor cannot
    /// storm a dead peer with reconnects. The two errors are distinguishable: a
    /// real connect failure vs. the circuit-open short-circuit.
    #[tokio::test]
    async fn breaker_fast_fails_repeated_dials_to_a_dead_peer() {
        let peers = peers_with_dead_peer();

        let first_msg = match peers.link(1).await {
            Ok(_) => panic!("dead peer: first dial must fail"),
            Err(e) => e.to_string(),
        };
        assert!(
            !first_msg.contains("circuit-open"),
            "first call must actually dial, got: {first_msg}"
        );

        let second_msg = match peers.link(1).await {
            Ok(_) => panic!("dead peer: second dial must fail"),
            Err(e) => e.to_string(),
        };
        assert!(
            second_msg.contains("circuit-open"),
            "second call within cooldown must short-circuit, got: {second_msg}"
        );
    }

    /// #3590: a promotion liveness probe never reads the breaker's cooldown as
    /// a verdict. With the circuit open, `link` short-circuits but
    /// `link_fresh_probe` dials again on every consecutive call.
    #[tokio::test]
    async fn fresh_probe_dials_through_an_open_breaker() {
        let peers = peers_with_dead_peer();
        assert!(peers.link(1).await.is_err(), "arm the breaker");
        for _ in 0..3 {
            let msg = match peers.link_fresh_probe(1).await {
                Ok(_) => panic!("dead peer: probe must fail"),
                Err(e) => e.to_string(),
            };
            assert!(
                !msg.contains("circuit-open"),
                "a fresh probe must really dial, got: {msg}"
            );
        }
        let gated = match peers.link(1).await {
            Ok(_) => panic!("dead peer: link must fail"),
            Err(e) => e.to_string(),
        };
        assert!(gated.contains("circuit-open"), "breaker still gates link");
    }

    /// #3590: a promotion liveness probe never answers from the link cache. A
    /// cached link whose flags still read connected (a voter host that lost
    /// power without a FIN/RST) must not count as a current answer: the probe
    /// dials the now-unreachable voter and fails, and leaves the cache alone.
    #[tokio::test]
    async fn fresh_probe_ignores_a_cached_stalled_link() {
        let peers = peers_with_dead_peer();
        let stalled = stalled_link();
        peers.links.lock().await.insert(1, stalled.clone());
        match peers.link_fresh_probe(1).await {
            Ok(_) => panic!("unreachable voter: the cached link must not answer the probe"),
            Err(e) => assert!(e.proves_unreachable(), "{e}"),
        }
        let kept = peers.cached_live_link(1).await.expect("cache untouched");
        assert!(kept.same_connection(&stalled));
    }

    /// After the cooldown elapses, exactly one probe dial is admitted again (so a
    /// recovered peer is rediscovered), rather than staying open forever.
    #[tokio::test]
    async fn breaker_reprobes_after_cooldown() {
        let peers = peers_with_dead_peer();

        assert!(peers.link(1).await.is_err(), "arm the breaker");
        let mid = match peers.link(1).await {
            Ok(_) => panic!("mid-cooldown dial must fail"),
            Err(e) => e.to_string(),
        };
        assert!(
            mid.contains("circuit-open"),
            "mid-cooldown call should short-circuit"
        );

        // Past the default cooldown, a probe dial is admitted (and fails for real
        // again, since the peer is still dead) — NOT short-circuited.
        tokio::time::sleep(breaker_cooldown() + Duration::from_millis(100)).await;
        let probe = match peers.link(1).await {
            Ok(_) => panic!("post-cooldown probe dial must fail (peer still dead)"),
            Err(e) => e.to_string(),
        };
        assert!(
            !probe.contains("circuit-open"),
            "post-cooldown call must re-dial, got: {probe}"
        );
    }

    /// A *concurrent burst* of dials to a peer that was still healthy at entry
    /// (breaker empty, so the pre-lock fast path admits everyone) collapses to a
    /// single real dial: the first caller to win the per-peer connect lock dials
    /// and — on failure — marks the peer down, and every other caller in the burst
    /// then re-checks the breaker *under the lock* and short-circuits. Regression
    /// test for the redial storm that occurred when the breaker was checked only
    /// *before* acquiring the connect lock: the whole burst passed the gate before
    /// anyone marked the peer down, so all of them dialled.
    #[tokio::test]
    async fn breaker_collapses_a_concurrent_dial_burst_to_one_dial() {
        let peers = std::sync::Arc::new(peers_with_dead_peer());

        let mut handles = Vec::new();
        for _ in 0..16 {
            let p = std::sync::Arc::clone(&peers);
            handles.push(tokio::spawn(async move {
                p.link(1).await.err().map(|e| e.to_string())
            }));
        }

        let mut real_dials = 0;
        let mut short_circuits = 0;
        for h in handles {
            let msg = h
                .await
                .expect("task panicked")
                .expect("dead peer: every dial must fail");
            if msg.contains("circuit-open") {
                short_circuits += 1;
            } else {
                real_dials += 1;
            }
        }

        assert_eq!(
            real_dials, 1,
            "exactly one caller in the burst may actually dial a dead peer"
        );
        assert_eq!(
            short_circuits, 15,
            "every other caller in the burst must short-circuit under the connect lock"
        );
    }

    /// #1702 (review): a gateway that REFUSES the WebSocket upgrade — the
    /// cluster-secret check or a determinism upgrade boundary — answers HTTP
    /// 409 with a body naming the versions, the boundary, and the
    /// quiesce/upgrade procedure. That body is the only instruction the
    /// joining node's operator gets, so `PeerError::Connect` must carry it,
    /// not just tungstenite's bare `HTTP error: 409 Conflict` Display. This
    /// drives a real `PeerLink` dial against a rejecting gateway (the dialer
    /// tests above only exercise acceptors that return 101).
    #[allow(
        clippy::result_large_err,
        reason = "tungstenite's accept_hdr callback signature fixes the Err type"
    )]
    #[tokio::test]
    async fn a_rejected_dial_reports_the_refusal_body() {
        use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
        use tokio_tungstenite::tungstenite::http::StatusCode;

        const REFUSAL: &str = "no rolling upgrade across determinism boundary v0.0.28: \
                               this node runs v0.0.29, the peer runs v0.0.27 — quiesce \
                               the cluster and upgrade all nodes together";

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let callback = move |_req: &Request, _resp: Response| {
                        let refusal: ErrorResponse =
                            tokio_tungstenite::tungstenite::http::Response::builder()
                                .status(StatusCode::CONFLICT)
                                .body(Some(REFUSAL.to_string()))
                                .expect("a static refusal response builds");
                        Err(refusal)
                    };
                    let _ = tokio_tungstenite::accept_hdr_async(stream, callback).await;
                });
            }
        });

        let err = match PeerLink::connect_as(
            &format!(
                "http://{}:{}",
                addr.ip(),
                nano_server_net::cluster_channel_kernel::advertised_port_for_internal(addr.port())
                    .expect("an ephemeral port lies above the cluster port offset")
            ),
            Some(1),
        )
        .await
        {
            Ok(_) => panic!("a rejecting gateway must fail the dial"),
            Err(e) => e.to_string(),
        };
        for needle in ["409", "0.0.28", "0.0.27", "quiesce"] {
            assert!(
                err.contains(needle),
                "the connect error preserves the refusal's {needle:?}: {err}"
            );
        }
    }
}
