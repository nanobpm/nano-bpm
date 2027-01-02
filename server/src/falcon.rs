//! # The Falcon Protocol
//!
//! Nano's Falcon protocol: a unified, bidirectional, credit-metered WebSocket
//! (§13 of `docs/falcon-design.md`).
//!
//! Named for **Falko Menge**, whose work on system optimisation is the genesis
//! and inspiration for this subsystem. Artists sign their work.
//!
//! One persistent socket per client multiplexes two interaction patterns over a
//! single credit-coordinated window onto the one engine thread:
//!
//! * **demand/push (jobs):** the client `Subscribe`s to a job type with a credit
//!   count; a single server-side dispatcher reacts to `jobs_available`, leases
//!   jobs round-robin across subscribers (reusing the REST activation + off-thread
//!   variable encoding path), and pushes `Job` frames while credits remain. Lease
//!   `deadline` expiry (the existing periodic tick) reclaims any job pushed to a
//!   worker that never completes it — the lease *is* the at-least-once guarantee,
//!   so a dropped socket needs no special handling.
//! * **request/response (writes):** `CreateInstance` / `CompleteJob` / `FailJob`
//!   / `ThrowError` funnel to the same engine command path as the REST handlers,
//!   each answered by a `corr`-correlated `CommandResult`. `CreateInstance` is
//!   metered by a **submission-credit** lane fed from the engine's `processing`
//!   headroom via the existing backpressure controller — under saturation the
//!   server withholds credits and the client stalls intake (no 503, no retry,
//!   no herd). Completing jobs flows unmetered (draining backlog must never be
//!   throttled). `awaitCompletion` becomes an async `InstanceCompleted` frame
//!   rather than a held request. After a reconnect a client can re-request that
//!   outcome with `AwaitInstance` (carrying a `processInstanceKey` it persisted
//!   from the original create), which resolves immediately for an already-terminal
//!   instance since the read model is durable history.
//!
//! The engine core is untouched: this is purely a new ingress to the existing
//! command path and a new consumer of `activate_jobs`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::response::Response;
use axum::routing::get;
use futures_util::SinkExt;
use futures_util::stream::StreamExt;
use nano_server_runtime::activation::RotationCursor;
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::sync::Notify;
use tokio::sync::mpsc;

use crate::ServerImpl;
use crate::journal::{Commit, DurableWait};

/// Per-connection submission-credit window (creates the client may have in flight
/// before it must wait for the server to replenish). Overridable via
/// `NANOBPMN_STREAM_SUBMISSION_WINDOW`.
const DEFAULT_SUBMISSION_WINDOW: i64 = 256;
/// Dispatcher backstop interval (the §8 sweep): re-drains subscriptions to catch
/// jobs predating a subscription or freed by lease expiry, independent of edge
/// `jobs_available` wakes.
const DISPATCH_TICK_MS: u64 = 200;
/// Keepalive cadence on an idle socket.
const HEARTBEAT_MS: u64 = 15_000;
/// Max jobs leased to a single stream per dispatch tick, so a high-credit worker
/// cannot starve its peers between round-robin rotations.
const PER_STREAM_BATCH: usize = 64;
/// Default number of connections serviced concurrently per dispatch pass (see
/// [`dispatch_concurrency`]). Chosen to keep several activation round-trips in
/// flight per partition engine thread so they stay busy, while bounding the
/// High-priority activation load so it cannot crowd out completions.
const DEFAULT_DISPATCH_CONCURRENCY: usize = 64;
/// A connection is reaped as a phantom when no frame (the client's own heartbeat
/// included) has arrived for this long. Three missed client heartbeats: long
/// enough to tolerate a GC pause or a brief network blip, short enough to free a
/// dispatch slot before the 60s job lock would even expire.
const LIVENESS_TIMEOUT_MS: u64 = 3 * HEARTBEAT_MS;
/// How often the reaper scans connections for liveness.
const REAPER_INTERVAL_MS: u64 = 5_000;
/// Default job-lock duration applied when a `Subscribe` omits `timeout` (or sends
/// a non-positive one). A zero lock makes every leased job instantly re-activatable
/// (`deadline == now`), so the dispatcher re-pushes it on the next pass before the
/// worker's completion lands — manifesting as duplicate delivery. Mirrors the SDK's
/// `jobTimeoutMs` default so a lock is always meaningful regardless of the client.
const DEFAULT_JOB_LOCK_MS: u64 = 60_000;
/// Bound on the per-connection outbound frame buffer (slow-consumer guard).
const OUTBOUND_CHANNEL_CAP: usize = 1024;

/// Bound on correlated replies parked waiting for writer room on one
/// connection (#3899). A reader that keeps writing commands but stops reading
/// replies is closed past this bound, never answered by a dropped result.
const REPLY_OVERFLOW_CAP: usize = 4096;

/// Whether `frame` answers a caller's correlated request (#3899) and so must
/// never be dropped by the slow-consumer guard.
fn is_correlated_reply(frame: &ServerFrame) -> bool {
    match frame {
        ServerFrame::CommandResult { corr, .. } => *corr != 0,
        ServerFrame::CommandResultSlice { .. } => true,
        ServerFrame::InstanceCompleted { corr, .. } => *corr != 0,
        _ => false,
    }
}
/// Default global cap on concurrently open public `/falcon` connections
/// (#2302). Overridable via `NANOBPMN_FALCON_MAX_CONNECTIONS`.
const DEFAULT_MAX_CONNECTIONS: usize = 4096;
/// Default per-connection cap on distinct job-type subscriptions (#2302).
/// Overridable via `NANOBPMN_FALCON_MAX_SUBSCRIPTIONS`.
const DEFAULT_MAX_SUBSCRIPTIONS: usize = 256;
/// Default per-connection cap on in-flight `AwaitInstance` /
/// `awaitCompletion` wait tasks (#2302). Overridable via
/// `NANOBPMN_FALCON_MAX_AWAITS`.
const DEFAULT_MAX_AWAITS: usize = 1024;
/// Env override of [`DEFAULT_SUBMISSION_WINDOW`] (documented in
/// `docs/falcon.asyncapi.yaml`'s `x-nano-limits`, pinned by `asyncapi_spec_guard`).
const ENV_SUBMISSION_WINDOW: &str = "NANOBPMN_STREAM_SUBMISSION_WINDOW";
/// Env override of [`LIVENESS_TIMEOUT_MS`].
const ENV_LIVENESS_MS: &str = "NANOBPMN_STREAM_LIVENESS_MS";
/// Env override of [`DEFAULT_MAX_CONNECTIONS`].
const ENV_MAX_CONNECTIONS: &str = "NANOBPMN_FALCON_MAX_CONNECTIONS";
/// Env override of [`DEFAULT_MAX_SUBSCRIPTIONS`].
const ENV_MAX_SUBSCRIPTIONS: &str = "NANOBPMN_FALCON_MAX_SUBSCRIPTIONS";
/// Env override of [`DEFAULT_MAX_AWAITS`].
const ENV_MAX_AWAITS: &str = "NANOBPMN_FALCON_MAX_AWAITS";

/// Resource limits applied to one Falcon channel (#2302).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FalconLimits {
    /// Global cap on concurrently open connections on this channel.
    max_connections: usize,
    /// Per-connection cap on distinct job-type subscriptions.
    max_subscriptions: usize,
    /// Per-connection cap on in-flight completion-wait tasks.
    max_awaits: usize,
    /// Reject a `CreateInstance` sent without a held submission credit.
    enforce_submission_window: bool,
}

impl FalconLimits {
    /// Limits for the public client channel, read from the environment.
    fn client_from_env() -> Self {
        Self {
            max_connections: usize_from_env(ENV_MAX_CONNECTIONS, DEFAULT_MAX_CONNECTIONS),
            max_subscriptions: usize_from_env(ENV_MAX_SUBSCRIPTIONS, DEFAULT_MAX_SUBSCRIPTIONS),
            max_awaits: usize_from_env(ENV_MAX_AWAITS, DEFAULT_MAX_AWAITS),
            enforce_submission_window: true,
        }
    }

    /// Limits for the authenticated intra-cluster channel: a forwarding gateway
    /// multiplexes many clients' traffic over one peer socket, so per-connection
    /// caps would throttle the whole cluster. Peers are trusted (shared secret).
    fn cluster() -> Self {
        Self {
            max_connections: usize::MAX,
            max_subscriptions: usize::MAX,
            max_awaits: tokio::sync::Semaphore::MAX_PERMITS,
            enforce_submission_window: false,
        }
    }
}

fn usize_from_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default)
}

/// Saturating credit addition (#2302): a hostile `JobCredits { n: i64::MAX }`
/// (or repeated grants) must never wrap the counter negative or positive.
fn saturating_credit_add(counter: &AtomicI64, n: i64) {
    counter.update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        cur.saturating_add(n)
    });
}

/// Saturating credit subtraction; returns the value before the subtraction.
fn saturating_credit_sub(counter: &AtomicI64, n: i64) -> i64 {
    counter.update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        cur.saturating_sub(n)
    })
}

/// Whether a `Subscribe` may be admitted: replacing an existing job type's
/// subscription is always allowed; a new type only below the cap.
fn admit_subscription(existing: usize, replaces: bool, cap: usize) -> bool {
    replaces || existing < cap
}

/// Whether a `CreateInstance` may be admitted against the submission window:
/// `before` is the outstanding credit count prior to consuming one.
fn admit_submission(enforced: bool, before: i64) -> bool {
    !enforced || before > 0
}

/// Consumes one submission credit, atomically with the admission check (#2302).
/// Returns the pre-consume count when admitted, or `None` when the enforced
/// window refuses the create. A refused create leaves the counter untouched, so
/// the top-up pass can never observe a transient negative balance and overgrant.
fn consume_submission_credit(counter: &AtomicI64, enforced: bool) -> Option<i64> {
    counter
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
            if admit_submission(enforced, cur) {
                Some(cur.saturating_sub(1))
            } else {
                None
            }
        })
        .ok()
}

/// Whether a new connection may be admitted under the global cap.
fn admit_connection(open: usize, cap: usize) -> bool {
    open < cap
}

/// The connect handshake's frames. The single source of the initial
/// submission grant: exactly `window` credits, carried by `Welcome` alone.
fn welcome_frame(window: i64) -> ServerFrame {
    ServerFrame::Welcome {
        submission_credits: window,
        heartbeat_ms: HEARTBEAT_MS,
    }
}

type ConnId = u64;

/// One round-robin–ordered dispatch target: a live connection and its
/// subscription for a given job type.
type DispatchTarget = (Arc<Connection>, Arc<Subscription>);

// ----------------------------------------------------------------------------
// Frame protocol (tagged union; wire form is camelCase JSON over text frames).
//
// The wire types themselves — `ClientFrame`/`ServerFrame` and their payload
// enums (`Channel`/`ReadKind`/`UserTaskOp`), plus the `/cluster` handshake auth
// constant and secret reader — were extracted into the `nano-falcon-protocol`
// crate (ADR 0064 Phase 2) so the frames-only consumers (`peer`, `raft_net`)
// depend on the wire vocabulary without the `ServerImpl`-driven dispatcher that
// stays below. They are re-exported at this module's root so the handler code
// keeps its unqualified `ClientFrame`/`ServerFrame` paths unchanged.
// ----------------------------------------------------------------------------
pub(crate) use nano_falcon_protocol::*;

// ----------------------------------------------------------------------------
// Registry
// ----------------------------------------------------------------------------

/// A live job-push subscription for one (connection, job type).
struct Subscription {
    worker: String,
    with_lease: bool,
    timeout: u64,
    fetch_variable: Option<Vec<String>>,
    /// Outstanding job-delivery demand: push only while > 0.
    credits: AtomicI64,
    /// The caller the `Subscribe` frame was admitted under (#2800). The
    /// dispatcher activates jobs outside that frame's caller scope, so each
    /// activation (local or peer-pulled) runs scoped to this caller.
    caller: Option<nanobpmn_engine_core::CallerClaims>,
    /// Whether the subscription's tenant scope (`tenantIds` / `tenantFilter`,
    /// #2620) admits the engine's jobs. Every Nano job is owned by
    /// `DEFAULT_TENANT`; a scope that excludes it is never a dispatch target (no
    /// job is leased for it). Fixed at subscribe time for an explicit/`PROVIDED`
    /// scope; re-evaluated before every dispatch pass for an `ASSIGNED` one
    /// (`assigned`), so a membership or policy change while connected takes
    /// effect without a resubscribe.
    serves_tenant: AtomicBool,
    /// The subscription requested the `ASSIGNED` tenant filter (#2620): its
    /// eligibility follows the caller's live tenant memberships.
    assigned: bool,
}

/// One connected client.
struct Connection {
    id: ConnId,
    /// Outbound frames to the socket writer task (bounded).
    tx: mpsc::Sender<ServerFrame>,
    /// Job subscriptions, keyed by job type.
    subs: Mutex<HashMap<String, Arc<Subscription>>>,
    /// Submission credits granted but not yet consumed by a `CreateInstance`.
    submission_outstanding: AtomicI64,
    /// Target submission window this connection is topped up to.
    submission_window: i64,
    /// Bounds the number of in-flight fire-and-forget creates this connection may
    /// have spawned concurrently. A non-await create takes the non-blocking spawn
    /// path only while a permit is free; once `submission_window` creates are in
    /// flight it falls back to the inline commit-wait, bounding the per-socket
    /// balloon of pinned variable payloads to ~one window. Gating on in-flight
    /// count rather than on submission *credit* means a connection whose creation
    /// credits were withheld under server pressure still spawns — so a multiplexed
    /// producer+worker socket never head-of-line-blocks its own job completions
    /// behind a credit-starved create awaiting a Raft commit.
    create_slots: Arc<tokio::sync::Semaphore>,
    /// Bounds in-flight completion-wait tasks on this connection (#2302).
    await_slots: Arc<tokio::sync::Semaphore>,
    /// Channel limits this connection was admitted under (#2302).
    limits: FalconLimits,
    closed: AtomicBool,
    /// Flipped to `true` on teardown (unregister); cancels the connection's
    /// detached completion waits (#2302).
    disconnected: tokio::sync::watch::Sender<bool>,
    /// Flipped to `true` when the peer announces its shutdown; answers the
    /// awaited creates it forwarded (#5138).
    peer_stops: tokio::sync::watch::Sender<bool>,
    /// Set by the dispatcher when it had credited demand but the outbound socket
    /// buffer was full; the writer task clears it and wakes the dispatcher once a
    /// frame drains, so re-dispatch is push-driven instead of waiting for the
    /// backstop tick. Shared (not borrowed via the connection) so the writer task
    /// does not keep the connection's `tx` alive past teardown.
    wants_redispatch: Arc<AtomicBool>,
    /// Wall-clock millis of the last frame received from this client. Updated on
    /// every inbound message (including heartbeats); the reaper closes connections
    /// that fall silent past the liveness deadline.
    last_seen_ms: AtomicU64,
    /// Fired to break the reader loop when the connection is reaped as a phantom.
    shutdown: Notify,
    /// Correlated replies currently waiting for writer room because the
    /// outbound buffer was full when they were sent (#3899). Bounded by
    /// [`REPLY_OVERFLOW_CAP`]; past it the connection is closed rather than a
    /// result dropped.
    reply_overflow: Arc<AtomicUsize>,
}

impl Connection {
    /// Enqueues a server frame. An uncorrelated frame (a push, heartbeat or
    /// credit grant) is dropped if the socket buffer is full (a slow consumer)
    /// or the connection is gone; it is re-sent or self-heals later.
    ///
    /// A correlated reply (`CommandResult` / `CommandResultSlice` /
    /// `InstanceCompleted` with a
    /// non-zero `corr`) is NEVER silently dropped (#3899): the caller is
    /// waiting on it and cannot tell "applied" from "not applied" without it.
    /// On a full buffer it waits for writer room on a detached task; if more
    /// than [`REPLY_OVERFLOW_CAP`] replies are already waiting (a client that
    /// stopped reading), the connection is closed so the client observes a
    /// disconnect instead of a missing result. Returns whether the frame was
    /// enqueued or handed to the overflow task.
    fn send(&self, frame: ServerFrame) -> bool {
        if self.closed.load(Ordering::Relaxed) {
            return false;
        }
        let frame = match self.tx.try_send(frame) {
            Ok(()) => return true,
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
            Err(mpsc::error::TrySendError::Full(frame)) => frame,
        };
        if !is_correlated_reply(&frame) {
            return false;
        }
        self.send_reply_overflow(frame)
    }

    /// The full-buffer path of a correlated reply (see [`send`](Self::send)).
    fn send_reply_overflow(&self, frame: ServerFrame) -> bool {
        let pending = self.reply_overflow.fetch_add(1, Ordering::AcqRel);
        let runtime = tokio::runtime::Handle::try_current();
        let (true, Ok(runtime)) = (pending < REPLY_OVERFLOW_CAP, runtime) else {
            self.reply_overflow.fetch_sub(1, Ordering::AcqRel);
            crate::metrics::record_stream_frame("reply_overflow_close");
            tracing::warn!(
                conn = self.id,
                pending,
                "falcon: correlated replies backed up past the overflow bound; closing the connection rather than dropping a command result"
            );
            self.closed.store(true, Ordering::Relaxed);
            // Wake the writer too: the reader may be parked in
            // `send_committed` behind a stalled writer and never reach its
            // `shutdown` check; the writer drops its receiver on disconnect,
            // releasing every blocked send so the client sees the close.
            self.disconnected.send_replace(true);
            self.shutdown.notify_one();
            return false;
        };
        crate::metrics::record_stream_frame("reply_overflow");
        let tx = self.tx.clone();
        let overflow = self.reply_overflow.clone();
        runtime.spawn(async move {
            let _ = tx.send(frame).await;
            overflow.fetch_sub(1, Ordering::AcqRel);
        });
        true
    }

    /// Delivers the reply to an already-committed write (#3690): waits for
    /// writer capacity instead of dropping the frame like
    /// [`send`](Self::send), so a committed result is lost only when the
    /// connection itself is gone. No capacity is reserved while the write is
    /// in flight, so a long awaited write (an awaited create) never holds
    /// writer slots that activation or control replies on the same link need.
    async fn send_committed(&self, frame: ServerFrame) -> bool {
        if self.closed.load(Ordering::Relaxed) {
            return false;
        }
        self.tx.send(frame).await.is_ok()
    }

    /// Grants `n` submission credits, accounting them in `submission_outstanding`
    /// only if the frame is actually enqueued. `send` drops frames when the
    /// outbound buffer is full (slow-consumer guard); incrementing `outstanding`
    /// for a dropped grant permanently inflates it, so `topup`'s
    /// `grant = window - outstanding` computes 0 forever and the client's
    /// submission window never reopens — the producer wedges. Accounting on the
    /// send result makes a dropped grant self-heal on the next top-up pass.
    /// Returns whether the grant was enqueued.
    ///
    /// Ordering: outbound capacity is reserved first, then the counter is
    /// credited, then the frame is sent through the permit. Crediting before the
    /// send matters: with the window enforced, a client that receives the frame
    /// may send a create that the reader processes before a post-send add lands
    /// (multi-threaded runtime), which would be a spurious 429. There is no
    /// rollback: a full buffer fails the reservation before any credit.
    ///
    /// Outbound capacity is reserved (`try_reserve`) *before* the counter is
    /// credited (#2302): crediting first and rolling back on a full buffer lets
    /// the reader consume the temporary increment in between, leaving a
    /// negative balance after the rollback that a later top-up over-grants.
    fn grant_submission_credits(&self, n: i64) -> bool {
        if self.closed.load(Ordering::Relaxed) {
            return false;
        }
        let Ok(permit) = self.tx.try_reserve() else {
            return false;
        };
        saturating_credit_add(&self.submission_outstanding, n);
        permit.send(ServerFrame::SubmissionCredits { n });
        true
    }
}

/// Server-wide registry of falcon connections and the job-type dispatch
/// index. Lives outside `ServerImpl` (shared by the WS route and the dispatcher);
/// the engine remains unaware of it.
pub struct Registry {
    conns: Mutex<HashMap<ConnId, Arc<Connection>>>,
    /// Which connections subscribe to each job type (dispatch index).
    by_type: Mutex<HashMap<String, Vec<ConnId>>>,
    /// Round-robin cursor per job type, for fair credit spreading.
    rr: Mutex<HashMap<String, usize>>,
    next_id: AtomicU64,
    /// Admission slots held (#2302): reserved atomically at upgrade time and
    /// released when the connection's handler ends, so concurrent upgrades
    /// cannot all pass a `len() < cap` check and overshoot `max_connections`.
    admitted: AtomicUsize,
}

/// An admission slot reserved by [`Registry::try_admit`]; released on drop.
struct AdmissionSlot(Arc<Registry>);

impl Drop for AdmissionSlot {
    fn drop(&mut self) {
        self.0.admitted.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Registry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            conns: Mutex::new(HashMap::new()),
            by_type: Mutex::new(HashMap::new()),
            rr: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            admitted: AtomicUsize::new(0),
        })
    }

    /// Atomically reserves one connection slot under `cap`, or `None` when full.
    fn try_admit(self: &Arc<Self>, cap: usize) -> Option<AdmissionSlot> {
        let mut open = self.admitted.load(Ordering::Acquire);
        loop {
            if !admit_connection(open, cap) {
                return None;
            }
            match self.admitted.compare_exchange_weak(
                open,
                open.saturating_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(AdmissionSlot(self.clone())),
                Err(seen) => open = seen,
            }
        }
    }

    fn register(&self, conn: Arc<Connection>) {
        crate::metrics::stream_connection_inc();
        self.conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(conn.id, conn);
    }

    /// Removes a connection. Idempotent: returns `true` only the first time a
    /// given id is removed (when the disconnect is counted), `false` on a repeat
    /// call for an already-removed id. Both the reaper (on liveness timeout) and
    /// `handle_socket` (after the reader loop returns) call this for the same
    /// connection; without the guard the `nanobpm_stream_connections_active`
    /// gauge would double-decrement and drift negative.
    fn unregister(&self, id: ConnId) -> bool {
        let removed = self
            .conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
        let Some(conn) = removed else {
            return false;
        };
        conn.closed.store(true, Ordering::Relaxed);
        conn.disconnected.send_replace(true);
        crate::metrics::stream_connection_dec();
        let mut by_type = self.by_type.lock().unwrap_or_else(|e| e.into_inner());
        for ids in by_type.values_mut() {
            ids.retain(|&other| other != id);
        }
        // Drop the now-empty per-type key: leaving it would make
        // `workers_per_type` report a zero-count entry for a job type with no
        // remaining connections, so the provisioning monitor would keep that
        // type "current" forever — its Prometheus series would never be removed
        // and the 1 Hz collector would keep scanning an ever-growing historical
        // set. Dispatch already skips empty rosters, so removal is safe there.
        by_type.retain(|_, ids| !ids.is_empty());
        // Prune the round-robin cursor for any job type whose roster just became
        // empty. `dispatch_plan` creates an `rr` entry per subscribed job type and
        // `Subscribe` accepts caller-supplied job types with no cardinality limit,
        // so without this a repeated subscribe/disconnect cycle would retain one
        // `String` per historical type indefinitely. Lock order `by_type` → `rr`
        // matches `dispatch_plan`, so there is no lock-ordering inversion.
        let mut rr = self.rr.lock().unwrap_or_else(|e| e.into_inner());
        rr.retain(|job_type, _| by_type.contains_key(job_type));
        true
    }

    /// Ends a connection from outside its reader: unregisters it (no more
    /// dispatched jobs) and wakes the reader to stop after any in-flight command.
    fn end(&self, conn: &Connection) {
        self.unregister(conn.id);
        conn.shutdown.notify_one();
    }

    /// Indexes `id` under `job_type` for dispatch (idempotent).
    ///
    /// Serialized against the reaper / `unregister`: a connection is indexed only
    /// while it is still registered in `conns` and not yet marked `closed`. Without
    /// this guard a `Subscribe` racing the reaper could re-index a connection the
    /// reaper has already unregistered — the second `unregister` (from
    /// `handle_socket`) is then a no-op (the id is already gone from `conns`), so
    /// the phantom roster entry is never pruned and `workers_per_type` reports a
    /// worker that does not exist, suppressing `Starved`. Holding `conns` across the
    /// `by_type` insert serializes against `unregister` (which takes `conns` first),
    /// so either the index lands first and `unregister` prunes it, or `unregister`
    /// wins and the index sees the id absent and bails. Lock order `conns → by_type`
    /// matches `dispatch_plan`, so there is no lock-ordering inversion.
    fn index(&self, job_type: &str, id: ConnId) {
        let conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        match conns.get(&id) {
            // Still registered and not yet reaped: safe to index.
            Some(conn) if !conn.closed.load(Ordering::Relaxed) => {}
            // Absent (already unregistered) or marked closed (reap in flight): drop
            // the index so it cannot resurrect a phantom roster entry.
            _ => return,
        }
        let mut by_type = self.by_type.lock().unwrap_or_else(|e| e.into_inner());
        let ids = by_type.entry(job_type.to_string()).or_default();
        if !ids.contains(&id) {
            ids.push(id);
        }
    }

    /// Live subscribed-worker count per job type (the roster width dispatch can
    /// fan out to). Feeds the ~1 Hz worker-provisioning monitor so a job type
    /// with waiting jobs but zero workers can be flagged as starved. A cheap
    /// snapshot under the `by_type` lock; called off the hot path.
    ///
    /// Only subscriptions whose tenant scope admits the engine's jobs
    /// (`serves_tenant`, #2620) count: a worker scoped to another tenant is
    /// never a dispatch target, so counting it would mask a zero-worker type.
    /// Decided from each connection's *current* subscription, so a re-subscribe
    /// that changes the scope is reflected immediately.
    pub fn workers_per_type(&self) -> HashMap<String, usize> {
        // Lock order `conns → by_type` matches `index` / `dispatch_plan`.
        let conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        let by_type = self.by_type.lock().unwrap_or_else(|e| e.into_inner());
        by_type
            .iter()
            .map(|(job_type, ids)| {
                let serving = ids
                    .iter()
                    .filter(|id| {
                        // An indexed id with no recorded subscription keeps the
                        // roster count (index always follows the subscription
                        // insert); only an explicit tenant exclusion drops it.
                        conns.get(id).is_none_or(|conn| {
                            conn.subs
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .get(job_type)
                                .is_none_or(|sub| sub.serves_tenant.load(Ordering::Relaxed))
                        })
                    })
                    .count();
                (job_type.clone(), serving)
            })
            .collect()
    }

    /// Every live `ASSIGNED`-scoped subscription (#2620), served or not, so the
    /// dispatcher can re-evaluate its eligibility against current memberships.
    fn assigned_subscriptions(&self) -> Vec<Arc<Subscription>> {
        let mut out = Vec::new();
        for conn in self.all_connections() {
            let subs = conn.subs.lock().unwrap_or_else(|e| e.into_inner());
            out.extend(subs.values().filter(|s| s.assigned).cloned());
        }
        out
    }

    /// Builds a round-robin–ordered dispatch plan: for each job type, up to
    /// `per_type_cap` live subscriptions to attempt this tick (`0` = no cap → all),
    /// with the cursor advanced so a different stream leads next time. Capping the
    /// fan-out is the worker-concurrency governor's enforcement point: under an
    /// over-provisioned fleet it narrows each pass to the `per_type_cap` subscribers
    /// that keep the drain saturated, parking the rest — and because the round-robin
    /// cursor advances every pass, the parked subset rotates, so no subscriber is
    /// starved. Snapshotted under the locks; all engine work then happens lock-free.
    ///
    /// **Selection is credit-aware (issue #468).** A target is built only for a
    /// subscription that can actually take a job right now: the connection is not
    /// closed and the subscription has outstanding credits (`> 0`). A worker that
    /// dies ungracefully stops replenishing credits, so its credits drain to zero
    /// and it drops out of the rotation within a pass or two — new jobs route to
    /// live, credited workers instead of stalling on a dead subscriber until the
    /// heartbeat reaper evicts it (~seconds later). Just as importantly, a
    /// zero-credit / dead subscription never consumes one of the scarce
    /// `per_type_cap` governor-width slots, so a narrowed active width is spent on
    /// workers that keep the drain moving. (Jobs already leased to a now-dead worker
    /// are untouched here: they redeliver on lock expiry, preserving at-least-once —
    /// no job is lost, only delayed.)
    fn dispatch_plan(&self, per_type_cap: usize) -> Vec<(String, Vec<DispatchTarget>)> {
        let conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        let by_type = self.by_type.lock().unwrap_or_else(|e| e.into_inner());
        let mut rr = self.rr.lock().unwrap_or_else(|e| e.into_inner());
        let mut plan = Vec::new();
        for (job_type, ids) in by_type.iter() {
            if ids.is_empty() {
                continue;
            }
            let cursor = rr.entry(job_type.clone()).or_insert(0);
            let start = *cursor % ids.len();
            *cursor = start + 1;
            // How many of this type's subscribers to service this pass: the whole
            // roster unless the governor has narrowed the active width. The width
            // counts only *selectable* (live, credited) subscribers, so a dead or
            // zero-credit one never displaces a live worker under a narrow cap.
            let width = if per_type_cap == 0 {
                ids.len()
            } else {
                per_type_cap.min(ids.len())
            };
            let mut targets = Vec::with_capacity(width);
            for offset in 0..ids.len() {
                if targets.len() >= width {
                    break;
                }
                let id = ids[(start + offset) % ids.len()];
                let Some(conn) = conns.get(&id) else { continue };
                // Skip a connection already marked dead (reaped but not yet
                // unindexed): the round-robin must never lease to it.
                if conn.closed.load(Ordering::Relaxed) {
                    continue;
                }
                let sub = conn
                    .subs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(job_type)
                    .cloned();
                if let Some(sub) = sub {
                    // Credit-aware selection: a subscription with no outstanding
                    // demand cannot take a job this pass, so it is not a target. A
                    // dead subscriber never replenishes credits, so this is what
                    // drops it from the rotation on its own.
                    if sub.credits.load(Ordering::Relaxed) <= 0 {
                        continue;
                    }
                    // Tenant scope (#2620): a subscription scoped away from the
                    // engine's tenant must never have a job leased for it.
                    if !sub.serves_tenant.load(Ordering::Relaxed) {
                        continue;
                    }
                    targets.push((conn.clone(), sub));
                }
            }
            if !targets.is_empty() {
                plan.push((job_type.clone(), targets));
            }
        }
        plan
    }

    /// How many connections are registered.
    #[cfg(test)]
    pub(crate) fn connection_count(&self) -> usize {
        self.conns.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Snapshot of all live connections (for the submission-credit top-up pass).
    fn all_connections(&self) -> Vec<Arc<Connection>> {
        self.conns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// Snapshot of live push consumers: one entry per `(connection, job type)`
    /// subscription, carrying the lease-owner worker name and the connection's
    /// last-activity timestamp. Powers the console "who is polling what" panel
    /// (issue #404). Snapshots the connection list under `conns` and releases it
    /// before locking each connection's `subs`, so this 2s UI poll never holds
    /// `conns` while touching `subs` and can't contend with the dispatcher /
    /// register / unregister on the hot path. The reaper independently evicts
    /// silent connections, so a reaped consumer simply stops appearing here.
    /// Always built (not console-gated): the consumers registry it feeds is
    /// always compiled so the REST worker count stays honest on every build —
    /// only the console routes stay feature-gated (issue #1294). On a
    /// non-console build nothing outside tests calls it yet, so the dead-code
    /// lint is allowed rather than the method gated (gating would let the two
    /// builds' registries drift).
    #[cfg_attr(not(feature = "console"), allow(dead_code))]
    pub fn consumers(&self) -> Vec<FalconConsumer> {
        let mut out = Vec::new();
        for conn in self.all_connections() {
            let last_seen_ms = conn.last_seen_ms.load(Ordering::Relaxed);
            let subs = conn.subs.lock().unwrap_or_else(|e| e.into_inner());
            for (job_type, sub) in subs.iter() {
                out.push(FalconConsumer {
                    job_type: job_type.clone(),
                    worker: sub.worker.clone(),
                    last_seen_ms,
                });
            }
        }
        out
    }
}

/// One live Falcon (command-stream) job consumer — a single `(connection, job
/// type)` subscription. Returned by [`Registry::consumers`] for the console
/// consumers panel. Console-route-only on a non-console build — allowed, not
/// gated, so the shape cannot drift from the always-built registry.
#[cfg_attr(not(feature = "console"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FalconConsumer {
    /// The job type this subscription pulls.
    pub job_type: String,
    /// The lease-owner worker name for the subscription.
    pub worker: String,
    /// Wall-clock (epoch millis) of the connection's last inbound frame.
    pub last_seen_ms: u64,
}

/// The Falcon connection-liveness deadline (millis) the reaper enforces (default
/// [`LIVENESS_TIMEOUT_MS`], overridable via `NANOBPMN_STREAM_LIVENESS_MS`). The
/// consumers panel reuses it so its notion of a "stale" Falcon consumer matches
/// the engine's own reap threshold. Always built: the consumers registry that
/// reads it is compiled on every build (issue #1294); console-route-only at
/// runtime, so the lint is allowed on non-console builds rather than gated.
#[cfg_attr(not(feature = "console"), allow(dead_code))]
pub fn falcon_liveness_timeout_ms() -> u64 {
    liveness_timeout_ms()
}

// ----------------------------------------------------------------------------
// Routing / connection lifecycle
// ----------------------------------------------------------------------------

#[derive(Clone)]
struct CsState {
    server: ServerImpl,
    registry: Arc<Registry>,
    submission_window: i64,
    /// Resource limits for this channel (#2302).
    limits: FalconLimits,
    /// Which channel this state serves. `/falcon` is [`Channel::Client`] (public,
    /// gated to [`ClientFrame::is_public`]); `/cluster` is [`Channel::Cluster`].
    channel: Channel,
    /// Expected shared secret for the intra-cluster channel. `Some` only on the
    /// cluster router; when set, a connecting peer must present it in the
    /// `x-nano-cluster-secret` header or the upgrade is refused with `401`.
    /// `None` disables the check (single-node/dev). See ADR 0039.
    cluster_secret: Option<Arc<nano_server_net::secret::SharedClusterSecrets>>,
}

#[derive(Debug, Deserialize)]
struct ConnectParams {
    /// Default worker name (lease owner) for this connection's subscriptions; a
    /// `Subscribe` may override per type.
    worker: Option<String>,
}

/// Builds the router carrying the public **client** `/falcon` WebSocket
/// endpoint, sharing the engine-backed [`ServerImpl`] and the [`Registry`].
///
/// This channel is gated to the public client protocol
/// ([`ClientFrame::is_public`]): intra-cluster frames are rejected. Peers use
/// [`cluster_router`] instead.
pub fn router(server: ServerImpl, registry: Arc<Registry>) -> Router {
    let state = CsState {
        server,
        registry,
        submission_window: submission_window_from_env(),
        limits: FalconLimits::client_from_env(),
        channel: Channel::Client,
        cluster_secret: None,
    };
    Router::new()
        .route("/falcon", get(ws_handler))
        .with_state(state)
}

/// Builds the router carrying the intra-cluster **peer** `/cluster` WebSocket
/// endpoint. Accepts the full Falcon protocol (client frames a forwarding
/// gateway relays *and* the peer control/data plane), so it MUST be reachable
/// only by trusted cluster members.
///
/// When `secret` is `Some`, a connecting peer must present it in the
/// [`CLUSTER_SECRET_HEADER`] header or the upgrade is refused with `401`. When
/// `None`, no authentication is enforced (single-node/dev). For real network
/// isolation this router can be served on a dedicated internal listener instead
/// of merged into the public app — see the gateway's `NANOBPMN_INTERNAL_ADDR`
/// wiring. See ADR 0039.
pub fn cluster_router(
    server: ServerImpl,
    registry: Arc<Registry>,
    secret: Option<Arc<nano_server_net::secret::SharedClusterSecrets>>,
) -> Router {
    let state = CsState {
        server,
        registry,
        submission_window: submission_window_from_env(),
        limits: FalconLimits::cluster(),
        channel: Channel::Cluster,
        cluster_secret: secret,
    };
    Router::new()
        .route(
            nano_server_net::remote_auth::CLUSTER_PATH,
            get(cluster_ws_handler),
        )
        .with_state(state)
}

/// Reads the optional override for the internal cluster listener's bind
/// address from `NANOBPMN_INTERNAL_ADDR` (e.g. `10.0.0.2:9080` or
/// `0.0.0.0:9080`), to bind it to a private interface. A multi-node gateway
/// always serves `/cluster` on its dedicated internal listener, never on the
/// public port (#2674); without this override the listener binds the public
/// listener's IP on the port derived from this node's `NANOBPMN_NODES` entry
/// ([`nano_server_net::cluster_channel_kernel::internal_port`]). The override's
/// port must equal that derived port, which is where peers dial. See ADR 0039
/// and ADR 0070. A set but malformed value is an error (the caller refuses to
/// boot) rather than a silent fall-back to the public bind IP.
pub fn internal_addr_from_env() -> Result<Option<std::net::SocketAddr>, String> {
    parse_internal_addr(std::env::var("NANOBPMN_INTERNAL_ADDR").ok().as_deref())
}

/// Parses a `NANOBPMN_INTERNAL_ADDR` value: unset or empty is `Ok(None)`; a
/// value that is not a `SocketAddr` (including surrounding whitespace) is an
/// error.
pub fn parse_internal_addr(raw: Option<&str>) -> Result<Option<std::net::SocketAddr>, String> {
    match raw {
        None | Some("") => Ok(None),
        Some(s) => s.parse().map(Some).map_err(|e| {
            format!(
                "NANOBPMN_INTERNAL_ADDR={s:?} is not a socket address ({e}); refusing to fall \
                 back to the public bind IP for the internal cluster listener"
            )
        }),
    }
}

/// Where the internal cluster listener binds, `None` without one: on `configured`
/// (`NANOBPMN_INTERNAL_ADDR`), else on the IP of the public listener. An `Err`
/// when the public listener already takes that address, so that the second of the
/// two could never bind. It only compares settings, so a start can ask before it
/// changes any data.
pub fn internal_listener_addr(
    mount: ClusterMount,
    configured: Option<std::net::SocketAddr>,
    public: std::net::SocketAddr,
) -> Result<Option<std::net::SocketAddr>, String> {
    let ClusterMount::Internal { port } = mount else {
        return Ok(None);
    };
    let internal = configured.unwrap_or_else(|| std::net::SocketAddr::new(public.ip(), port));
    // Linux never lets a wildcard and one address share a port; other systems may.
    // Whether an IPv6 wildcard also takes IPv4 addresses is up to the host.
    let same_ip = public.ip() == internal.ip()
        || (cfg!(target_os = "linux")
            && public.is_ipv4() == internal.is_ipv4()
            && (public.ip().is_unspecified() || internal.ip().is_unspecified()));
    // Port 0 is a free port of the host's choice.
    if same_ip && public.port() == internal.port() && public.port() != 0 {
        return Err(format!(
            "the public listener address {public} (PORT) is also the address of the internal \
             cluster listener {internal}, where peers dial /cluster (the NANOBPMN_NODES port + \
             {}); set PORT to another port (ADR 0070)",
            nano_server_net::cluster_channel_kernel::CLUSTER_PORT_OFFSET
        ));
    }
    Ok(Some(internal))
}

#[cfg(test)]
mod internal_addr_tests {
    use super::{ClusterMount, internal_listener_addr, parse_internal_addr};

    #[test]
    fn the_internal_listener_does_not_share_the_public_address() {
        let at = |configured: Option<&str>, public: &str| {
            internal_listener_addr(
                ClusterMount::Internal { port: 9080 },
                configured.map(|a| a.parse().unwrap()),
                public.parse().unwrap(),
            )
        };
        let bound = |a: &str| Ok(Some(a.parse().unwrap()));
        assert_eq!(at(None, "127.0.0.1:8080"), bound("127.0.0.1:9080"));
        assert_eq!(at(None, "127.0.0.1:0"), bound("127.0.0.1:9080"));
        for (configured, public) in [
            ("127.0.0.2:9080", "127.0.0.1:9080"),
            ("[::1]:9080", "127.0.0.1:9080"),
            ("127.0.0.1:9080", "[::]:9080"),
        ] {
            assert_eq!(at(Some(configured), public), bound(configured));
        }
        let e = at(None, "127.0.0.1:9080").unwrap_err();
        assert!(e.contains("internal cluster listener"), "{e}");
        #[cfg(target_os = "linux")]
        for (configured, public) in [
            (Some("127.0.0.1:9080"), "0.0.0.0:9080"),
            (Some("0.0.0.0:9080"), "127.0.0.1:9080"),
            (Some("[::1]:9080"), "[::]:9080"),
        ] {
            let e = at(configured, public).unwrap_err();
            assert!(e.contains("internal cluster listener"), "{e}");
        }
        let public = "127.0.0.1:9080".parse().unwrap();
        assert_eq!(
            internal_listener_addr(ClusterMount::None, None, public),
            Ok(None),
            "a single node has no internal listener"
        );
    }

    #[test]
    fn unset_or_empty_is_none() {
        assert_eq!(parse_internal_addr(None), Ok(None));
        assert_eq!(parse_internal_addr(Some("")), Ok(None));
    }

    #[test]
    fn valid_parses() {
        assert_eq!(
            parse_internal_addr(Some("10.0.0.2:9080")),
            Ok(Some("10.0.0.2:9080".parse().unwrap()))
        );
    }

    #[test]
    fn malformed_is_rejected_not_dropped() {
        for bad in [
            "10.0.0.2:9080 ",
            " 10.0.0.2:9080",
            "10.0.0.2",
            "host:9080",
            "x",
        ] {
            assert!(parse_internal_addr(Some(bad)).is_err(), "{bad:?}");
        }
    }
}

pub use nano_server_net::cluster_channel_kernel::{
    ChannelInputs, ClusterChannelError, ClusterMount, plan_cluster_channel,
};

/// The operator-facing reason the gateway refuses to start its intra-cluster
/// channel.
pub fn cluster_channel_error_message(e: ClusterChannelError) -> String {
    use nano_server_net::cluster_channel_kernel::CLUSTER_PORT_OFFSET;
    match e {
        ClusterChannelError::MissingSecret => "a multi-node topology requires \
             NANOBPMN_CLUSTER_SECRET: the intra-cluster /cluster channel would otherwise accept \
             unauthenticated peers (ADR 0039)"
            .to_string(),
        ClusterChannelError::NoInternalPort => format!(
            "cannot plan the dedicated internal cluster listener: this node's NANOBPMN_NODES \
             entry needs a port at most {} (the internal cluster port is the advertised port \
             + {CLUSTER_PORT_OFFSET}); /cluster is never served on the public port (ADR 0070)",
            u16::MAX - CLUSTER_PORT_OFFSET
        ),
        ClusterChannelError::InternalPortMismatch {
            configured,
            derived,
        } => format!(
            "NANOBPMN_INTERNAL_ADDR binds port {configured}, but peers dial this node's \
             internal cluster listener on port {derived} (its NANOBPMN_NODES port + \
             {CLUSTER_PORT_OFFSET}); set NANOBPMN_INTERNAL_ADDR to <ip>:{derived} or unset it \
             (ADR 0070)"
        ),
    }
}

fn submission_window_from_env() -> i64 {
    std::env::var(ENV_SUBMISSION_WINDOW)
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_SUBMISSION_WINDOW)
}

/// Phantom-connection liveness deadline in millis, overridable via
/// `NANOBPMN_STREAM_LIVENESS_MS` (chiefly for tests that need a fast reap).
fn liveness_timeout_ms() -> u64 {
    std::env::var(ENV_LIVENESS_MS)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(LIVENESS_TIMEOUT_MS)
}

/// Reaper scan interval in millis, overridable via `NANOBPMN_STREAM_REAPER_MS`.
fn reaper_interval_ms() -> u64 {
    std::env::var("NANOBPMN_STREAM_REAPER_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(REAPER_INTERVAL_MS)
}

/// How often a console-session socket re-checks that its session is live.
const SESSION_RECHECK: std::time::Duration = nano_server_net::security::session::SESSION_RECHECK;

async fn ws_handler(
    State(state): State<CsState>,
    Query(params): Query<ConnectParams>,
    principal: Option<axum::Extension<nano_server_net::security::Principal>>,
    captured: Option<axum::Extension<nano_server_net::security::session::SessionHandle>>,
    ws: WebSocketUpgrade,
) -> Response {
    // The principal the security gate admitted on the upgrade (epic #2533) is
    // kept for the session; each frame is authorized against it.
    let principal = principal.map(|axum::Extension(p)| p);
    // A console session (#2706) stays revocable for the socket's life: the
    // connection ends when the session is logged out or expires.
    let session = crate::security_gate::session_handle(
        principal.as_ref(),
        captured.map(|axum::Extension(h)| h),
    );
    // Global connection cap (#2302): refuse the upgrade before allocating
    // per-connection state once the channel is full.
    let Some(slot) = state.registry.try_admit(state.limits.max_connections) else {
        use axum::response::IntoResponse as _;
        crate::metrics::record_stream_frame("rejected_connection_cap");
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "falcon connection limit reached; retry later",
        )
            .into_response();
    };
    let worker = params.worker.unwrap_or_default();
    ws.on_upgrade(move |socket| async move {
        // The slot lives for the whole connection and is released on return.
        let _slot = slot;
        Box::pin(handle_socket(
            socket, state, worker, principal, session, None,
        ))
        .await
    })
}

/// Upgrade handler for the authenticated intra-cluster `/cluster` channel. When
/// the router carries an expected secret, the peer must present a matching
/// [`CLUSTER_SECRET_HEADER`] header (constant-time compared) or the upgrade is
/// refused with `401` before any frame is read. See ADR 0039.
async fn cluster_ws_handler(
    State(state): State<CsState>,
    Query(params): Query<ConnectParams>,
    headers: axum::http::HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if let Some(expected) = state.cluster_secret.as_deref() {
        let presented = headers
            .get(CLUSTER_SECRET_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        if !expected.accept(presented.as_bytes()) {
            use axum::response::IntoResponse as _;
            return (
                axum::http::StatusCode::UNAUTHORIZED,
                "invalid or missing cluster secret",
            )
                .into_response();
        }
    }
    // Join handshake (#1661): refuse a peer whose `NANOBPMN_PARTITIONS`
    // differs, or whose binary lacks a replicated-command feature this node's
    // replicated state already depends on (an incompatible, older binary).
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let local_partitions = state.server.engine.topology().num_partitions;
    // Fail closed (#1661): if the requirement is UNKNOWN (an engine actor is
    // dead/wedged mid-recovery) refuse with a retryable 503 rather than treat
    // it as "no requirement" and admit a possibly-incompatible binary.
    let Some(required) = state.server.required_cluster_features().await else {
        use axum::response::IntoResponse as _;
        tracing::warn!(
            "refusing /cluster join: feature requirements unavailable (engine recovering)"
        );
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "cluster feature requirements temporarily unavailable; retry",
        )
            .into_response();
    };
    if let Err(rejection) = cluster_join::check_join(
        local_partitions,
        header(cluster_join::CLUSTER_PARTITIONS_HEADER),
        header(cluster_join::CLUSTER_FEATURES_HEADER),
        &required,
        &cluster_join::local_version_header(),
        header(cluster_join::CLUSTER_VERSION_HEADER),
    ) {
        use axum::response::IntoResponse as _;
        tracing::warn!("refusing /cluster join: {rejection}");
        return (axum::http::StatusCode::CONFLICT, rejection.to_string()).into_response();
    }
    // ADR 0072: every member must agree on the observer set, since placement
    // round-robins over the voting nodes only. Checked only for a topology-aware
    // dialer (one that sent its partition count), like the partition check.
    let local_observers =
        crate::cluster::observers_header(&state.server.engine.topology().observers);
    if header(cluster_join::CLUSTER_PARTITIONS_HEADER).is_some()
        && let Err(rejection) = cluster_join::check_observers(
            &local_observers,
            header(cluster_join::CLUSTER_OBSERVERS_HEADER),
        )
    {
        use axum::response::IntoResponse as _;
        tracing::warn!("refusing /cluster join: {rejection}");
        return (axum::http::StatusCode::CONFLICT, rejection.to_string()).into_response();
    }
    let advertise_features = state
        .server
        .advertise_cluster_features
        .load(std::sync::atomic::Ordering::Relaxed);
    let features_header = cluster_join::features_header_without(
        &state
            .server
            .withheld_cluster_features
            .read()
            .unwrap_or_else(|e| e.into_inner()),
    );
    let advertise_version = state
        .server
        .advertise_cluster_version
        .load(std::sync::atomic::Ordering::Relaxed);
    let fence = PeerFence {
        advertised: cluster_join::parse_features(header(cluster_join::CLUSTER_FEATURES_HEADER)),
        required: state.server.peers.watch_required_features(),
    };
    let worker = params.worker.unwrap_or_default();
    // Bound peer frames (#2302): never buffer an unbounded message from a peer.
    let ws_cap = state.server.cluster_ws_cap();
    let ws = ws.max_message_size(ws_cap).max_frame_size(ws_cap);
    let mut response = ws.on_upgrade(move |socket| {
        Box::pin(handle_socket(
            socket,
            state,
            worker,
            None,
            None,
            Some(fence),
        ))
    });
    // Answer with our own partition count + features + version so the dialer
    // can refuse a mismatch from its side and learn what we can decode.
    let response_headers = response.headers_mut();
    if advertise_features && let Ok(value) = axum::http::HeaderValue::from_str(&features_header) {
        response_headers.insert(cluster_join::CLUSTER_FEATURES_HEADER, value);
    }
    // The version header has its OWN advertisement gate (#1702): a test clears
    // it to model a pre-#1702 binary, independently of feature negotiation.
    if advertise_version
        && let Ok(value) = axum::http::HeaderValue::from_str(&cluster_join::local_version_header())
    {
        response_headers.insert(cluster_join::CLUSTER_VERSION_HEADER, value);
    }
    response_headers.insert(
        cluster_join::CLUSTER_PARTITIONS_HEADER,
        axum::http::HeaderValue::from(local_partitions),
    );
    if let Ok(value) = axum::http::HeaderValue::from_str(&local_observers) {
        response_headers.insert(cluster_join::CLUSTER_OBSERVERS_HEADER, value);
    }
    response
}

/// Keeps the join check's feature requirement in force for the life of an
/// inbound `/cluster` socket (#4304). A feature can become required after the
/// peer joined (e.g. once this node leaves engine-checked commands to the
/// engine); the peer's socket must then end, as a new join would be refused,
/// or it would go on carrying the frames the requirement exists to stop.
#[derive(Clone)]
struct PeerFence {
    /// What the peer advertised on its join handshake.
    advertised: Vec<String>,
    /// The features this node requires of every peer, as they grow.
    required: tokio::sync::watch::Receiver<Vec<&'static str>>,
}

impl PeerFence {
    fn first_missing(advertised: &[String], required: &[&'static str]) -> Option<&'static str> {
        required
            .iter()
            .copied()
            .find(|f| !advertised.iter().any(|a| a == f))
    }

    /// The required feature the peer lacks now, if any.
    fn missing(&self) -> Option<&'static str> {
        Self::first_missing(&self.advertised, &self.required.borrow())
    }

    /// Resolves once the peer lacks a required feature; never, if it does not.
    async fn wait_missing(mut self) {
        let advertised = &self.advertised;
        let missing = self
            .required
            .wait_for(|r| Self::first_missing(advertised, r).is_some());
        if missing.await.is_err() {
            // The requirement set is gone: nothing more can become required.
            std::future::pending::<()>().await;
        }
    }
}

/// Drives one connection: spawns the writer task, registers the connection, then
/// reads client frames in arrival order (preserving per-connection ordering)
/// until the socket closes.
///
/// Its callers box it, and it boxes its reader (#5143): every frame is handled
/// on top of these polls, and a large future held by value makes them larger.
async fn handle_socket(
    socket: WebSocket,
    state: CsState,
    default_worker: String,
    principal: Option<nano_server_net::security::Principal>,
    session: Option<nano_server_net::security::session::SessionHandle>,
    fence: Option<PeerFence>,
) {
    let CsState {
        server,
        registry,
        submission_window,
        limits,
        channel,
        cluster_secret: _,
    } = state;

    let id = registry.next_id.fetch_add(1, Ordering::Relaxed);
    let (tx, rx) = mpsc::channel::<ServerFrame>(OUTBOUND_CHANNEL_CAP);
    let conn = Arc::new(Connection {
        id,
        tx,
        subs: Mutex::new(HashMap::new()),
        // Open the submission window before the connection is registered: a
        // dispatcher top-up pass in between must already see the full window
        // outstanding, or it would grant a second window that a later store
        // would then hide from the server's count.
        submission_outstanding: AtomicI64::new(submission_window),
        submission_window,
        create_slots: Arc::new(tokio::sync::Semaphore::new(
            submission_window.max(0) as usize
        )),
        await_slots: Arc::new(tokio::sync::Semaphore::new(
            limits.max_awaits.min(tokio::sync::Semaphore::MAX_PERMITS),
        )),
        limits,
        closed: AtomicBool::new(false),
        disconnected: tokio::sync::watch::channel(false).0,
        peer_stops: tokio::sync::watch::Sender::new(false),
        wants_redispatch: Arc::new(AtomicBool::new(false)),
        last_seen_ms: AtomicU64::new(now_millis()),
        reply_overflow: Arc::new(AtomicUsize::new(0)),
        shutdown: Notify::new(),
    });
    registry.register(conn.clone());

    let (sink, stream) = socket.split();
    let writer = writer_task(
        conn.wants_redispatch.clone(),
        sink,
        rx,
        server.dispatch_wake_handle(),
        conn.disconnected.subscribe(),
    );
    tokio::spawn(end_with_writer(
        server.clone(),
        registry.clone(),
        conn.clone(),
        writer,
    ));
    // A console-session socket (#2706) is revoked independently of the reader:
    // a command the reader is awaiting, or a writer stalled on a peer that
    // stops reading, must not keep the connection registered (and receiving
    // dispatched jobs) after logout or expiry.
    if let Some(s) = session.clone() {
        tokio::spawn(session_watchdog(s, registry.clone(), conn.clone()));
    }

    // A fenced peer (#4304) is cut off independently of the reader for the same
    // reason: a requirement that appears while the reader awaits an inline
    // command must not wait for that command.
    if let Some(f) = fence.clone() {
        tokio::spawn(fence_watchdog(f, registry.clone(), conn.clone()));
    }

    // Announce the connection parameters. `Welcome.submission_credits` IS the
    // initial grant (already counted in `submission_outstanding`); no separate
    // `SubmissionCredits` frame follows, or clients that add it to the Welcome
    // grant would believe they hold twice the window the server enforces.
    conn.send(welcome_frame(submission_window));

    Box::pin(reader_loop(
        Inbound { stream, fence },
        &server,
        &registry,
        &conn,
        &default_worker,
        channel,
        ClientAuth {
            principal: principal.as_ref(),
            session: session.as_ref(),
        },
    ))
    .await;

    // Disconnect: drop the connection from the registry. That stops the writer,
    // whose unwritten jobs `end_with_writer` gives up (#4902). Jobs already written but not completed
    // are reclaimed by lease-deadline expiry (the periodic tick): the worker may
    // hold them, and may still complete them on a new connection.
    registry.unregister(id);
}

/// Ends a connection as soon as its `writer` stops, then gives up the jobs the
/// writer never wrote (#4902). In that order: a failed write stops the writer
/// while the reader may still await a command, and a connection that stays
/// registered would be leased the released jobs again, only to refuse them.
async fn end_with_writer(
    server: ServerImpl,
    registry: Arc<Registry>,
    conn: Arc<Connection>,
    writer: impl Future<Output = Vec<UndeliveredJob>>,
) {
    let undelivered = writer.await;
    registry.end(&conn);
    // A release may wait for a leader: it must not keep the connection alive.
    drop((conn, registry));
    release_undelivered_jobs(&server, undelivered).await;
}

/// Drains outbound frames to the socket and emits periodic heartbeats. Exits when
/// every sender (the [`Connection`] and any await tasks) is dropped or the socket
/// errors. When a frame drains and the dispatcher had stalled on a full buffer
/// (`wants_redispatch`), wakes it so re-dispatch is push-driven, not tick-driven.
///
/// Returns the jobs still queued when it stopped: they are leased to a worker
/// that never got them, so the caller must give them up (#4902). The job whose
/// write failed or was cut off is NOT among them: the worker may have received
/// it, so it keeps its lease. A push after the return fails, so the dispatcher
/// sees that job as undelivered itself.
async fn writer_task<S>(
    wants_redispatch: Arc<AtomicBool>,
    mut sink: S,
    mut rx: mpsc::Receiver<ServerFrame>,
    dispatch_wake: Arc<Notify>,
    mut disconnected: tokio::sync::watch::Receiver<bool>,
) -> Vec<UndeliveredJob>
where
    S: futures_util::Sink<Message> + Unpin,
{
    // Race the WHOLE drain loop (including a send blocked on a peer that
    // stopped reading) against the connection's unregistration, so a revoked
    // or reaped connection stops writing at once (#2706).
    let drained = tokio::select! {
        () = drain_outbound(&wants_redispatch, &mut sink, &mut rx, &dispatch_wake) => true,
        _ = disconnected.wait_for(|gone| *gone) => false,
    };
    // Refuse further frames first, so none is accepted behind the sweep.
    rx.close();
    let mut undelivered = Vec::new();
    // `recv`, not `try_recv`: after `close` it also waits for the frames of
    // permits reserved before it, and ends once the queue is empty.
    while let Some(frame) = rx.recv().await {
        undelivered.extend(UndeliveredJob::of_frame(&frame));
    }
    if drained {
        let _ = sink.close().await;
    }
    undelivered
}

async fn drain_outbound<S>(
    wants_redispatch: &AtomicBool,
    sink: &mut S,
    rx: &mut mpsc::Receiver<ServerFrame>,
    dispatch_wake: &Notify,
) where
    S: futures_util::Sink<Message> + Unpin,
{
    let mut heartbeat = tokio::time::interval(Duration::from_millis(HEARTBEAT_MS));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let frame = tokio::select! {
            frame = rx.recv() => match frame {
                Some(frame) => frame,
                None => break,
            },
            _ = heartbeat.tick() => ServerFrame::Heartbeat,
        };
        let json = match serde_json::to_string(&frame) {
            Ok(json) => json,
            Err(_) => continue,
        };
        if sink.send(Message::text(json)).await.is_err() {
            break;
        }
        // A slot just freed on the outbound buffer. If the dispatcher skipped this
        // connection because the buffer was full, wake it to retry now.
        if wants_redispatch.swap(false, Ordering::Relaxed) {
            dispatch_wake.notify_one();
        }
    }
}

/// Ends a connection when `ended` resolves, whatever its reader and writer are
/// doing: unregisters it (no more dispatched jobs; the writer stops on the
/// disconnect signal) and wakes the reader to stop after any in-flight command,
/// so already-submitted command follow-up work is not abandoned mid-way.
/// `on_end` runs first. Exits when the connection goes.
async fn connection_watchdog(
    ended: impl Future<Output = ()>,
    on_end: impl FnOnce(),
    registry: Arc<Registry>,
    conn: Arc<Connection>,
) {
    let mut disconnected = conn.disconnected.subscribe();
    tokio::select! {
        // First, so the reason is recorded even if the reader noticed it too
        // and has already disconnected.
        biased;
        () = ended => {
            on_end();
            registry.end(&conn);
        }
        _ = disconnected.wait_for(|gone| *gone) => {}
    }
}

/// Ends a console-session connection when its session is revoked or expires
/// (#2706).
async fn session_watchdog(
    session: nano_server_net::security::session::SessionHandle,
    registry: Arc<Registry>,
    conn: Arc<Connection>,
) {
    let ended = nano_server_net::security::session::ended(Some(session));
    let on_end = || crate::metrics::record_stream_frame("session_ended");
    connection_watchdog(ended, on_end, registry, conn).await;
}

/// Ends an inbound `/cluster` connection when its peer lacks a feature that
/// became required after it joined ([`PeerFence`], #4304), even if idle or with
/// a command in flight, so the peer has to rejoin (and is refused).
async fn fence_watchdog(fence: PeerFence, registry: Arc<Registry>, conn: Arc<Connection>) {
    let ended = fence.clone().wait_missing();
    let on_end = || {
        if let Some(feature) = fence.missing() {
            let rejection = cluster_join::JoinRejection::MissingFeature(feature);
            tracing::warn!("closing /cluster link: {rejection}");
        }
    };
    connection_watchdog(ended, on_end, registry, conn).await;
}

/// The 403 for a parsed frame refused before dispatch. Keeps the frame's
/// correlation id so the caller can match the denial to its pending request
/// (`0` is reserved for uncorrelated frames and unparseable input).
fn reject_frame(frame: &ClientFrame, reason: &str) -> ServerFrame {
    reject_frame_with(frame, 403, reason)
}

/// [`reject_frame`] with an explicit status.
fn reject_frame_with(frame: &ClientFrame, status: u16, reason: &str) -> ServerFrame {
    ServerFrame::CommandResult {
        corr: frame.corr(),
        status,
        body: Some(Value::String(reason.to_string())),
    }
}

/// Who a client connection acts as: the principal the gate admitted on the
/// upgrade, and the console session it rides on, if any (#2706).
#[derive(Clone, Copy)]
struct ClientAuth<'a> {
    principal: Option<&'a nano_server_net::security::Principal>,
    session: Option<&'a nano_server_net::security::session::SessionHandle>,
}

/// The read half of a connection, with the fence its peer is held to (an
/// inbound `/cluster` socket only).
struct Inbound {
    stream: futures_util::stream::SplitStream<WebSocket>,
    fence: Option<PeerFence>,
}

async fn reader_loop(
    inbound: Inbound,
    server: &ServerImpl,
    registry: &Arc<Registry>,
    conn: &Arc<Connection>,
    default_worker: &str,
    channel: Channel,
    auth: ClientAuth<'_>,
) {
    let Inbound { mut stream, fence } = inbound;
    let ClientAuth { principal, session } = auth;
    // A console-session socket (#2706) re-checks its session periodically, so
    // an idle socket also ends after logout or expiry, not just at its next frame.
    let mut session_check = tokio::time::interval(SESSION_RECHECK);
    session_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let message = tokio::select! {
            // Reaped as a phantom, or ended by a watchdog: stop reading so the
            // connection tears down.
            _ = conn.shutdown.notified() => break,
            _ = session_check.tick(), if session.is_some() => {
                if session.is_some_and(|s| !s.is_live()) {
                    crate::metrics::record_stream_frame("session_ended");
                    break;
                }
                continue;
            }
            next = stream.next() => match next {
                Some(Ok(message)) => message,
                // Stream ended or errored (clean close, FIN/RST): disconnect.
                Some(Err(_)) | None => break,
            },
        };
        // `fence_watchdog` ends the connection, but the select above picks a
        // ready frame as readily as its wake-up, and it may not have run yet:
        // check before every frame, so none is executed past the requirement.
        if fence.as_ref().is_some_and(|f| f.missing().is_some()) {
            break;
        }
        // Any inbound frame — command or heartbeat — proves the client is alive.
        conn.last_seen_ms.store(now_millis(), Ordering::Relaxed);
        match message {
            Message::Text(text) => {
                let frame: ClientFrame = match serde_json::from_str(&text) {
                    Ok(frame) => frame,
                    Err(e) => {
                        conn.send(ServerFrame::CommandResult {
                            corr: 0,
                            status: 400,
                            body: Some(Value::String(format!("malformed frame: {e}"))),
                        });
                        continue;
                    }
                };
                #[cfg(test)]
                if matches!(frame, ClientFrame::PromotionLineages { .. })
                    && server
                        .rebuild_depth_probe
                        .pre_promotion_lineages_peer
                        .load(Ordering::Acquire)
                {
                    // #4443: what a pre-#3782 binary answers to a frame type it
                    // does not know (the decode-failure arm above).
                    conn.send(ServerFrame::CommandResult {
                        corr: 0,
                        status: 400,
                        body: Some(Value::String(
                            "malformed frame: unknown variant `promotionLineages`".into(),
                        )),
                    });
                    continue;
                }
                // Trust boundary (ADR 0039): the public client channel may only
                // carry the documented client protocol. Intra-cluster control/
                // data-plane frames are refused here so a public socket cannot
                // reach the cluster control plane; peers send them on the
                // authenticated `/cluster` channel instead.
                if channel == Channel::Client && !frame.is_public() {
                    crate::metrics::record_stream_frame("rejected_peer_frame");
                    conn.send(reject_frame(
                        &frame,
                        "frame type not permitted on the client channel",
                    ));
                    continue;
                }
                if session.is_some_and(|s| !s.is_live()) {
                    crate::metrics::record_stream_frame("session_ended");
                    break;
                }
                if let Some(p) = principal
                    && !crate::security_gate::authorize_frame(p, &frame)
                {
                    refuse_forbidden_frame(server, conn, &frame);
                    continue;
                }
                // #4092: strict engine enforcement holds a client's ordinary
                // write frames until the policy is in force on this node.
                // Checked on both channels: a peer forwarding a client's
                // create or cancellation reaches this node on `/cluster`, and
                // this node may not have the policy yet even when the
                // forwarding node does. Intra-cluster frames classify as
                // `ClusterPeer`, which strict mode never holds.
                if !strict_admits_on(server, channel, &text, &frame) {
                    refuse_frame(server, conn, &frame, Refusal::EnforcementPending);
                    continue;
                }
                // #2700: the frame's command records its caller. On the
                // client channel that is the session's admitted principal; a
                // `caller` member a client sends is never read. On the
                // authenticated cluster channel it is the ORIGINAL caller the
                // forwarding peer carried on the frame, never the peer.
                //
                // #4043: a peer's internal frames (routing, partition copies)
                // are not a client's command and must never be shed here.
                let (caller, client) = match channel {
                    Channel::Client => (principal.and_then(crate::security_gate::caller_of), true),
                    _ => match nano_falcon_protocol::decode_frame_origin(&text) {
                        Ok(origin) => {
                            let client = origin.is_client_command(&frame);
                            (origin.caller, client)
                        }
                        Err(e) => {
                            conn.send(reject_frame(&frame, &e));
                            continue;
                        }
                    },
                };
                // #4020: every queue in front of the engine bounds the wait
                // of a client's inbound command. #4575: a peer can also mark a
                // frame as the continuation of an accepted request, which only
                // exempts it from strict enforcement, never from shedding.
                let continuation = frame_is_internal_work(channel, &text, &frame);
                nano_server_raft::caller::forwarded(
                    caller,
                    client,
                    continuation,
                    handle_client_frame(server, registry, conn, default_worker, frame, channel),
                )
                .await;
            }
            Message::Binary(_) => {
                // Protocol is JSON text; ignore binary frames.
            }
            Message::Close(_) => break,
            // Ping/Pong are handled by the transport.
            Message::Ping(_) | Message::Pong(_) => {}
        }
    }
}

/// The REST `ProcessInstanceCreationInstruction` a `createInstance` frame
/// stands for (#2619): the frame's fields, under their REST names, decoded by
/// the REST request decoder and validator. `awaitCompletion` is left out: the
/// FALCON completion wait is driven by the frame handler, not the REST call.
fn rest_create_instruction(
    process_definition_id: Option<String>,
    process_definition_key: Option<String>,
    variables: Option<Map<String, Value>>,
    rest: CreateInstanceRestFields,
) -> Result<crate::models::ProcessInstanceCreationInstruction, String> {
    let mut body = match serde_json::to_value(rest) {
        Ok(Value::Object(map)) => map,
        Ok(_) | Err(_) => return Err("createInstance fields do not encode".to_string()),
    };
    if let Some(id) = process_definition_id {
        body.insert("processDefinitionId".into(), Value::String(id));
    }
    if let Some(key) = process_definition_key {
        body.insert("processDefinitionKey".into(), Value::String(key));
    }
    if let Some(vars) = variables {
        body.insert("variables".into(), Value::Object(vars));
    }
    let instruction: crate::models::ProcessInstanceCreationInstruction =
        serde_json::from_value(Value::Object(body)).map_err(|e| e.to_string())?;
    validator::Validate::validate(&instruction).map_err(|e| e.to_string())?;
    Ok(instruction)
}

/// Apply a `createInstance` frame carrying REST-only fields through the REST
/// `createProcessInstance` implementation (#2619), mapped to the stream
/// result shape: `(instance key, completed synchronously)` or
/// `(status, message)`.
async fn create_via_rest_path(
    server: &ServerImpl,
    process_definition_id: Option<String>,
    process_definition_key: Option<String>,
    variables: Option<Map<String, Value>>,
    rest: CreateInstanceRestFields,
    placement: crate::CreatePlacement,
) -> Result<(nanobpmn_engine_core::Key, bool), (u16, String)> {
    let instruction = rest_create_instruction(
        process_definition_id,
        process_definition_key,
        variables,
        rest,
    )
    .map_err(|e| (400, e))?;
    let resp = server
        .create_process_instance_impl_placed(&instruction, placement, "stream")
        .await
        .map_err(|()| (500, "process instance creation failed".to_string()))?;
    stream_create_outcome(resp)
}

/// The stream outcome for a typed REST create response: the single mapping
/// shared by the local REST-backed create and the leader-forward fallback
/// (`forward_create_to_leader`), so a FORBIDDEN problem riding the 500
/// variant answers 403 on every stream create path (#2828).
pub(crate) fn stream_create_outcome(
    resp: crate::apis::process_instance::CreateProcessInstanceResponse,
) -> Result<(nanobpmn_engine_core::Key, bool), (u16, String)> {
    use crate::apis::process_instance::CreateProcessInstanceResponse as Resp;
    let problem = rest_create_problem;
    match resp {
        Resp::Status200_TheProcessInstanceWasCreated(r) => r
            .process_instance_key
            .0
            .parse()
            .map(|key| (key, r.process_completed))
            .map_err(|_| (500, "created instance key is not numeric".to_string())),
        Resp::Status400_TheProvidedDataIsNotValid(p) => Err(problem(400, p)),
        Resp::Status409_TheProcessInstanceCreationWasRejectedDueToABusinessIDUniquenessConflict(
            p,
        ) => Err(problem(409, p)),
        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p) => Err(problem(500, p)),
        Resp::Status503_TheServiceIsCurrentlyUnavailable(p) => Err(problem(503, p)),
        Resp::Status504_TheProcessInstanceCreationRequestTimedOutInTheGateway(p) => {
            Err(problem(504, p))
        }
    }
}

/// The stream outcome for a REST create problem answered under
/// `variant_status`. A FORBIDDEN problem rides the 500 variant (the create
/// response declares no 403), so its 403 is kept here as the HTTP layer
/// does (#2828).
fn rest_create_problem(variant_status: u16, p: crate::models::ProblemDetail) -> (u16, String) {
    (
        crate::engine_forbidden::problem_status(variant_status, p.status, &p.title),
        p.detail,
    )
}

/// Placement for a `CreateInstance` carrying REST-only fields (#2619): an
/// awaited create must stay local because the completion wait reads this
/// node's read store; a fire-and-forget create is placed cluster-wide.
fn rest_create_placement(awaiting: bool) -> crate::CreatePlacement {
    if awaiting {
        crate::CreatePlacement::Local
    } else {
        crate::CreatePlacement::Cluster
    }
}

/// Answer a REST-path create (#2619) and start its completion wait if awaited.
fn finish_rest_create(
    server: &ServerImpl,
    conn: &Arc<Connection>,
    corr: u64,
    outcome: Result<(nanobpmn_engine_core::Key, bool), (u16, String)>,
    await_slot: Option<AwaitSlot>,
    fetch_variables: Option<Vec<String>>,
    request_timeout: Option<i64>,
) {
    match outcome {
        Ok((instance_key, sync_completed)) => {
            conn.send(ServerFrame::CommandResult {
                corr,
                status: 200,
                body: Some(serde_json::json!({
                    "processInstanceKey": instance_key.to_string(),
                    "processCompleted": sync_completed,
                })),
            });
            if let Some(slot) = await_slot {
                spawn_await_completion(
                    slot,
                    server.clone(),
                    conn.clone(),
                    corr,
                    instance_key,
                    fetch_variables,
                    request_timeout,
                );
            }
        }
        Err((status, message)) => {
            conn.send(ServerFrame::CommandResult {
                corr,
                status,
                body: Some(Value::String(message)),
            });
        }
    }
    grant_submission_credit_if_clear(server, conn, 1);
}

/// Decide whether a `CreateInstance` takes the fire-and-forget **spawn** path
/// (returns `true`) or the inline **serialized** path (`false`).
///
/// Spawning lets the reader loop read the next frame immediately, giving a
/// producer connection concurrent proposes through the Raft Batcher — but each
/// spawned task pins its variables payload before the engine's admission rails
/// can see it, so an unbounded spawn rate is a per-connection memory balloon.
///
/// We only spawn when all three hold:
/// - `!awaiting`: `awaitCompletion` creates must stay inline (the completion wait
///   reads this node's read store).
/// - `raft_active`: the spawn path only exists under Raft; single-node creates are
///   already inline (and thus naturally serialized) below.
/// - `has_permit`: the connection held a free **in-flight-create slot**
///   (`create_slots`). This bounds the concurrent spawned-create balloon to
///   ~one submission window per socket. A client that over-sends past its window
///   exhausts its slots; those creates fall to the inline path, which awaits the
///   commit and blocks *this* connection's reader, applying TCP backpressure to
///   just the offending socket. Crucially the bound keys off in-flight *count*,
///   not submission *credit*: a connection whose creation credits were withheld
///   under server pressure (not by over-sending) keeps free slots, so it still
///   spawns and never head-of-line-blocks its own completions — self-enforcing
///   flow control that no longer conflates "out of credit" with "over budget".
fn should_spawn_fire_and_forget(awaiting: bool, raft_active: bool, has_permit: bool) -> bool {
    !awaiting && raft_active && has_permit
}

/// The 400 detail for an `InstallDeploymentIntoPartition` frame whose format
/// version this build does not speak (#2284): rejected, never applied with its
/// semantics guessed.
fn install_into_partition_version_error(
    version: u32,
    stage: nanobpmn_engine_core::InstallStage,
    fragment: Option<&nanobpmn_engine_core::InstallFragment>,
) -> String {
    format!(
        "unsupported installDeploymentIntoPartition version {version} for a {stage:?} batch \
         (this build speaks {} for it; versions {}..={})",
        nano_falcon_protocol::install_into_partition_version_for(stage, fragment),
        nano_falcon_protocol::INSTALL_INTO_PARTITION_VERSION,
        nano_falcon_protocol::INSTALL_INTO_PARTITION_VERSION_FRAGMENT
    )
}

/// Dispatches one client frame. Engine-bound writes are awaited inline so a single
/// connection's commands keep arrival order at the journal; `awaitCompletion`
/// spawns a detached task so a long wait does not block the connection's intake.
async fn handle_client_frame(
    server: &ServerImpl,
    registry: &Arc<Registry>,
    conn: &Arc<Connection>,
    default_worker: &str,
    frame: ClientFrame,
    channel: Channel,
) {
    handle_client_frame_timed(
        server,
        registry,
        conn,
        default_worker,
        frame,
        channel,
        crate::metrics::record_stream_frame_processing,
    )
    .await;
}

/// Runs [`handle_client_frame_body`] and hands its elapsed time to `record`
/// exactly once. Recorded around the whole body, so every exit path —
/// including the early `return`s of inline creates and rejections — is timed
/// (#3155). `record` is injected so tests observe the recording call itself
/// (the process-wide histogram is shared by concurrently running tests).
async fn handle_client_frame_timed(
    server: &ServerImpl,
    registry: &Arc<Registry>,
    conn: &Arc<Connection>,
    default_worker: &str,
    frame: ClientFrame,
    channel: Channel,
    record: impl FnOnce(std::time::Duration),
) {
    let start = std::time::Instant::now();
    let mut deferred = None;
    handle_client_frame_body(
        server,
        registry,
        conn,
        default_worker,
        frame,
        channel,
        &mut deferred,
    )
    .await;
    if let Some(work) = deferred {
        work.await;
    }
    record(start.elapsed());
}

/// What is left of a frame once [`handle_client_frame_body`] has returned.
///
/// That function's poll frame takes about 900 KiB of stack in a debug build,
/// because every arm has its own slots in it. An arm that awaits a deep call
/// chain inline adds that chain on top, which overflowed a worker thread's
/// 2 MiB stack on a forwarded deployment, and on a promotion or a leadership
/// hand-off, which rebuild the partition's Raft member (#5143). Boxing the chain
/// alone is not enough: this frame stays beneath it. Such an arm hands its work
/// back instead, and the caller awaits it without the dispatch's frame beneath it.
/// The frame is still handled in order: the reader awaits both.
type DeferredFrame<'a> = std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// Handles a `Deploy` frame. This node owns the deployment partition (a peer
/// only forwards a Deploy here when it does not). Process it centrally — durable
/// local deploy + broadcast to every peer — and return the deployment JSON.
async fn deploy_frame(
    server: &ServerImpl,
    conn: &Connection,
    corr: u64,
    resources: Vec<(String, String)>,
    tenant_id: Option<String>,
) {
    let (status, body) = match server
        .deploy_centralized(
            resources,
            tenant_id.unwrap_or_else(|| "<default>".to_string()),
        )
        .await
    {
        Ok(body) => (200, body),
        Err((status, message)) => (status, Value::String(message)),
    };
    conn.send(ServerFrame::CommandResult {
        corr,
        status,
        body: Some(body),
    });
}

/// Handles a `SetProcessDefinitionSuspension` frame. A non-owner gateway
/// forwarded it to the deploy-partition owner (#2179). Apply it locally only: a
/// node that no longer owns partition 0 answers 503 and never forwards again, so
/// two nodes that disagree on the owner cannot loop the frame.
async fn definition_suspension_frame(
    server: &ServerImpl,
    conn: &Connection,
    corr: u64,
    selection: DefinitionSelection,
    suspended: bool,
) {
    let (status, body) = match server
        .apply_definition_suspension_local(selection, suspended)
        .await
    {
        Ok(outcomes) => match serde_json::to_value(&outcomes) {
            Ok(body) => (200, body),
            Err(e) => (
                500,
                Value::String(format!(
                    "definition suspension outcome encoding failed: {e}"
                )),
            ),
        },
        Err((status, message)) => (status, Value::String(message)),
    };
    conn.send(ServerFrame::CommandResult {
        corr,
        status,
        body: Some(body),
    });
}

/// The frame dispatch behind [`handle_client_frame`]. It may `return` from any
/// arm: the caller records `nanobpm_stream_frame_processing_seconds` for it.
/// An arm with a deep inline call chain leaves it in `deferred`
/// ([`DeferredFrame`]).
async fn handle_client_frame_body<'a>(
    server: &'a ServerImpl,
    registry: &Arc<Registry>,
    conn: &'a Arc<Connection>,
    default_worker: &str,
    frame: ClientFrame,
    channel: Channel,
    deferred: &mut Option<DeferredFrame<'a>>,
) {
    // Record frame type
    let frame_type = match &frame {
        ClientFrame::Subscribe { .. } => "subscribe",
        ClientFrame::JobCredits { .. } => "job_credits",
        ClientFrame::CreateInstance { .. } => "create_instance",
        ClientFrame::CompleteJob { .. } => "complete_job",
        ClientFrame::FailJob { .. } => "fail_job",
        ClientFrame::ThrowError { .. } => "throw_error",
        ClientFrame::AwaitInstance { .. } => "await_instance",
        ClientFrame::Heartbeat => "heartbeat",
        ClientFrame::Deploy { .. } => "deploy",
        ClientFrame::InstallDeployment { .. } => "install_deployment",
        ClientFrame::InstallDeploymentIntoPartition { .. } => "install_deployment_into_partition",
        ClientFrame::InstallDeploymentSlice { .. } => "install_deployment_slice",
        ClientFrame::PublishMessage { .. } => "publish_message",
        ClientFrame::BroadcastSignal { .. } => "broadcast_signal",
        ClientFrame::CancelInstance { .. } => "cancel_instance",
        ClientFrame::SuspendInstance { .. } => "suspend_instance",
        ClientFrame::ResumeInstance { .. } => "resume_instance",
        ClientFrame::DeleteInstanceHistory { .. } => "delete_instance_history",
        ClientFrame::DeleteDecisionInstance { .. } => "delete_decision_instance",
        ClientFrame::ForwardInstanceLessCreate { .. } => "forward_instance_less_create",
        ClientFrame::SetProcessDefinitionSuspension { .. } => "set_process_definition_suspension",
        ClientFrame::ListDefinitionInstances { .. } => "list_definition_instances",
        ClientFrame::ListDecisionRequirementsEvaluations { .. } => {
            "list_decision_requirements_evaluations"
        }
        ClientFrame::ListDecisionEvaluations { .. } => "list_decision_evaluations",
        ClientFrame::CollectInstanceFacts { .. } => "collect_instance_facts",
        ClientFrame::QueryUsageMetrics { .. } => "query_usage_metrics",
        ClientFrame::DeleteResource { .. } => "delete_resource",
        ClientFrame::MigrateInstance { .. } => "migrate_instance",
        ClientFrame::ModifyInstance { .. } => "modify_instance",
        ClientFrame::RouteSubscription { .. } => "route_subscription",
        ClientFrame::AwaitPendingOpens { .. } => "await_pending_opens",
        ClientFrame::ConfirmLeaderQuorum { .. } => "confirm_leader_quorum",
        ClientFrame::RaftReadIndex { .. } => "raft_read_index",
        ClientFrame::ReadModelPeer { .. } => "read_model_peer",
        ClientFrame::ReplicaLineage { .. } => "replica_lineage",
        ClientFrame::ReplicaStatus { .. } => "replica_status",
        ClientFrame::LayoutGroup { .. } => "layout_group",
        ClientFrame::UpdateJobRetries { .. } => "update_job_retries",
        ClientFrame::UpdateJobTimeout { .. } => "update_job_timeout",
        ClientFrame::UpdateJob { .. } => "update_job",
        ClientFrame::ReleaseJobActivation { .. } => "release_job_activation",
        ClientFrame::ForwardAgentInstance { .. } => "forward_agent_instance",
        ClientFrame::ResolveIncident { .. } => "resolve_incident",
        ClientFrame::ApplyClusterVariable { .. } => "apply_cluster_variable",
        ClientFrame::ExportingPhase { .. } => "exporting_phase",
        ClientFrame::ExportingReplicaPhase { .. } => "exporting_replica_phase",
        ClientFrame::PromotionLineages { .. } => "promotion_lineages",
        ClientFrame::HistoryExchange { .. } => "history_exchange",
        ClientFrame::ApplyIdentityCommand { .. } => "apply_identity_command",
        ClientFrame::ApplyResourceDeletion { .. } => "apply_resource_deletion",
        ClientFrame::ApplyResourceDeletionFence { .. } => "apply_resource_deletion_fence",
        ClientFrame::SetVariables { .. } => "set_variables",
        ClientFrame::ActivateJobs { .. } => "activate_jobs",
        ClientFrame::GetByKey { .. } => "get_by_key",
        ClientFrame::ForwardUserTask { .. } => "forward_user_task",
        ClientFrame::ForwardAdHocActivation { .. } => "forward_ad_hoc_activation",
        ClientFrame::ForwardCreate { .. } => "forward_create",
        ClientFrame::Raft { .. } => "raft",
        ClientFrame::LeaseDigest { .. } => "lease_digest",
        ClientFrame::RetirementDigest { .. } => "retirement_digest",
        ClientFrame::RetirementWatermark { .. } => "retirement_watermark",
        ClientFrame::Promote { .. } => "promote",
        ClientFrame::PromoteSync { .. } => "promote_sync",
        ClientFrame::SetSlaMode { .. } => "set_sla_mode",
        ClientFrame::PressureReport { .. } => "pressure_report",
        ClientFrame::EndCompletionWaits => "end_completion_waits",
        ClientFrame::SolicitPromotions { .. } => "solicit_promotions",
        ClientFrame::RequestHandoff { .. } => "request_handoff",
        ClientFrame::HandoffAck { .. } => "handoff_ack",
        ClientFrame::HandoffReserved { .. } => "handoff_reserved",
        ClientFrame::HandoffComplete { .. } => "handoff_complete",
        ClientFrame::HandoffFailed { .. } => "handoff_failed",
    };
    crate::metrics::record_stream_frame(frame_type);
    #[cfg(test)]
    if let Some(probe) = server
        .frame_work_kind_for_test
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
    {
        let _ = probe.send((
            frame_type,
            nano_server_storage::caller_scope::is_client_command(),
            nano_server_storage::caller_scope::is_continuation(),
        ));
    }

    match frame {
        ClientFrame::Subscribe {
            job_type,
            with_lease,
            job_credits,
            fetch_variable,
            timeout,
            worker,
            tenant_ids,
            tenant_filter,
        } => {
            let caller = nano_server_raft::caller::current();
            // `ASSIGNED` admits the subscriber's tenant memberships when tenant
            // checks are enforced (#2620), resolved from replicated identity.
            let assigned = match tenant_filter {
                Some(nano_falcon_protocol::TenantFilter::Assigned) => {
                    server.subscriber_assigned_tenants(caller.clone()).await
                }
                _ => None,
            };
            let sub = Arc::new(Subscription {
                serves_tenant: AtomicBool::new(nano_falcon_protocol::tenant_scope_admits(
                    tenant_ids.as_deref(),
                    tenant_filter,
                    assigned.as_deref(),
                    nanobpmn_engine_core::DEFAULT_TENANT,
                    nanobpmn_engine_core::DEFAULT_TENANT,
                )),
                assigned: matches!(
                    tenant_filter,
                    Some(nano_falcon_protocol::TenantFilter::Assigned)
                ),
                with_lease,
                worker: worker.unwrap_or_else(|| {
                    if default_worker.is_empty() {
                        format!("stream-{}", conn.id)
                    } else {
                        default_worker.to_string()
                    }
                }),
                timeout: timeout.filter(|&t| t > 0).unwrap_or(DEFAULT_JOB_LOCK_MS),
                fetch_variable: fetch_variable.filter(|names| !names.is_empty()),
                credits: AtomicI64::new(job_credits.max(0)),
                caller,
            });
            {
                let mut subs = conn.subs.lock().unwrap_or_else(|e| e.into_inner());
                if !admit_subscription(
                    subs.len(),
                    subs.contains_key(&job_type),
                    conn.limits.max_subscriptions,
                ) {
                    drop(subs);
                    crate::metrics::record_stream_frame("rejected_subscription_cap");
                    conn.send(ServerFrame::CommandResult {
                        corr: 0,
                        status: 429,
                        // Uncorrelated (corr 0): the body names the refused
                        // job type so the client can surface and unrecord it.
                        body: Some(serde_json::json!({
                            "error": format!(
                                "subscription limit of {} job types per connection reached",
                                conn.limits.max_subscriptions
                            ),
                            "jobType": job_type,
                        })),
                    });
                    return;
                }
                subs.insert(job_type.clone(), sub);
            }
            registry.index(&job_type, conn.id);
            // A new subscription may have a backlog waiting: wake the dispatcher.
            server.dispatch_wake_handle().notify_one();
        }
        ClientFrame::JobCredits { job_type, n } => {
            if let Some(sub) = conn
                .subs
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&job_type)
            {
                saturating_credit_add(&sub.credits, n);
            }
            server.dispatch_wake_handle().notify_one();
        }
        ClientFrame::CreateInstance {
            corr,
            process_definition_id,
            process_definition_key,
            variables,
            await_completion,
            fetch_variables,
            request_timeout,
            rest,
        } => {
            // Consume a submission credit (intake metering). The client is
            // expected to hold one; we still account so the top-up pass refills.
            // Enforced window (#2302): a create sent without a held credit is
            // refused rather than admitted, so the window is a real bound. The
            // check and decrement are one atomic step (no rollback window).
            let Some(before) = consume_submission_credit(
                &conn.submission_outstanding,
                conn.limits.enforce_submission_window,
            ) else {
                crate::metrics::record_stream_frame("rejected_submission_window");
                conn.send(ServerFrame::CommandResult {
                    corr,
                    status: 429,
                    body: Some(Value::String(
                        "submission window exhausted; wait for SubmissionCredits".to_string(),
                    )),
                });
                return;
            };
            // If we just consumed the last credit (or went negative), the client
            // is about to stall waiting for top-up.
            if before <= 1 {
                crate::metrics::record_stream_credit_stall();
            }

            // Cluster-wide create placement (fire-and-forget only). Round-robin
            // over every partition: when the placement lands on a peer-owned
            // partition, forward the create there so a producer on one connection
            // spreads instances across the whole cluster instead of piling every
            // one onto this gateway's own partitions. `awaitCompletion` creates
            // skip placement and stay local, because the completion wait reads
            // this node's per-partition read store and cannot see a peer's
            // instance. A local placement (`None`) falls through to the in-process
            // create below. The forwarded create is counted on the owner (its
            // `create_forwarded`), so per-node metrics reflect the real placement.
            let awaiting = await_completion.unwrap_or(false);
            // Reserve the completion-wait permit BEFORE creating or acknowledging
            // the instance (#2302): rejecting after a 200 would send a second,
            // ignored result and leave the client's await pending forever.
            let await_slot = if awaiting {
                match reserve_await_slot(server, conn, corr, true) {
                    Some(slot) => Some(slot),
                    None => {
                        // The consumed submission credit produced no create: hand
                        // it back so the window does not shrink.
                        grant_submission_credit_if_clear(server, conn, 1);
                        return;
                    }
                }
            } else {
                None
            };
            // A frame carrying any REST-only create field (#2619) is applied
            // through the REST create path, so businessId, tags,
            // operationReference, version pinning and the rest behave exactly
            // as over REST. The completion wait stays FALCON's own.
            //
            // Placement mirrors the fast path: an awaited create stays on THIS
            // node (the completion wait reads this node's read store and cannot
            // see a peer's instance), while a fire-and-forget create is placed
            // cluster-wide. Likewise a fire-and-forget create under Raft holds an
            // in-flight-create slot and is spawned so the reader loop is not
            // serialized behind the commit; awaited (or slot-starved, or
            // non-Raft) creates run inline exactly as on the fast path.
            if !rest.is_empty() {
                let placement = rest_create_placement(awaiting);
                let raft_active = server.raft_replicated();
                let create_permit = if !awaiting && raft_active {
                    conn.create_slots.clone().try_acquire_owned().ok()
                } else {
                    None
                };
                let spawn_permit = create_permit
                    .filter(|_| should_spawn_fire_and_forget(awaiting, raft_active, true));
                let task = {
                    let server = server.clone();
                    let conn = conn.clone();
                    async move {
                        let outcome = create_via_rest_path(
                            &server,
                            process_definition_id,
                            process_definition_key,
                            variables,
                            rest,
                            placement,
                        )
                        .await;
                        finish_rest_create(
                            &server,
                            &conn,
                            corr,
                            outcome,
                            await_slot,
                            fetch_variables,
                            request_timeout,
                        );
                    }
                };
                if let Some(permit) = spawn_permit {
                    nano_server_raft::caller::spawn(async move {
                        // Held until the create resolves (frees the slot on drop).
                        let _create_permit = permit;
                        task.await;
                    });
                } else {
                    task.await;
                }
                return;
            }
            let raft_active = server.raft_replicated();
            // Acquire an in-flight-create slot if this create is eligible for the
            // spawn path (non-await, under Raft). The permit is moved into the
            // spawned task and held until the create resolves, so the concurrent
            // balloon of pinned variable payloads stays bounded to ~one window per
            // socket. Gating here on slot availability (not submission credit)
            // keeps a credit-starved-by-pressure connection's completions flowing:
            // it still holds free slots and so still spawns rather than serializing
            // its reader. See `should_spawn_fire_and_forget`.
            let create_permit = if !awaiting && raft_active {
                conn.create_slots.clone().try_acquire_owned().ok()
            } else {
                None
            };
            // Under Raft, both `create_for_stream` (local propose) and
            // `create_forwarded_stream` (peer round-trip) await a full quorum
            // commit. Awaiting them inline serializes a producer's connection one
            // commit at a time (~1/commit-latency), the dominant cause of the
            // cluster create collapse. Fire-and-forget creates are independent and
            // corr-tagged, so spawn them: the reader loop reads the next frame
            // immediately and concurrent proposes batch through the per-partition
            // Raft Batcher. `awaitCompletion` creates stay on the inline path below
            // (the completion wait must read this node's read store). The non-Raft
            // single-node fast path is likewise unchanged.
            if let Some(permit) =
                create_permit.filter(|_| should_spawn_fire_and_forget(awaiting, raft_active, true))
            {
                let server = server.clone();
                let conn = conn.clone();
                nano_server_raft::caller::spawn(async move {
                    // Held for the life of the spawned create; released on drop,
                    // freeing the in-flight slot for the next create on this socket.
                    let _create_permit = permit;
                    if let Some(node) = server.stream_create_placement() {
                        match server
                            .create_forwarded_stream_rerouting(
                                node,
                                process_definition_id.clone(),
                                process_definition_key.clone(),
                                variables.clone(),
                            )
                            .await
                        {
                            Some(Ok((instance_key, sync_completed))) => {
                                conn.send(ServerFrame::CommandResult {
                                    corr,
                                    status: 200,
                                    body: Some(serde_json::json!({
                                        "processInstanceKey": instance_key.to_string(),
                                        "processCompleted": sync_completed,
                                    })),
                                });
                            }
                            Some(Err((status, message))) => {
                                conn.send(ServerFrame::CommandResult {
                                    corr,
                                    status,
                                    body: Some(Value::String(message)),
                                });
                            }
                            None => {
                                // Whole cluster shed: create locally (this node
                                // already passed its own admission gate).
                                let vars = to_engine_vars(variables);
                                match server
                                    .create_for_stream(
                                        process_definition_id,
                                        process_definition_key,
                                        vars,
                                    )
                                    .await
                                {
                                    Ok((instance_key, sync_completed)) => {
                                        conn.send(ServerFrame::CommandResult {
                                            corr,
                                            status: 200,
                                            body: Some(serde_json::json!({
                                                "processInstanceKey": instance_key.to_string(),
                                                "processCompleted": sync_completed,
                                            })),
                                        });
                                    }
                                    Err((status, message)) => {
                                        conn.send(ServerFrame::CommandResult {
                                            corr,
                                            status,
                                            body: Some(Value::String(message)),
                                        });
                                    }
                                }
                            }
                        }
                    } else {
                        let vars = to_engine_vars(variables);
                        match server
                            .create_for_stream(process_definition_id, process_definition_key, vars)
                            .await
                        {
                            Ok((instance_key, sync_completed)) => {
                                conn.send(ServerFrame::CommandResult {
                                    corr,
                                    status: 200,
                                    body: Some(serde_json::json!({
                                        "processInstanceKey": instance_key.to_string(),
                                        "processCompleted": sync_completed,
                                    })),
                                });
                            }
                            Err((status, message)) => {
                                conn.send(ServerFrame::CommandResult {
                                    corr,
                                    status,
                                    body: Some(Value::String(message)),
                                });
                            }
                        }
                    }
                    grant_submission_credit_if_clear(&server, &conn, 1);
                });
                return;
            }
            if !awaiting && let Some(node) = server.stream_create_placement() {
                match server
                    .create_forwarded_stream_rerouting(
                        node,
                        process_definition_id.clone(),
                        process_definition_key.clone(),
                        variables.clone(),
                    )
                    .await
                {
                    Some(Ok((instance_key, sync_completed))) => {
                        conn.send(ServerFrame::CommandResult {
                            corr,
                            status: 200,
                            body: Some(serde_json::json!({
                                "processInstanceKey": instance_key.to_string(),
                                "processCompleted": sync_completed,
                            })),
                        });
                        grant_submission_credit_if_clear(server, conn, 1);
                    }
                    Some(Err((status, message))) => {
                        conn.send(ServerFrame::CommandResult {
                            corr,
                            status,
                            body: Some(Value::String(message)),
                        });
                        grant_submission_credit_if_clear(server, conn, 1);
                    }
                    None => {
                        let vars = to_engine_vars(variables);
                        match server
                            .create_for_stream(process_definition_id, process_definition_key, vars)
                            .await
                        {
                            Ok((instance_key, sync_completed)) => {
                                conn.send(ServerFrame::CommandResult {
                                    corr,
                                    status: 200,
                                    body: Some(serde_json::json!({
                                        "processInstanceKey": instance_key.to_string(),
                                        "processCompleted": sync_completed,
                                    })),
                                });
                            }
                            Err((status, message)) => {
                                conn.send(ServerFrame::CommandResult {
                                    corr,
                                    status,
                                    body: Some(Value::String(message)),
                                });
                            }
                        }
                        grant_submission_credit_if_clear(server, conn, 1);
                    }
                }
                return;
            }

            let vars = to_engine_vars(variables);
            match server
                .create_for_stream(process_definition_id, process_definition_key, vars)
                .await
            {
                Ok((instance_key, sync_completed)) => {
                    conn.send(ServerFrame::CommandResult {
                        corr,
                        status: 200,
                        body: Some(serde_json::json!({
                            "processInstanceKey": instance_key.to_string(),
                            "processCompleted": sync_completed,
                        })),
                    });
                    if let Some(slot) = await_slot {
                        // Emit completion asynchronously (the task returns
                        // immediately if the instance is already terminal).
                        spawn_await_completion(
                            slot,
                            server.clone(),
                            conn.clone(),
                            corr,
                            instance_key,
                            fetch_variables,
                            request_timeout,
                        );
                    }
                    // Replenish one submission credit if the engine has headroom.
                    grant_submission_credit_if_clear(server, conn, 1);
                }
                Err((status, message)) => {
                    conn.send(ServerFrame::CommandResult {
                        corr,
                        status,
                        body: Some(Value::String(message)),
                    });
                    grant_submission_credit_if_clear(server, conn, 1);
                }
            }
        }
        ClientFrame::CompleteJob {
            corr,
            job_key,
            lease_token,
            job_lease_token,
            variables,
            adhoc_result,
            task_result,
            business_id,
        } => {
            let Some(lease_token) =
                reconcile_falcon_lease(conn, corr, channel, job_lease_token, lease_token)
            else {
                return;
            };
            let Some(key) = parse_job_key(conn, corr, &job_key) else {
                return;
            };
            // Cluster: a worker attached here may complete a job a peer owns
            // (job aggregation). Forward to the owner; local jobs stay on the
            // pipelined fast path. Single-node always owns every key.
            if let Some(node) = server.job_route(key) {
                crate::metrics::record_complete_outcome("route_forward");
                let server = server.clone();
                spawn_forward_stream_reply(conn, corr, async move {
                    let outcome = server
                        .forward_complete_job_stream(
                            node,
                            key,
                            crate::JobCompletion {
                                lease_token,
                                variables,
                                adhoc_result,
                                task_result,
                                business_id,
                            },
                        )
                        .await;
                    crate::metrics::record_complete_outcome(if outcome.0 < 300 {
                        "forward_ok"
                    } else {
                        "forward_err"
                    });
                    outcome
                });
            } else {
                crate::metrics::record_complete_outcome("route_local");
                let vars = to_engine_vars(variables);
                let started = Instant::now();
                if !server.raft_replicated() {
                    pipeline_job_command(
                        conn,
                        corr,
                        server
                            .complete_job_for_stream_with_lease(
                                key,
                                lease_token,
                                vars,
                                adhoc_result,
                                task_result,
                                business_id,
                            )
                            .await,
                        started,
                    );
                } else {
                    // Under Raft, `complete_job_for_stream` awaits the full quorum
                    // commit; spawn it so the reader loop isn't serialized one commit
                    // at a time (see `spawn_job_command`).
                    let server = server.clone();
                    let conn = conn.clone();
                    nano_server_raft::caller::spawn(async move {
                        let outcome = server
                            .complete_job_for_stream_with_lease(
                                key,
                                lease_token,
                                vars,
                                adhoc_result,
                                task_result,
                                business_id,
                            )
                            .await;
                        pipeline_job_command(&conn, corr, outcome, started);
                    });
                }
            }
        }
        ClientFrame::FailJob {
            corr,
            job_key,
            lease_token,
            job_lease_token,
            retries,
            error_message,
            retry_back_off,
            variables,
        } => {
            let retry_back_off = retry_back_off.unwrap_or(0);
            let Some(lease_token) =
                reconcile_falcon_lease(conn, corr, channel, job_lease_token, lease_token)
            else {
                return;
            };
            let Some(key) = parse_job_key(conn, corr, &job_key) else {
                return;
            };
            if let Some(node) = server.job_route(key) {
                let server = server.clone();
                let retries = retries.unwrap_or(0);
                let error_message = error_message.unwrap_or_default();
                spawn_forward_stream_reply(conn, corr, async move {
                    server
                        .forward_fail_job_stream(
                            node,
                            key,
                            lease_token,
                            retries,
                            error_message,
                            retry_back_off,
                            variables,
                        )
                        .await
                });
            } else {
                let retries = retries.unwrap_or(0);
                let error_message = error_message.unwrap_or_default();
                let vars = to_engine_vars(variables);
                let started = Instant::now();
                if !server.raft_replicated() {
                    let outcome = server
                        .fail_job_for_stream_with_lease(
                            key,
                            lease_token,
                            retries,
                            error_message,
                            retry_back_off,
                            vars,
                        )
                        .await;
                    pipeline_job_command(conn, corr, outcome, started);
                } else {
                    let server = server.clone();
                    let conn = conn.clone();
                    nano_server_raft::caller::spawn(async move {
                        let outcome = server
                            .fail_job_for_stream_with_lease(
                                key,
                                lease_token,
                                retries,
                                error_message,
                                retry_back_off,
                                vars,
                            )
                            .await;
                        pipeline_job_command(&conn, corr, outcome, started);
                    });
                }
            }
        }
        ClientFrame::ThrowError {
            corr,
            job_key,
            lease_token,
            job_lease_token,
            error_code,
            error_message,
            variables,
        } => {
            let Some(lease_token) =
                reconcile_falcon_lease(conn, corr, channel, job_lease_token, lease_token)
            else {
                return;
            };
            let Some(key) = parse_job_key(conn, corr, &job_key) else {
                return;
            };
            if let Some(node) = server.job_route(key) {
                let server = server.clone();
                let error_code = error_code.clone();
                let error_message = error_message.clone().unwrap_or_default();
                spawn_forward_stream_reply(conn, corr, async move {
                    server
                        .forward_throw_error_stream(
                            node,
                            key,
                            lease_token,
                            error_code,
                            error_message,
                            variables,
                        )
                        .await
                });
            } else {
                let error_message = error_message.unwrap_or_default();
                let vars = to_engine_vars(variables);
                let started = Instant::now();
                if !server.raft_replicated() {
                    let outcome = server
                        .throw_error_for_stream_with_lease(
                            key,
                            lease_token,
                            error_code,
                            error_message,
                            vars,
                        )
                        .await;
                    pipeline_job_command(conn, corr, outcome, started);
                } else {
                    let server = server.clone();
                    let conn = conn.clone();
                    nano_server_raft::caller::spawn(async move {
                        let outcome = server
                            .throw_error_for_stream_with_lease(
                                key,
                                lease_token,
                                error_code,
                                error_message,
                                vars,
                            )
                            .await;
                        pipeline_job_command(&conn, corr, outcome, started);
                    });
                }
            }
        }
        ClientFrame::AwaitInstance {
            corr,
            process_instance_key,
            fetch_variables,
            request_timeout,
        } => match process_instance_key.parse::<nanobpmn_engine_core::Key>() {
            Ok(instance_key) => {
                // Reuse the same async await path as `CreateInstance{awaitCompletion}`:
                // it resolves immediately for an already-terminal (possibly evicted)
                // instance, since the read model is durable history.
                let Some(slot) = reserve_await_slot(server, conn, corr, false) else {
                    return;
                };
                spawn_await_completion(
                    slot,
                    server.clone(),
                    conn.clone(),
                    corr,
                    instance_key,
                    fetch_variables,
                    request_timeout,
                );
            }
            Err(_) => {
                conn.send(ServerFrame::CommandResult {
                    corr,
                    status: 404,
                    body: Some(Value::String(format!(
                        "Process instance key '{process_instance_key}' is not a valid key."
                    ))),
                });
            }
        },
        ClientFrame::Heartbeat => {}
        ClientFrame::Deploy {
            corr,
            resources,
            tenant_id,
        } => {
            *deferred = Some(Box::pin(deploy_frame(
                server, conn, corr, resources, tenant_id,
            )));
        }
        ClientFrame::SetProcessDefinitionSuspension {
            corr,
            selection,
            suspended,
        } => {
            *deferred = Some(Box::pin(definition_suspension_frame(
                server, conn, corr, selection, suspended,
            )));
        }
        ClientFrame::ListDecisionRequirementsEvaluations {
            corr,
            decision_requirements_key,
            page,
        } => {
            // A gateway collecting a DRD `deleteHistory` batch (#2478
            // review): this node's evaluations, live and archived, behind its
            // own Raft fence — or a non-200, never a partial list.
            // Spawned (#3479 review): its fence may probe a peer's Raft
            // leader whose reader awaits a reciprocal collection on this link.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let keys = server
                    .local_decision_requirements_history_keys(decision_requirements_key)
                    .await;
                conn.send(key_listing_reply(corr, page, keys));
            });
        }
        ClientFrame::ForwardInstanceLessCreate {
            corr,
            command,
            max_reply_bytes,
            forward_id,
            recover_only,
        } => {
            // A gateway leading no partition (#3680) forwards a decision or
            // conditional evaluation here; apply it on a partition this node
            // leads (never forwarded on) and answer with its events.
            //
            // Spawned, like `ForwardCreate` (#3680 review): the apply drives a
            // Raft commit and, for a conditional start, the subscription
            // routing, so awaiting it inline would stall every other frame on
            // this peer connection (job completions included). The reply is
            // tagged with `corr`, so its relaxed ordering is safe.
            //
            // The reply is a committed result: delivered through a slot
            // reserved before the apply and sliced to the peer's message cap
            // (#3690), against the smaller of both ends' receive limits.
            //
            // The forward id is claimed HERE, before the spawn (#3692), so a
            // gateway's recovery frame that races this one on a new
            // connection waits for it instead of reporting an unknown outcome.
            // A recovery without an id is never applied (#3692 review).
            let claim = server.forwarded_evaluations.claim_frame(
                forward_id.as_deref(),
                recover_only,
                std::time::Instant::now(),
            );
            let cap = reply_slice_cap(server.cluster_ws_cap(), max_reply_bytes);
            let server = server.clone();
            spawn_committed_reply(conn, corr, Some(cap), async move {
                match server
                    .apply_forwarded_instance_less_create_deduped(command, claim)
                    .await
                {
                    Ok(reply) => match serde_json::to_value(&reply) {
                        Ok(body) => (200, Some(body)),
                        Err(e) => (
                            500,
                            Some(Value::String(format!("events not encodable: {e}"))),
                        ),
                    },
                    Err((status, message)) => (status, Some(Value::String(message))),
                }
            });
        }
        ClientFrame::ListDecisionEvaluations { corr, filter, page } => {
            // A gateway collecting a filtered decision-deletion batch (#3206
            // review): this node's matching evaluations, live and archived,
            // behind its own Raft fence — or a non-200, never a partial list.
            // Spawned (#3479 review), like the listing above.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let keys = server.local_decision_evaluation_keys_json(filter).await;
                conn.send(key_listing_reply(corr, page, keys));
            });
        }
        ClientFrame::CollectInstanceFacts { corr, query, page } => {
            // A gateway collecting statistics or a batch selection across
            // every owner (#3282): this node's facts, behind its own Raft
            // fence — or a non-200, never a partial list.
            // With a `page` request (#3411), one byte-bounded fact page.
            // Spawned (#3479 review): reciprocal collections after leadership
            // transfers would otherwise park both readers behind each other's
            // leader probe.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let facts = server.local_instance_facts_json(query).await;
                conn.send(fact_listing_reply(corr, page, facts));
            });
        }
        ClientFrame::QueryUsageMetrics {
            corr,
            start_time,
            end_time,
            assignee_after,
            snapshot,
        } => {
            // A gateway serving `getUsageMetrics` (#3278): one page of the
            // usage ledger of this node's own partitions, after its Raft fence
            // (#3357 review), never fanned out again.
            let page = server
                .local_usage_page(start_time, end_time, assignee_after, snapshot)
                .await;
            let frame = match page
                .and_then(|p| serde_json::to_value(&p).map_err(|e| (500, e.to_string())))
            {
                Ok(body) => ServerFrame::CommandResult {
                    corr,
                    status: 200,
                    body: Some(body),
                },
                Err((status, e)) => ServerFrame::CommandResult {
                    corr,
                    status,
                    body: Some(Value::String(e)),
                },
            };
            conn.send(frame);
        }
        ClientFrame::ListDefinitionInstances {
            corr,
            process_definition_keys,
            suspended,
            terminating,
            ended,
            page,
        } => {
            if ended {
                // A gateway collecting a `deleteHistory` batch (#2281): this
                // node's ended instances, live and archived, after its own
                // projection barrier — or a non-200, never a partial list.
                // Spawned (#3479 review): the barrier may probe a peer's
                // Raft leader over a link whose reader is itself awaiting
                // this answer (a forwarded deletion's preflight), so the
                // reader loop must keep serving frames meanwhile.
                let server = server.clone();
                let conn = conn.clone();
                nano_server_raft::caller::spawn(async move {
                    let keys = server
                        .local_definition_history_keys(&process_definition_keys)
                        .await;
                    conn.send(key_listing_reply(corr, page, keys));
                });
                return;
            }
            // A gateway collecting a definition suspend/resume batch (#2205)
            // or a resource deletion's live check (#1954): answer from this
            // node's own read model only, never fan out again.
            let from = if terminating {
                nanobpmn_engine_core::ProcessInstanceState::Terminating
            } else if suspended {
                nanobpmn_engine_core::ProcessInstanceState::Suspended
            } else {
                nanobpmn_engine_core::ProcessInstanceState::Active
            };
            // Spawned (#4308): the keyed read runs on a blocking worker, never
            // on this connection's reader.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let keys = server
                    .local_definition_instance_keys_blocking(process_definition_keys, from)
                    .await;
                conn.send(key_listing_reply(corr, page, keys));
            });
        }
        ClientFrame::DeleteResource {
            corr,
            resource_key,
            operation_reference,
            delete_history,
            history_disposition,
        } => {
            // Spawned (#3479 review): the owner's history preflight asks the
            // forwarding peer for its history, whose fence may probe THIS
            // node's Raft leader over this very connection; serving the
            // deletion inline would leave that probe unread until timeout.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                // A non-owner gateway forwarded this to the deploy-partition owner
                // (#1954). Apply it locally only: a node that no longer owns
                // partition 0 answers 503 and never forwards again. The owner's
                // cleanup disposition rides the reply when asked (#3476).
                let frame = match server
                    .delete_resource_owned(resource_key, operation_reference, delete_history)
                    .await
                {
                    Ok(outcome) => ServerFrame::CommandResult {
                        corr,
                        status: 200,
                        body: crate::resource_deletion_disposition::encode_forwarded_deletion(
                            outcome,
                            history_disposition,
                        ),
                    },
                    Err((status, message)) => ServerFrame::CommandResult {
                        corr,
                        status,
                        body: Some(Value::String(message)),
                    },
                };
                conn.send(frame);
            });
        }
        ClientFrame::InstallDeploymentIntoPartition {
            corr,
            version,
            partition: p,
            events,
            stage,
            fragment,
        } => {
            // Under Raft (#2284): into partition `p`'s own log, never out of
            // it. A frame version that is unknown or disagrees with its stage
            // (#2387) or fragment (#2420) fails closed (the upgrade boundary).
            let expected =
                nano_falcon_protocol::install_into_partition_version_for(stage, fragment.as_ref());
            let outcome = if version == expected {
                server
                    .propose_deployment_install_local(p, events, stage, fragment)
                    .await
            } else {
                Err((
                    400,
                    install_into_partition_version_error(version, stage, fragment.as_ref()),
                ))
            };
            let (status, body) = match outcome {
                Ok(()) => (200, None),
                Err((status, detail)) => (status, Some(Value::from(detail))),
            };
            conn.send(ServerFrame::CommandResult { corr, status, body });
        }
        ClientFrame::InstallDeployment {
            corr,
            events,
            operation_reference,
        } => {
            // #2447 review: a fenced or non-durable install is a non-2xx.
            let (status, body) = match server
                .install_replicated_deployment(events, operation_reference)
                .await
            {
                Ok(()) => (200, None),
                Err((status, detail)) => (status, Some(Value::from(detail))),
            };
            conn.send(ServerFrame::CommandResult { corr, status, body });
        }
        ClientFrame::InstallDeploymentSlice {
            corr,
            transfer,
            seq,
            bytes,
            last,
            operation_reference,
        } => {
            // #3166: an install too large for one frame, reassembled here and
            // installed atomically on its last slice.
            let (status, body) = match server
                .install_replicated_deployment_slice(
                    transfer,
                    seq,
                    &bytes,
                    last,
                    operation_reference,
                )
                .await
            {
                Ok(()) => (200, None),
                Err((status, detail)) => (status, Some(Value::from(detail))),
            };
            conn.send(ServerFrame::CommandResult { corr, status, body });
        }
        ClientFrame::PublishMessage {
            corr,
            name,
            correlation_key,
            variables,
            business_id,
            only_partitions,
            operation_reference,
            message_key,
            time_to_live,
            message_id,
            deadline,
            synchronous_correlation,
        } => {
            // Only an OMITTED key selects the minting path: a present but
            // unparseable key is a corrupt publication identity and must be
            // rejected, never silently replaced by a freshly minted one (#1434).
            let message_key = match message_key.map(|k| k.parse::<u64>()).transpose() {
                Ok(k) => k,
                Err(e) => {
                    conn.send(ServerFrame::CommandResult {
                        corr,
                        status: 400,
                        body: Some(Value::String(format!("invalid messageKey: {e}"))),
                    });
                    return;
                }
            };
            let vars = to_engine_vars(variables);
            let crate::LocalPublish {
                message_key,
                instance,
                correlated,
                deadline: message_deadline,
                failed: local_failed,
                rejected,
                ..
            } = match server
                .correlate_message_local_tracked(
                    name,
                    correlation_key,
                    vars,
                    business_id,
                    only_partitions,
                    operation_reference,
                    message_key,
                    // Zeebe buffering (#1943), threaded from the gateway.
                    &crate::MessageBuffering {
                        time_to_live,
                        message_id,
                        deadline,
                        synchronous_correlation,
                    },
                )
                .await
            {
                Ok(correlated) => correlated,
                Err(e) => {
                    // No generated validator guards Falcon frames: the engine's
                    // business-id check is the gate (#1295 review). A duplicate
                    // `messageId` answers 409 (#1943).
                    conn.send(ServerFrame::CommandResult {
                        corr,
                        status: crate::publish_rejection_status(&e),
                        body: Some(Value::String(e.to_string())),
                    });
                    return;
                }
            };
            // A definite refusal that applied nothing here (#2609): answer its
            // own 4xx so the originator reports the rejection, not an
            // ambiguous (possibly committed) outcome.
            if let Some((status, detail)) = rejected {
                conn.send(ServerFrame::CommandResult {
                    corr,
                    status,
                    body: Some(Value::String(detail)),
                });
                return;
            }
            // Correlation may have advanced a token onto a service task on one of
            // this peer's partitions, creating an activatable job: wake pollers.
            server.signal_jobs_available();
            conn.send(ServerFrame::CommandResult {
                corr,
                // A failed local apply is ambiguous (it may have committed under
                // a key it never returned): never a 200, or the originator would
                // treat it as a no-op and re-send unkeyed (PR #1786 review).
                status: crate::publish_peer_reply_status(local_failed),
                body: Some(serde_json::json!({
                    // `None` only when this peer owns no target partition, which
                    // the fan-out never targets; serialised as JSON null so the
                    // caller falls back rather than reading a bogus key.
                    "messageKey": message_key.map(|k| k.to_string()),
                    "correlatedInstanceKey": instance.map(|k| k.to_string()),
                    // The buffered publication's absolute deadline (#1943
                    // review), so the originator's partition-0 delivery keeps it.
                    (crate::PEER_MESSAGE_DEADLINE_FIELD): message_deadline.map(|d| d.to_string()),
                    // Delivery including a dispatched start (#3454), so the
                    // originator never reports a later refusal as definite.
                    (crate::PEER_MESSAGE_CORRELATED_FIELD): correlated,
                })),
            });
        }
        ClientFrame::BroadcastSignal {
            corr,
            signal_name,
            variables,
            only_partitions,
            operation_reference,
            signal_key,
        } => {
            // Only an OMITTED key selects the minting path: a present but
            // unparseable key is a corrupt broadcast identity (#2168).
            let signal_key = match signal_key.map(|k| k.parse::<u64>()).transpose() {
                Ok(k) => k,
                Err(e) => {
                    conn.send(ServerFrame::CommandResult {
                        corr,
                        status: 400,
                        body: Some(Value::String(format!("invalid signalKey: {e}"))),
                    });
                    return;
                }
            };
            // Spawned (#2168 review): the local apply drives follow-up
            // routing that may forward back to the very peer whose link this
            // reader serves; holding the reader for it would make two nodes
            // broadcasting to each other wait on themselves, and stall every
            // unrelated frame on the link meanwhile.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let out = server
                    .broadcast_signal_local(
                        signal_name.clone(),
                        to_engine_vars(variables.clone()),
                        only_partitions,
                        operation_reference,
                        signal_key,
                    )
                    .await;
                let signal_key = signal_key.or_else(|| out.events.find(crate::signal_key_of));
                // Correlation may have advanced a token onto a service task.
                server.signal_jobs_available();
                conn.send(ServerFrame::CommandResult {
                    corr,
                    // A failed local apply is ambiguous: never a 200 (see
                    // `publish_peer_reply_status`); a definite rejection
                    // answers its own 4xx (#2609).
                    status: crate::signal_peer_reply_status(
                        !out.failed.is_empty(),
                        out.rejected.as_ref().map(|(status, _)| *status),
                    ),
                    body: Some(crate::signal_broadcast::peer_reply_body(signal_key, &out)),
                });
                // As the reply promised (`PEER_OWNS_FAILED_FIELD`).
                if !out.failed.is_empty() {
                    server.continue_peer_signal_broadcast(
                        signal_name,
                        variables,
                        operation_reference,
                        signal_key,
                        out,
                    );
                }
            });
        }
        ClientFrame::CancelInstance {
            corr,
            instance_key,
            operation_reference,
        } => {
            forward_by_key_reply(conn, corr, &instance_key, |key| async move {
                server.cancel_instance_local(key, operation_reference).await
            })
            .await;
        }
        ClientFrame::SuspendInstance {
            corr,
            instance_key,
            operation_reference,
        } => {
            forward_by_key_reply(conn, corr, &instance_key, |key| async move {
                server
                    .suspend_instance_local(key, operation_reference)
                    .await
            })
            .await;
        }
        ClientFrame::DeleteInstanceHistory {
            corr,
            instance_key,
            operation_reference,
        } => {
            forward_by_key_reply(conn, corr, &instance_key, |key| async move {
                server
                    .delete_process_instance_history_local(key, operation_reference)
                    .await
            })
            .await;
        }
        ClientFrame::DeleteDecisionInstance {
            corr,
            decision_evaluation_key,
            instance_key,
            operation_reference,
            no_fan_out: _,
        } => {
            // #3140 review: an inbound by-key frame is ALWAYS resolved
            // locally (never fanned out), marker or not — an older peer
            // ignores `no_fan_out` and can route a probe back here without
            // it, so honouring a missing marker would recurse. Only the
            // gateway that received the client request fans out.
            // An empty `instance_key` (#2478 review): the gateway holds no row
            // of the evaluation, so this owner resolves it from its read
            // model (forwarding on to the partition leader if needed).
            let instance_key = (!instance_key.is_empty()).then(|| instance_key.parse::<u64>());
            forward_by_key_reply(conn, corr, &decision_evaluation_key, |key| async move {
                match instance_key {
                    None => {
                        server
                            .delete_decision_instance_resolving(key, operation_reference, false)
                            .await
                    }
                    Some(parsed) => {
                        let instance_key = parsed
                            .map_err(|_| (404, "Instance key is not a valid key.".to_string()))?;
                        server
                            .delete_decision_instance_local(instance_key, key, operation_reference)
                            .await
                    }
                }
            })
            .await;
        }
        ClientFrame::ResumeInstance {
            corr,
            instance_key,
            operation_reference,
        } => {
            forward_by_key_reply(conn, corr, &instance_key, |key| async move {
                server.resume_instance_local(key, operation_reference).await
            })
            .await;
        }
        ClientFrame::MigrateInstance {
            corr,
            instance_key,
            target_process_definition_key,
            mapping_instructions,
        } => {
            let target_key = match parse_migration_target_key(&target_process_definition_key) {
                Ok(k) => k,
                Err((status, message)) => {
                    conn.send(ServerFrame::CommandResult {
                        corr,
                        status,
                        body: Some(Value::String(message)),
                    });
                    return;
                }
            };
            forward_by_key_reply(conn, corr, &instance_key, |key| async move {
                server
                    .migrate_instance_local(key, target_key, mapping_instructions)
                    .await
            })
            .await;
        }
        ClientFrame::ModifyInstance {
            corr,
            instance_key,
            instructions,
        } => {
            forward_by_key_reply(conn, corr, &instance_key, |key| async move {
                server.modify_instance_local(key, instructions).await
            })
            .await;
        }
        ClientFrame::RouteSubscription {
            corr,
            event,
            operation_reference,
        } => {
            // The owner applies the routed command once and answers with a status
            // the source's bounded re-drive classifies (#1582): 200 delivered,
            // 503 not the leader (re-resolve and retry), 4xx permanent.
            let (status, message) = server
                .apply_routed_subscription_remote(event, operation_reference)
                .await;
            conn.send(ServerFrame::CommandResult {
                corr,
                status,
                body: (status != 200).then_some(serde_json::Value::String(message)),
            });
        }
        ClientFrame::AwaitPendingOpens {
            corr,
            name,
            correlation_key,
            deadline_ms,
        } => {
            // Cluster-wide publication gate (#1845): wait on THIS node's gate
            // only (never re-forward). Spawned, because the wait can last up to
            // the deadline and the reader loop must keep serving frames — in
            // particular the `RouteSubscription` that may be what releases it.
            // The wait is capped by this node's own gate deadline too.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let deadline = std::time::Duration::from_millis(deadline_ms)
                    .min(server.effective_publication_gate_deadline());
                let outcome = server
                    .publication_gate
                    .wait(&name, &correlation_key, deadline)
                    .await;
                conn.send(ServerFrame::CommandResult {
                    corr,
                    status: 200,
                    body: Some(serde_json::json!({ "outcome": outcome.as_wire() })),
                });
            });
        }
        ClientFrame::ConfirmLeaderQuorum {
            corr,
            partition,
            deadline_ms,
        } => {
            // Leader-quorum probe (#2925 review): answered from THIS node's
            // Raft group only (never re-forwarded). Spawned so the bounded
            // quorum round-trip never stalls the reader loop; the deadline is
            // capped by this node's own forward budget.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let deadline = std::time::Duration::from_millis(deadline_ms)
                    .min(crate::write_forward_timeout());
                let confirmed = server
                    .confirm_local_leader_quorum(partition, deadline)
                    .await;
                conn.send(ServerFrame::CommandResult {
                    corr,
                    status: if confirmed { 200 } else { 503 },
                    body: None,
                });
            });
        }
        ClientFrame::ReadModelPeer {
            corr,
            request,
            max_reply_bytes,
        } => {
            // Spawned: a copy or a search must not stall the reader loop.
            // Sliced: a chunk of a copy or a page of rows can exceed the
            // message limit of either end, which would close the connection.
            let cap = reply_slice_cap(server.cluster_ws_cap(), max_reply_bytes);
            let server = server.clone();
            spawn_committed_reply(conn, corr, Some(cap), async move {
                let (status, body) = server.answer_read_model_peer(request).await;
                (status, Some(body))
            });
        }
        // How much of each partition this node holds (#4684). Spawned: it asks
        // each Raft core, bounded, which must not stall the reader loop.
        ClientFrame::ReplicaLineage { corr, seal } => {
            let server = server.clone();
            spawn_partition_report(conn, corr, async move {
                server.replica_lineage_report(seal).await
            });
        }
        // The state of this node's own replicas (#4888): reads memory only.
        ClientFrame::ReplicaStatus { corr } => {
            let server = server.clone();
            spawn_partition_report(conn, corr, async move {
                serde_json::to_value(server.own_replica_status()).unwrap_or(Value::Null)
            });
        }
        ClientFrame::LayoutGroup { corr, rpc } => {
            // Spawned like `Raft` below: it may wait for a disk write.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let (status, body) = server.answer_layout_group(rpc).await;
                conn.send(ServerFrame::CommandResult {
                    corr,
                    status,
                    body: Some(body),
                });
            });
        }
        ClientFrame::RaftReadIndex {
            corr,
            partition,
            deadline_ms,
        } => {
            // Follower read index (#3529): answered from THIS node's Raft
            // group only (never re-forwarded), and only while it leads with
            // a live majority. Spawned so the bounded quorum round-trip never
            // stalls the reader loop; the deadline is capped by this node's
            // own forward budget.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let deadline = std::time::Duration::from_millis(deadline_ms)
                    .min(crate::write_forward_timeout());
                let frame = match server.local_leader_read_index(partition, deadline).await {
                    Ok((read_index, lineage)) => ServerFrame::CommandResult {
                        corr,
                        status: 200,
                        body: Some(crate::read_index_body(read_index, lineage)),
                    },
                    Err(message) => ServerFrame::CommandResult {
                        corr,
                        status: 503,
                        body: Some(Value::String(message)),
                    },
                };
                conn.send(frame);
            });
        }
        ClientFrame::UpdateJobRetries {
            corr,
            job_key,
            lease_token,
            job_lease_token,
            retries,
            operation_reference,
        } => {
            let Some(lease_token) =
                reconcile_falcon_lease(conn, corr, channel, job_lease_token, lease_token)
            else {
                return;
            };
            forward_by_key_reply(conn, corr, &job_key, |key| async move {
                server
                    .update_job_retries_local_with_lease(
                        key,
                        lease_token,
                        retries,
                        operation_reference,
                    )
                    .await
            })
            .await;
        }
        ClientFrame::UpdateJobTimeout {
            corr,
            job_key,
            lease_token,
            job_lease_token,
            timeout,
            operation_reference,
        } => {
            let Some(lease_token) =
                reconcile_falcon_lease(conn, corr, channel, job_lease_token, lease_token)
            else {
                return;
            };
            forward_by_key_reply(conn, corr, &job_key, |key| async move {
                server
                    .update_job_timeout_local_with_lease(
                        key,
                        lease_token,
                        timeout,
                        operation_reference,
                    )
                    .await
            })
            .await;
        }
        ClientFrame::ResolveIncident {
            corr,
            incident_key,
            operation_reference,
        } => {
            forward_by_key_reply(conn, corr, &incident_key, |key| async move {
                server
                    .resolve_incident_local(key, operation_reference)
                    .await
            })
            .await;
        }
        ClientFrame::ApplyIdentityCommand {
            corr,
            command,
            caller,
        } => {
            // A non-leader gateway forwarded this to the deploy-partition
            // leader (#2702). Apply it locally only, as the caller: a node
            // that no longer leads partition 0 answers 503 and never forwards
            // again.
            let reply = match nano_server_storage::caller_scope::scope(
                caller,
                server.apply_identity_command_local(command),
            )
            .await
            {
                Ok(events) => ServerFrame::CommandResult {
                    corr,
                    status: 200,
                    body: Some(serde_json::to_value(&*events).unwrap_or(Value::Null)),
                },
                Err(refusal) => ServerFrame::CommandResult {
                    corr,
                    status: refusal.0,
                    body: Some(crate::identity_forward::refusal_body(&refusal)),
                },
            };
            conn.send(reply);
        }
        ClientFrame::ApplyClusterVariable {
            corr,
            partition,
            command,
        } => {
            // The frame carries both replicated configuration families:
            // cluster variables (#1657) and global listeners (#3277).
            let applied = if crate::global_task_listeners::is_global_listener_command(&command) {
                server
                    .apply_global_task_listener_local(partition, command)
                    .await
                    .map(|record| serde_json::to_value(record).unwrap_or(Value::Null))
            } else {
                server
                    .apply_cluster_variable_local(partition, command)
                    .await
                    .map(|record| serde_json::to_value(record).unwrap_or(Value::Null))
            };
            let reply = match applied {
                Ok(record) => ServerFrame::CommandResult {
                    corr,
                    status: 200,
                    body: Some(record),
                },
                Err((status, message)) => ServerFrame::CommandResult {
                    corr,
                    status,
                    body: Some(Value::String(message)),
                },
            };
            conn.send(reply);
        }
        ClientFrame::ExportingPhase {
            corr,
            partition,
            phase,
            revision,
        } => {
            // Spawned, like `ForwardCreate`: a hard pause waits for a Raft
            // commit and then for the exporter's acknowledgement (up to
            // `EXPORTER_PAUSE_ACK_TIMEOUT`, #3448), so awaiting it inline would
            // stall every other frame multiplexed on this peer connection.
            // A committed phase change: the reply waits for writer room and is
            // never dropped (a dropped one turns a successful pause into a 503).
            let server = server.clone();
            spawn_committed_reply(conn, corr, None, async move {
                match server
                    .exporting_phase_local(partition, phase, revision)
                    .await
                {
                    Ok(phase) => (
                        200,
                        Some(serde_json::to_value(phase).unwrap_or(Value::Null)),
                    ),
                    Err((status, message)) => (status, Some(Value::String(message))),
                }
            });
        }
        ClientFrame::ExportingReplicaPhase { corr, partition } => {
            // #3740: this replica's own applied phase, read off its engine
            // actor. Spawned like `ExportingPhase`: a stalled engine actor has
            // no timeout here, so awaiting inline would block every other frame
            // multiplexed on this peer connection.
            let server = server.clone();
            spawn_committed_reply(conn, corr, None, async move {
                match server.exporting_replica_phase_local(partition).await {
                    Ok(phase) => (
                        200,
                        Some(serde_json::to_value(phase).unwrap_or(Value::Null)),
                    ),
                    Err((status, message)) => (status, Some(Value::String(message))),
                }
            });
        }
        ClientFrame::HistoryExchange {
            corr,
            partition,
            from: _,
            update,
        } => {
            // Spawned: the write waits for the mover, which retention can hold
            // for a whole archive upload, and awaiting it inline would stall
            // every other frame multiplexed on this peer connection.
            let store = server.store.clone();
            spawn_committed_reply(conn, corr, None, async move {
                match crate::split_history_tasks::receive(store, partition, update).await {
                    Ok(()) => (204, None),
                    Err((status, message)) => (status, Some(Value::String(message))),
                }
            });
        }
        ClientFrame::PromotionLineages { corr } => {
            // #3782: what this node knows of the partitions' current
            // lineages, read from in-memory state only (no engine actor).
            // Non-200 until boot lineage recovery is authoritative.
            let (status, body) = server.promotion_lineages_report();
            spawn_committed_reply(conn, corr, None, async move { (status, Some(body)) });
        }
        ClientFrame::ApplyResourceDeletion {
            corr,
            partition,
            resource_key,
            kind,
            operation_reference,
            drain,
        } => {
            let reply = match server
                .apply_resource_deletion_local(
                    partition,
                    resource_key,
                    kind,
                    operation_reference,
                    drain,
                )
                .await
            {
                Ok(()) => ServerFrame::CommandResult {
                    corr,
                    status: 200,
                    body: None,
                },
                Err((status, message)) => ServerFrame::CommandResult {
                    corr,
                    status,
                    body: Some(Value::String(message)),
                },
            };
            conn.send(reply);
        }
        ClientFrame::ApplyResourceDeletionFence {
            corr,
            partition,
            resource_key,
            release,
            operation_reference,
            attempt,
            drain,
        } => {
            let reply = match server
                .apply_resource_deletion_fence_local(
                    partition,
                    resource_key,
                    release,
                    attempt,
                    operation_reference,
                    drain,
                )
                .await
            {
                Ok(()) => ServerFrame::CommandResult {
                    corr,
                    status: 200,
                    body: None,
                },
                Err((status, message)) => ServerFrame::CommandResult {
                    corr,
                    status,
                    body: Some(Value::String(message)),
                },
            };
            conn.send(reply);
        }
        ClientFrame::SetVariables {
            corr,
            scope_key,
            variables,
            local,
            operation_reference,
        } => {
            let vars = to_engine_vars(variables);
            forward_by_key_reply(conn, corr, &scope_key, |key| async move {
                server
                    .set_variables_local(key, vars, local, operation_reference)
                    .await
            })
            .await;
        }
        ClientFrame::ForwardCreate {
            corr,
            process_definition_id,
            process_definition_key,
            variables,
            tags,
            business_id,
            await_completion,
            fetch_variables,
            request_timeout,
            origin_protocol,
            operation_reference,
            max_reply_bytes,
        } => {
            // Local-only: create on one of THIS peer's own partitions and answer
            // with the full result JSON. The peer never re-forwards, so there is
            // no placement loop.
            //
            // Spawned (not awaited inline): a forwarded create drives a full Raft
            // commit (quorum round-trip), so awaiting it here would serialize every
            // forwarded create at this connection's read loop — one commit at a
            // time — collapsing cluster create throughput to 1/(commit latency).
            // Each forwarded create is an independent instance and the reply is
            // tagged with `corr`, so relaxed reply ordering is safe (same rationale
            // as `pipeline_job_command` / `spawn_forward_stream_reply`). Spawning
            // lets concurrent forwarded creates batch through the partition Batcher.
            //
            // The reply is a committed result: delivered through a slot
            // reserved before the create and sliced to the peer's message cap
            // (#3690), against the smaller of both ends' receive limits.
            let vars = to_engine_vars(variables);
            let cap = reply_slice_cap(server.cluster_ws_cap(), max_reply_bytes);
            let server = server.clone();
            let peer_stops = conn.peer_stops.subscribe();
            spawn_committed_reply(conn, corr, Some(cap), async move {
                let create = server.create_forwarded(
                    process_definition_id,
                    process_definition_key,
                    vars,
                    tags,
                    business_id,
                    await_completion,
                    fetch_variables,
                    request_timeout,
                    origin_protocol.as_deref().unwrap_or("rest"),
                    operation_reference,
                );
                match crate::await_completion::until_caller_stops(peer_stops, create).await {
                    Ok(body) => (200, Some(body)),
                    Err((status, message)) => (status, Some(Value::String(message))),
                }
            });
        }
        ClientFrame::UpdateJob {
            corr,
            job_key,
            retries,
            timeout,
            priority,
            operation_reference,
            lease_token,
            job_lease_token,
        } => {
            let Some(lease_token) =
                reconcile_falcon_lease(conn, corr, channel, job_lease_token, lease_token)
            else {
                return;
            };
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let outcome = match job_key.parse() {
                    Ok(key) => {
                        server
                            .update_job_core(
                                key,
                                crate::rest::JobChanges {
                                    retries,
                                    timeout,
                                    priority,
                                },
                                operation_reference,
                                lease_token,
                            )
                            .await
                    }
                    Err(_) => Err((400, "Invalid job key".into())),
                };
                let (status, body) = match outcome {
                    Ok(()) => (204, None),
                    Err((status, detail)) => (status, Some(Value::String(detail))),
                };
                conn.send(ServerFrame::CommandResult { corr, status, body });
            });
        }
        ClientFrame::ReleaseJobActivation {
            corr,
            job_key,
            worker,
            activated_at,
            deadline,
            lease_token,
        } => {
            let server = server.clone();
            let conn = conn.clone();
            let activation = nanobpmn_engine_core::ActivationIdentity {
                worker,
                activated_at,
                lease_token,
            };
            // The gateway's own action: no caller to attribute it to. Never
            // forwarded again; the sender routed it to the leader it knows.
            nano_server_raft::caller::spawn(nano_server_raft::caller::scope(None, async move {
                let outcome = match job_key.parse() {
                    Ok(key) => {
                        nano_server_raft::caller::operator_origin(
                            server.release_job_activation_local(key, activation, deadline),
                        )
                        .await
                    }
                    Err(_) => Err((400, "Invalid job key".into())),
                };
                let (status, body) = match outcome {
                    Ok(true) => (204, None),
                    Ok(false) => (409, None),
                    Err((status, detail)) => (status, Some(Value::String(detail))),
                };
                conn.send(ServerFrame::CommandResult { corr, status, body });
            }));
        }
        ClientFrame::ForwardAgentInstance {
            corr,
            agent_instance_key,
            body,
        } => {
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let (status, body) = match server
                    .agent_instance_forwarded(agent_instance_key, body)
                    .await
                {
                    Ok(body) => (200, Some(body)),
                    Err((status, detail)) => (status, Some(Value::String(detail))),
                };
                conn.send(ServerFrame::CommandResult { corr, status, body });
            });
        }
        ClientFrame::ActivateJobs {
            corr,
            job_type,
            worker,
            max_jobs,
            timeout,
            fetch_variable,
            with_lease,
        } => {
            // Peer-side of job aggregation: activate on THIS node's own partitions
            // for a worker attached to the requesting gateway, and answer with the
            // projected jobs. Local-only (the engine owns just this node's
            // partitions) ⇒ no fan-out loop. The lease is held here under `timeout`,
            // so at-least-once survives the gateway dying mid-flight.
            //
            // Spawned (not awaited inline): activation is a logged Raft command, so
            // awaiting it here would serialize every gateway's job-pull at this
            // connection's read loop — one commit at a time — throttling cluster job
            // throughput to 1/(commit latency). The reply is `corr`-tagged so
            // relaxed ordering is safe (same rationale as the forwarded-create and
            // `pipeline_job_command` paths).
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let want = max_jobs.max(0) as usize;
                let jobs = if want == 0 {
                    Vec::new()
                } else {
                    server
                        .try_activate(
                            &job_type,
                            &worker,
                            want,
                            timeout.filter(|&t| t > 0).unwrap_or(DEFAULT_JOB_LOCK_MS),
                            fetch_variable.as_deref().filter(|names| !names.is_empty()),
                            with_lease,
                        )
                        .await
                };
                // Piggybacked per-node backlog (active instances) so the
                // requesting gateway can weight future activation toward the
                // genuinely-deepest node (Stage 2) with no extra round-trip.
                let body = crate::GrantedJob::peer_body(&jobs, server.active_backlog());
                conn.send(ServerFrame::CommandResult {
                    corr,
                    status: 200,
                    body: Some(body),
                });
            });
        }
        ClientFrame::GetByKey { corr, kind, key } => {
            // Peer-side of query forwarding: answer a read for a key this node
            // owns from its local read model, never a stale ACTIVE row (#4502).
            // Spawned: confirming an ACTIVE row takes a bounded engine turn,
            // which must not stall this connection's read loop. The reply is
            // `corr`-tagged, so relaxed ordering is safe.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let (status, body) = server.read_by_key_owner(kind, key).await;
                conn.send(ServerFrame::CommandResult { corr, status, body });
            });
        }
        ClientFrame::ForwardUserTask {
            corr,
            op,
            user_task_key,
            payload,
        } => {
            // Peer-side of user-task forwarding: re-apply the original REST
            // mutation locally (this node owns the task's partition) and mirror
            // the REST status. Local-only ⇒ no forwarding loop.
            let (status, message) = server
                .apply_user_task_forwarded(op, &user_task_key, payload)
                .await;
            conn.send(ServerFrame::CommandResult {
                corr,
                status,
                body: message.map(Value::String),
            });
        }
        ClientFrame::ForwardAdHocActivation {
            corr,
            ad_hoc_instance_key,
            payload,
        } => {
            // Peer-side of ad-hoc activate-activities forwarding (#614 gap 3):
            // re-apply the original REST mutation locally (this node owns the
            // container's partition) and mirror the REST status. Local-only ⇒ no
            // forwarding loop.
            let (status, message) = server
                .apply_ad_hoc_activation_forwarded(&ad_hoc_instance_key, payload)
                .await;
            conn.send(ServerFrame::CommandResult {
                corr,
                status,
                body: message.map(Value::String),
            });
        }
        ClientFrame::Raft {
            corr,
            partition,
            rpc,
            zip,
        } => {
            // Peer-side of the Raft network: feed the inbound RPC into the local
            // replica of `partition` and answer with the serialized response.
            //
            // SPAWN, don't await inline. One `?raft=1` socket per peer multiplexes
            // every partition's AppendEntries/Vote, and `dispatch_raft_rpc` awaits
            // the follower's `raft.append_entries` (a log-store fsync + apply hop).
            // Awaiting it inline serializes all 12 replicas through this single
            // reader loop, so one partition's slow append head-of-line-blocks every
            // other partition's RPC behind it — under sustained load the queued
            // frames blow past openraft's 250ms AppendEntries deadline and both
            // followers time out bidirectionally (the observed replication
            // collapse). Spawning lets the reader loop read the next frame at once,
            // so partitions replicate concurrently. Safe: the RPC is corr-tagged
            // (the client matches the reply out of order) and openraft serializes
            // per-group internally while log-matching makes any reordered/stale
            // append idempotent — exactly a real network's concurrent delivery.
            let server = server.clone();
            let conn = conn.clone();
            nano_server_raft::caller::spawn(async move {
                let (status, body) = match server.dispatch_raft_rpc(partition, &rpc, zip).await {
                    Ok(resp) => (200u16, Some(resp)),
                    Err((status, message)) => (status, Some(Value::String(message))),
                };
                conn.send(ServerFrame::CommandResult { corr, status, body });
            });
        }
        ClientFrame::LeaseDigest {
            partition,
            leases,
            sent_at,
            workers,
            activated_at,
        } => {
            // Best-effort soft lease digest from this partition's current leader.
            // Store it; on promotion this node recovers the leases (see the tick
            // driver). Fire-and-forget: no reply.
            server.record_lease_digest(partition, leases, workers, activated_at, sent_at);
        }
        ClientFrame::RetirementDigest { partition, keys } => {
            // Best-effort retirement digest from this partition's leader: drop the
            // completed instances it names from our replica engine so a follower
            // does not pile up never-reaped `Active` shells. Fire-and-forget.
            server.apply_retirement_digest(partition, keys);
        }
        ClientFrame::RetirementWatermark {
            partition,
            low_water,
            projected,
        } => {
            // Loss-tolerant reconciliation backstop: drop every resident replica
            // instance the owner's authoritative marks cover, converging
            // our replica engine even if best-effort per-key digest frames were
            // dropped under load. Fire-and-forget.
            server.apply_retirement_watermark(partition, low_water, projected);
        }
        ClientFrame::Promote {
            partition,
            epoch,
            leader_node,
            leader_addr: _,
        } => {
            // Leader-durable auto-recovery announcement: a peer promoted itself
            // leader of `partition`. Adopt the epoch and rejoin as a learner (or
            // step down if we were a stale leader). Fire-and-forget: no reply.
            *deferred = Some(Box::pin(async move {
                server.handle_promotion(partition, epoch, leader_node).await;
            }));
        }
        ClientFrame::PromoteSync {
            corr,
            partition,
            epoch,
            leader_node,
            leader_addr: _,
        } => {
            // Synchronous reclaim barrier (issue #228): adopt the promotion and
            // rebuild as a receiver (tearing down any prior-epoch group we lead)
            // BEFORE replying, so the promoting leader only ships us the fresh
            // lineage once our old group is gone. Its `add_learner` AppendEntries
            // then land in the clean receiver instead of colliding with our
            // still-live prior-epoch committed log. Handled inline on this lane, so
            // the ack is sent only after the rebuild has completed.
            // 200 only when we now follow `leader_node`'s lineage: a refused
            // (fence-losing) or failed adoption answers 409, so the promoter
            // never mistakes a voter that kept its lineage for one that
            // stepped down (#3590).
            *deferred = Some(Box::pin(async move {
                let adopted = server.handle_promotion(partition, epoch, leader_node).await;
                conn.send(ServerFrame::CommandResult {
                    corr,
                    status: if adopted { 200 } else { 409 },
                    body: None,
                });
            }));
        }
        ClientFrame::SetSlaMode { mode } => {
            // A peer's operator switched the runtime SLA mode; apply it locally so
            // the whole cluster runs one uniform admission policy. We do NOT
            // re-broadcast (the originator already fanned out to every peer), so
            // there is no propagation loop. Fire-and-forget: no reply.
            server.apply_remote_sla_mode(&mode);
        }
        ClientFrame::PressureReport { node, load } => {
            // A peer gossiped its current create-load index (ADR 0014 balanced).
            // Record it for weighted placement. Fire-and-forget: no reply, no
            // re-broadcast (each node gossips to every peer directly).
            server.record_peer_pressure(node, load);
        }
        ClientFrame::EndCompletionWaits => {
            conn.peer_stops.send_replace(true);
        }
        ClientFrame::SolicitPromotions { from_node } => {
            // A (re)joining peer is reclaiming its owned partitions and needs the
            // promotion epochs we currently lead, so its reclaim promote lands at
            // incumbent+1 and fences us in one round. Re-announce our standing
            // promotions to it. Fire-and-forget: no reply.
            *deferred = Some(Box::pin(server.answer_promotion_solicit(from_node)));
        }
        ClientFrame::RequestHandoff {
            partition,
            requester_node,
            requester_addr,
        } => {
            // A rejoining owner asks us (the incumbent leader) to hand leadership
            // of `partition` back via an openraft membership change instead of it
            // forming a competing group. Replies with HandoffAck then a terminal
            // HandoffComplete/HandoffFailed. (Incumbent side — Phase C.)
            //
            // SPAWNED, not awaited inline: `handle_handoff_request` runs the whole
            // catch-up loop (up to the ~30 s ceiling) before returning. Awaiting it
            // on the connection read loop head-of-line-blocks every other frame on
            // this peer link — including the sibling `RequestHandoff`s for the
            // returning owner's OTHER partitions — so a node reclaiming its {p,q,r,s}
            // would hand them off strictly one-at-a-time, ~30 s apart (observed:
            // 4 partitions took ~196 s under load). Each hand-off is independent and
            // already concurrency-safe (per-partition lease in
            // `handle_handoff_request` declines a duplicate for the same partition;
            // replies go via `peers.link`, not this `conn`), so run them off-thread
            // and let siblings proceed in parallel.
            let server = server.clone();
            nano_server_raft::caller::spawn(async move {
                server
                    .handle_handoff_request(partition, requester_node, requester_addr)
                    .await;
            });
        }
        ClientFrame::HandoffAck {
            partition,
            incumbent_epoch,
            accepted,
            incumbent_node,
        } => {
            // The incumbent acknowledged (or declined) our hand-off request.
            // (Requester side — Phase D.)
            *deferred = Some(Box::pin(server.handle_handoff_ack(
                partition,
                incumbent_epoch,
                accepted,
                incumbent_node,
            )));
        }
        ClientFrame::HandoffReserved {
            partition,
            epoch,
            requester_node,
        } => {
            // The owner durably reserved the hand-off epoch (#3479 review);
            // the incumbent's hand-off may now transfer the vote.
            server.handle_handoff_reserved(partition, epoch, requester_node);
        }
        ClientFrame::HandoffComplete {
            partition,
            epoch,
            new_leader,
        } => {
            // The incumbent completed the hand-off; we now lead `partition`. Adopt
            // the new epoch so a stale promote can't undo it. (Requester side —
            // Phase D.)
            *deferred = Some(Box::pin(
                server.handle_handoff_complete(partition, epoch, new_leader),
            ));
        }
        ClientFrame::HandoffFailed {
            partition,
            joint_suspected,
            reason,
        } => {
            // The incumbent aborted the hand-off. (Requester side — Phase D.)
            *deferred = Some(Box::pin(server.handle_handoff_failed(
                partition,
                joint_suspected,
                reason,
            )));
        }
    }
}

/// Completes a job-lifecycle command (completeJob / failJob / throwError) without
/// blocking the connection's read loop on durability, to maximize throughput.
///
/// ## How it works
///
/// 1. The engine actor has already applied the command and written to the journal,
///    establishing the correct ordering (the reader awaits that actor round-trip).
/// 2. **We return the `Commit` handle without awaiting it on the read loop.**
/// 3. A detached task awaits the commit's durability point, then replies `200`
///    and wakes job pollers.
///
/// ## Why: group-commit efficiency
///
/// Because the reader loop does not block on fsync, multiple connections' (and a
/// pipelining client's) completions can be in flight at once. The journal writer
/// batches all pending writes into a single fsync (**group-commit**), which is the
/// single biggest throughput lever on fsync-latency-bound disks. Measured: ~4×
/// higher throughput (2280 vs 572 writes/s) than awaiting fsync inline.
///
/// ## Durability: the `200` follows the durable write (#3189)
///
/// The pipelining is between *commands*, not between a command and its reply:
/// the `200` is sent only once this command's write reached the journal's
/// durability point ([`Commit::wait_durable`]). A write whose writer went away
/// without acknowledging it is answered `503` (retryable), never `200`, so a
/// success reply always implies a journaled event. See [`job_command_reply`].
///
/// ## Safety
///
/// - **Ordering:** Journal write order is correct (engine actor serializes commands).
/// - **Correlation:** Replies are tagged with `corr`, so relaxed reply ordering is safe.
/// - **Error path:** Apply-time errors (job not found, not active) carry no commit
///   and are replied inline (synchronous failure, no durability concern).
///
/// See README.md "Stream durability: pipelined group commit".
fn pipeline_job_command(
    conn: &Arc<Connection>,
    corr: u64,
    outcome: crate::JobStreamOutcome,
    started: Instant,
) {
    match outcome {
        Ok((_events, commit)) => {
            // Settlement accounting and poller wakes are NOT run here: they ride
            // on the write's durability inside the stream command itself
            // (`ServerImpl::stream_job_effects`, #3270), so a write that turns
            // durable after this reply timed out still settles exactly once.
            let conn = conn.clone();
            // Time already spent before the durability wait (the actor
            // round-trip or Raft proposal), so a timeout WARN shows both
            // stages of a 60 s burst separately (#3806).
            let before_durable = started.elapsed();
            nano_server_raft::caller::spawn(async move {
                let (status, body) = job_command_reply(commit, before_durable).await;
                // Committed: wait for writer room, never drop (#3690).
                conn.send_committed(ServerFrame::CommandResult { corr, status, body })
                    .await;
            });
        }
        Err((status, message)) => {
            conn.send(ServerFrame::CommandResult {
                corr,
                status,
                body: Some(Value::String(message)),
            });
        }
    }
}

/// Detail of the `503` a pipelined job command gets when its write never became
/// durable (#3189).
pub(crate) const JOB_COMMAND_NOT_DURABLE: &str =
    "The command was applied but its journal write was not confirmed durable; retry it.";

/// The `CommandResult` status and body for an applied job-lifecycle command,
/// once its write settles (#3189). `200` only when the write reached the
/// journal's durability point; a write whose writer vanished unacknowledged is a
/// retryable `503`, so a success reply always implies a journaled event (an
/// at-least-once retry of an applied command is answered by the idempotent
/// settlement replay, #1181).
pub(crate) async fn job_command_reply(
    commit: Commit,
    before_durable: Duration,
) -> (u16, Option<Value>) {
    match await_job_ack(commit, job_ack_timeout(), before_durable).await {
        Ok(()) => (200, None),
        Err(detail) => (503, Some(Value::String(detail.to_string()))),
    }
}

/// Detail of the `503` a job command gets when its outcome (Raft commit, apply
/// or journal durability) was not confirmed within [`job_ack_timeout`] (#3270).
/// It must not claim the command was applied: a timed-out Raft proposal may
/// not even be committed yet.
pub(crate) const JOB_COMMAND_ACK_TIMED_OUT: &str = "The command's outcome was not confirmed in time (it may still complete or be rejected); retry it.";

/// Default bound on a job command's durability wait (#3270).
const DEFAULT_JOB_ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// Floor for `NANOBPMN_JOB_ACK_TIMEOUT_MS`: the wait is always bounded, and a
/// tiny value must not turn ordinary fsync latency into spurious 503s.
const MIN_JOB_ACK_TIMEOUT: Duration = Duration::from_secs(1);

/// The bound on every job command's durability wait (#3270), from
/// `NANOBPMN_JOB_ACK_TIMEOUT_MS` (default 30 s, floored at 1 s). There is no
/// "unbounded" setting: an ack waiter must never be stranded.
pub(crate) fn job_ack_timeout() -> Duration {
    static TIMEOUT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *TIMEOUT.get_or_init(|| {
        parse_job_ack_timeout(std::env::var("NANOBPMN_JOB_ACK_TIMEOUT_MS").ok().as_deref())
    })
}

fn parse_job_ack_timeout(raw: Option<&str>) -> Duration {
    raw.and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(DEFAULT_JOB_ACK_TIMEOUT)
        .max(MIN_JOB_ACK_TIMEOUT)
}

/// THE single durability wait behind every job-command success reply, stream
/// and REST alike (#3189, #3270): `Ok` only when the write became durable,
/// otherwise the retryable `503` detail. Bounded by `limit`, so a writer that
/// stops answering yields a visible WARN (naming the writer's stage) and a
/// retryable error instead of a waiter that hangs forever.
pub(crate) async fn await_job_ack(
    commit: Commit,
    limit: Duration,
    before_durable: Duration,
) -> Result<(), &'static str> {
    let waited = Instant::now();
    match commit.wait_durable_within(limit).await {
        DurableWait::Durable => Ok(()),
        DurableWait::NotDurable => Err(JOB_COMMAND_NOT_DURABLE),
        DurableWait::TimedOut => Err(note_job_ack_timeout(
            JobAckStage::DurableWrite,
            limit,
            waited.elapsed(),
            before_durable,
        )),
    }
}

/// Which bounded wait of a job command timed out (#3806). One limit
/// ([`job_ack_timeout`]) covers several distinct waits; the timeout WARN names
/// the one that expired so it never points at the journal writer when no write
/// had reached it yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JobAckStage {
    /// The direct-path (non-Raft) engine actor round-trip: no write has been
    /// handed to the journal writer yet.
    ActorRoundTrip,
    /// The Raft proposal (commit + apply): no local journal write is pending
    /// on the caller's behalf yet.
    RaftProposal,
    /// The journal writer's durability ack for an applied write.
    DurableWrite,
}

impl JobAckStage {
    /// The `stage` label logged on the timeout WARN.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ActorRoundTrip => "actor_round_trip",
            Self::RaftProposal => "raft_proposal",
            Self::DurableWrite => "durable_write",
        }
    }
}

#[cfg(test)]
thread_local! {
    /// The stage of the last ack timeout noted on this thread (test probe).
    static LAST_ACK_TIMEOUT_STAGE: std::cell::Cell<Option<JobAckStage>> =
        const { std::cell::Cell::new(None) };
}

/// The stage of the last ack timeout noted on this thread, clearing it.
#[cfg(test)]
pub(crate) fn take_last_ack_timeout_stage() -> Option<JobAckStage> {
    LAST_ACK_TIMEOUT_STAGE.with(std::cell::Cell::take)
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Records one job-command ack timeout (#3270) — the counter plus a WARN naming
/// the wait that expired (#3806) — and returns the retryable `503` detail.
/// `elapsed` is the time spent in that wait; `before_durable` the time spent
/// before a durability wait started (zero for the other stages). The journal
/// writer's stage is logged only for [`JobAckStage::DurableWrite`]: in the
/// other stages no write has reached the writer, so its (`Idle`) stage would
/// point away from the real stall.
pub(crate) fn note_job_ack_timeout(
    stage: JobAckStage,
    limit: Duration,
    elapsed: Duration,
    before_durable: Duration,
) -> &'static str {
    crate::metrics::record_job_ack_timeout();
    #[cfg(test)]
    LAST_ACK_TIMEOUT_STAGE.with(|last| last.set(Some(stage)));
    if stage == JobAckStage::DurableWrite {
        let (writer_stage, for_) = crate::journal::writer_stage();
        tracing::warn!(
            stage = stage.as_str(),
            limit_ms = millis(limit),
            elapsed_ms = millis(elapsed),
            before_durable_ms = millis(before_durable),
            writer_stage = ?writer_stage,
            writer_stage_ms = millis(for_),
            "job command ack timed out; answering 503 (retryable) (#3270)"
        );
    } else {
        tracing::warn!(
            stage = stage.as_str(),
            limit_ms = millis(limit),
            elapsed_ms = millis(elapsed),
            "job command ack timed out; answering 503 (retryable) (#3270)"
        );
    }
    JOB_COMMAND_ACK_TIMED_OUT
}

/// Reconcile the canonical Camunda 8.10 `jobLeaseToken` with the deprecated
/// legacy `leaseToken` for a public Falcon job command (#1283), mirroring the
/// REST boundary via the shared [`crate::reconcile_lease_token`]: prefer the
/// canonical name, accept a dual-sent matching pair, count legacy-name use for
/// the migration metric, and reply `400` on a conflicting pair (returning
/// `None` so the caller stops). Only the public client edge reconciles and
/// counts: a peer-forwarded frame on the intra-cluster channel always carries
/// the legacy `leaseToken` field by wire design (byte-compat), not because a
/// legacy *client* used it, so counting it would inflate the metric and never
/// let it drain — the `Channel::Cluster` path therefore passes the token
/// through untouched.
fn reconcile_falcon_lease(
    conn: &Arc<Connection>,
    corr: u64,
    channel: Channel,
    canonical: Option<String>,
    legacy: Option<String>,
) -> Option<Option<String>> {
    if channel != Channel::Client {
        // Peer wire only ever populates the legacy field; nothing to count.
        return Some(canonical.or(legacy));
    }
    match crate::reconcile_lease_token(canonical, legacy) {
        Ok(token) => Some(token),
        Err(_) => {
            conn.send(ServerFrame::CommandResult {
                corr,
                status: 400,
                body: Some(Value::String(
                    crate::CONFLICTING_LEASE_TOKENS_DETAIL.to_string(),
                )),
            });
            None
        }
    }
}

fn parse_job_key(conn: &Arc<Connection>, corr: u64, raw: &str) -> Option<u64> {
    match raw.parse::<u64>() {
        Ok(key) => Some(key),
        Err(_) => {
            conn.send(ServerFrame::CommandResult {
                corr,
                status: 404,
                body: Some(Value::String(format!(
                    "Job key '{raw}' is not a valid key."
                ))),
            });
            None
        }
    }
}

/// Spawns a detached task that drives a forwarded stream job-lifecycle command
/// (complete / fail / throwError on a peer-owned job) and relays the peer's
/// `(status, body)` straight back as the connection's `CommandResult`. Detached so
/// the connection's read loop never blocks on the cross-node round-trip, matching
/// the off-thread reply of the local [`pipeline_job_command`] path.
fn spawn_forward_stream_reply<F>(conn: &Arc<Connection>, corr: u64, fut: F)
where
    F: std::future::Future<Output = (u16, Option<Value>)> + Send + 'static,
{
    spawn_committed_reply(conn, corr, None, fut);
}

/// Spawns `fut` (a write that commits) and delivers its `{status, body}` as
/// the reply to `corr` with guaranteed delivery (#3690): once committed, the
/// reply waits for writer capacity rather than being dropped by a full queue
/// (see [`Connection::send_committed`]), and with `slice_cap` (the requesting
/// peer's message cap, on the cluster channel) a result too large for one
/// message goes out as [`ServerFrame::CommandResultSlice`]s of the
/// already-committed result, never re-evaluated. If the connection is
/// already gone, `fut` never runs.
/// The slice cap for a committed reply: the smaller of this node's own
/// peer-link limit and the requesting gateway's advertised receive limit
/// (`None` from a peer predating the field), so every slice fits both ends.
fn reply_slice_cap(own_ws_message_bytes: usize, gateway_max_reply_bytes: Option<u64>) -> usize {
    let gateway =
        gateway_max_reply_bytes.map_or(usize::MAX, |b| usize::try_from(b).unwrap_or(usize::MAX));
    own_ws_message_bytes.min(gateway)
}

fn spawn_committed_reply<F>(conn: &Arc<Connection>, corr: u64, slice_cap: Option<usize>, fut: F)
where
    F: std::future::Future<Output = (u16, Option<Value>)> + Send + 'static,
{
    let conn = conn.clone();
    nano_server_raft::caller::spawn(async move {
        if conn.closed.load(Ordering::Relaxed) || conn.tx.is_closed() {
            return;
        }
        let (status, body) = fut.await;
        deliver_committed_reply(&conn, corr, status, body, slice_cap).await;
    });
}

/// Answers a peer with a report that has an entry per partition, so it grows
/// with the cluster. A message over the peer's limit would close the Raft lane
/// it shares, so the report is sliced to the smallest limit a peer can have.
fn spawn_partition_report<F>(conn: &Arc<Connection>, corr: u64, report: F)
where
    F: std::future::Future<Output = Value> + Send + 'static,
{
    let cap = nano_server_raft::raft_net::MIN_CLUSTER_WS_MESSAGE_BYTES;
    spawn_committed_reply(
        conn,
        corr,
        Some(cap),
        async move { (200, Some(report.await)) },
    );
}

/// Sends a committed reply (see [`spawn_committed_reply`]); every frame,
/// including each slice of a sliced reply, waits for writer capacity (never
/// dropped). Only a closed connection loses them.
async fn deliver_committed_reply(
    conn: &Connection,
    corr: u64,
    status: u16,
    body: Option<Value>,
    slice_cap: Option<usize>,
) {
    let frames = match slice_cap {
        None => vec![ServerFrame::CommandResult { corr, status, body }],
        Some(cap) => nano_falcon_protocol::reply_transfer::slice_reply(corr, status, body, cap)
            .unwrap_or_else(|e| {
                vec![ServerFrame::CommandResult {
                    corr,
                    status: 500,
                    body: Some(Value::String(e)),
                }]
            }),
    };
    for frame in frames {
        if !conn.send_committed(frame).await {
            return;
        }
    }
}

/// Peer-side handler for a forwarded by-key mutation (cancel / update-retries /
/// resolve-incident / set-variables). Parses the key, runs `apply` on this node's
/// owning partition, awaits durability, and replies a uniform `CommandResult`:
/// `204` on success, the engine-mapped status on a domain error, `404` on an
/// unparseable key. The `apply` closure (a `ServerImpl::*_local` method) is
/// responsible for waking job pollers when its command can re-activate a job.
async fn forward_by_key_reply<F, Fut>(conn: &Arc<Connection>, corr: u64, raw: &str, apply: F)
where
    F: FnOnce(u64) -> Fut,
    Fut: std::future::Future<Output = Result<(), (u16, String)>>,
{
    let key = match raw.parse::<u64>() {
        Ok(k) => k,
        Err(_) => {
            conn.send(ServerFrame::CommandResult {
                corr,
                status: 404,
                body: Some(Value::String(format!("Key '{raw}' is not a valid key."))),
            });
            return;
        }
    };
    // A committed reply (#3690): reserve its outbound slot before applying,
    // so a full writer queue delays the apply instead of dropping the result.
    if conn.closed.load(Ordering::Relaxed) || conn.tx.is_closed() {
        return;
    }
    let (status, body) = match apply(key).await {
        Ok(()) => (204, None),
        Err((status, message)) => (status, Some(Value::String(message))),
    };
    deliver_committed_reply(conn, corr, status, body, None).await;
}

pub(crate) fn to_engine_vars(
    variables: Option<Map<String, Value>>,
) -> BTreeMap<String, crate::Value> {
    variables
        .map(|map| {
            map.iter()
                .map(|(name, value)| (name.clone(), crate::json_to_value(value)))
                .collect()
        })
        .unwrap_or_default()
}

/// Spawns a detached task that waits for `instance_key` to reach a terminal state
/// and emits an `InstanceCompleted` frame correlated by `corr`. Far cheaper than
/// holding an HTTP request: just a `Notify` await plus a read-model lookup.
fn spawn_await_completion(
    slot: AwaitSlot,
    server: ServerImpl,
    conn: Arc<Connection>,
    corr: u64,
    instance_key: nanobpmn_engine_core::Key,
    fetch_variables: Option<Vec<String>>,
    request_timeout: Option<i64>,
) {
    let mut disconnected = conn.disconnected.subscribe();
    tokio::spawn(async move {
        let AwaitSlot { permit, held } = slot;
        let _permit = permit;
        // Connection-owned (#2302): a disconnect cancels the wait, so a client
        // cannot park waits past its own lifetime and accumulate tasks by
        // reconnecting.
        let wait = server.await_completion_for_stream(
            instance_key,
            fetch_variables.as_ref(),
            request_timeout,
            held,
        );
        let (variables, completed) = tokio::select! {
            out = wait => out,
            _ = disconnected.wait_for(|gone| *gone) => return,
        };
        let variables = serde_json::to_value(&variables).unwrap_or(Value::Null);
        conn.send(ServerFrame::InstanceCompleted {
            corr,
            process_instance_key: instance_key.to_string(),
            process_completed: completed,
            variables,
        });
    });
}

/// What one completion wait reserves before its instance is created.
struct AwaitSlot {
    permit: tokio::sync::OwnedSemaphorePermit,
    /// Keeps an end that precedes the wait (#4716).
    held: crate::HeldEnds,
}

/// Reserves one per-connection in-flight wait slot (#2302), or sends the single
/// 429 result for `corr` and returns `None` when the cap is reached.
///
/// `creates` when the wait is for an instance that this frame creates.
fn reserve_await_slot(
    server: &ServerImpl,
    conn: &Connection,
    corr: u64,
    creates: bool,
) -> Option<AwaitSlot> {
    match conn.await_slots.clone().try_acquire_owned() {
        Ok(permit) => Some(AwaitSlot {
            permit,
            held: server.hold_instance_ends(creates),
        }),
        Err(_) => {
            crate::metrics::record_stream_frame("rejected_await_cap");
            conn.send(ServerFrame::CommandResult {
                corr,
                status: 429,
                body: Some(Value::String(
                    "in-flight await limit per connection reached".to_string(),
                )),
            });
            None
        }
    }
}

/// Refuses a frame the session principal is not authorized for.
///
/// A refused `CreateInstance` is still metered like every other refusal path:
/// the client spent a submission credit to send it, so the credit is consumed
/// and handed back. Otherwise a principal without create rights would drain
/// the client's window with denied creates, and its later creates would hang
/// waiting for credits instead of getting their `403`.
fn refuse_forbidden_frame(server: &ServerImpl, conn: &Arc<Connection>, frame: &ClientFrame) {
    refuse_frame(server, conn, frame, Refusal::Forbidden);
}

/// Why a frame is refused before it runs: each reason carries its own status,
/// so a temporary hold is never reported as an authorization denial.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    /// The principal is not authorized: `403`.
    Forbidden,
    /// Strict mode holds the write until enforcement is in force (#4092):
    /// `503`, retryable.
    EnforcementPending,
}

impl Refusal {
    fn status(self) -> u16 {
        match self {
            Refusal::Forbidden => 403,
            Refusal::EnforcementPending => 503,
        }
    }

    fn metric(self) -> &'static str {
        match self {
            Refusal::Forbidden => "rejected_forbidden",
            Refusal::EnforcementPending => "rejected_enforcement_pending",
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Refusal::Forbidden => "forbidden",
            Refusal::EnforcementPending => crate::engine_enforcement::STRICT_REFUSAL,
        }
    }

    fn frame(self, frame: &ClientFrame) -> ServerFrame {
        reject_frame_with(frame, self.status(), self.reason())
    }
}

/// Whether strict engine enforcement (#4092) admits this client frame.
pub(crate) fn strict_admits(server: &ServerImpl, frame: &ClientFrame) -> bool {
    let status = &server.engine_enforcement;
    if !status.strict() || status.effective() {
        return true;
    }
    let (action, resource) = crate::security_mapping::falcon(frame);
    status.admits(action, resource.kind)
}

/// [`strict_admits`] for a frame received on `channel` (#4092): a frame a
/// peer forwarded on the authenticated cluster channel as a trusted operator
/// action ([`nano_falcon_protocol::OPERATOR_MEMBER`]) keeps the exemption it
/// had on the forwarding node. The member is ignored on the client channel,
/// so a client can never claim it.
pub(crate) fn strict_admits_on(
    server: &ServerImpl,
    channel: Channel,
    text: &str,
    frame: &ClientFrame,
) -> bool {
    // Strict off (the default) or policy in force: admit without re-parsing
    // the frame text, so the hot forwarding path pays no second parse.
    let status = &server.engine_enforcement;
    if !status.strict() || status.effective() {
        return true;
    }
    let operator =
        matches!(channel, Channel::Cluster) && nano_falcon_protocol::decode_frame_operator(text);
    // #4575: the continuation of a request this cluster already accepted
    // (marked `internalWork` by a peer on `/cluster`) is not a new client
    // write. `internalOrigin` only stops shedding and earns nothing here.
    operator || frame_is_internal_work(channel, text, frame) || strict_admits(server, frame)
}

/// Whether a frame received on `channel` runs as the continuation of an
/// accepted request, exempt from strict enforcement (#4575): only
/// a peer on the authenticated cluster channel can mark it
/// ([`nano_falcon_protocol::INTERNAL_WORK_MEMBER`]); a client never can.
///
/// A Raft frame never carries the mark (`encode_forwarded_work` never marks
/// one), so it is answered without parsing the text again: replication RPCs
/// pay no extra JSON parse.
pub(crate) fn frame_is_internal_work(channel: Channel, text: &str, frame: &ClientFrame) -> bool {
    frame_is_internal_work_with(
        channel,
        text,
        frame,
        nano_falcon_protocol::decode_frame_internal_work,
    )
}

/// [`frame_is_internal_work`] with the text probe injected, so a test can
/// prove the probe is never called for a frame that cannot carry the mark.
pub(crate) fn frame_is_internal_work_with(
    channel: Channel,
    text: &str,
    frame: &ClientFrame,
    probe: impl FnOnce(&str) -> bool,
) -> bool {
    matches!(channel, Channel::Cluster) && !matches!(frame, ClientFrame::Raft { .. }) && probe(text)
}

/// Refuses a frame before it runs, handing back a create's submission credit
/// (see [`refuse_forbidden_frame`]).
fn refuse_frame(
    server: &ServerImpl,
    conn: &Arc<Connection>,
    frame: &ClientFrame,
    refusal: Refusal,
) {
    crate::metrics::record_stream_frame(refusal.metric());
    if matches!(frame, ClientFrame::CreateInstance { .. })
        && consume_submission_credit(
            &conn.submission_outstanding,
            conn.limits.enforce_submission_window,
        )
        .is_some()
    {
        grant_submission_credit_if_clear(server, conn, 1);
    }
    conn.send(refusal.frame(frame));
}

/// Grants `n` submission credits to a connection unless intake is hard-blocked,
/// pacing the grant against the drain-stall guard's completion-fed token bucket
/// while the servo is metering. Under a hard block (latency backpressure or the
/// drain-stall hard valve) it grants nothing so the client's window drains; while
/// metering it grants only as many tokens as the completion drain has returned,
/// so intake self-limits to the sustainable rate; otherwise it grants the full
/// request.
fn grant_submission_credit_if_clear(server: &ServerImpl, conn: &Arc<Connection>, n: i64) {
    if n <= 0 {
        return;
    }
    if server.create_admission_blocked() {
        if server.drain_guard().blocks_creates() {
            server.drain_guard().note_paced();
        }
        return;
    }
    let n = if server.drain_guard().is_metering() {
        server.drain_guard().take_credits(n)
    } else {
        n
    };
    if n > 0 {
        conn.grant_submission_credits(n);
    }
}

// ----------------------------------------------------------------------------
// Dispatcher
// ----------------------------------------------------------------------------

/// Spawns the single server-wide dispatcher: it reacts to `jobs_available` (and a
/// periodic backstop sweep), leases jobs round-robin across subscribers, and tops
/// up submission credits as engine headroom allows.
pub fn spawn_dispatcher(server: ServerImpl, registry: Arc<Registry>) {
    let jobs_available = server.dispatch_wake_handle();
    let registry_for_reaper = registry.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(DISPATCH_TICK_MS));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_pressure = false;
        let mut last_worker_target: usize = usize::MAX;
        loop {
            tokio::select! {
                _ = jobs_available.notified() => {}
                _ = tick.tick() => {}
            }
            dispatch_jobs(&server, &registry).await;
            topup_submission_credits(&server, &registry);

            // Edge-triggered fleet pressure signal: broadcast once on each
            // transition so workers can coordinate without polling. O(streams)
            // only when the state actually flips. Reflects the drain-stall guard
            // too, so a drain collapse turns the fleet red (workers back off new
            // creates) even in the admission SLA mode where latency never sheds.
            let pressure = server.create_admission_blocked();
            if pressure != last_pressure {
                let frame = if pressure {
                    ServerFrame::Pressure {
                        level: PressureLevel::Red,
                        retry_after_ms: Some(DISPATCH_TICK_MS),
                    }
                } else {
                    ServerFrame::Pressure {
                        level: PressureLevel::Green,
                        retry_after_ms: None,
                    }
                };
                broadcast(&registry, &frame);
                last_pressure = pressure;
            }

            // Edge-triggered worker-concurrency advice: whenever the governor
            // moves its active dispatch width, tell the fleet the new target so
            // cooperating clients can self-size their subscriber pools. Only
            // broadcast on a real change (the cap is stable at steady state), and
            // only when the governor is enabled (cap != 0).
            let worker_target = server.active_worker_cap();
            if worker_target != 0 && worker_target != last_worker_target {
                broadcast(
                    &registry,
                    &ServerFrame::WorkerAdvice {
                        recommended_concurrency: worker_target as i64,
                    },
                );
                last_worker_target = worker_target;
            }
        }
    });
    spawn_reaper(registry_for_reaper);
}

/// Spawns the phantom-connection reaper: a frozen client or a network partition
/// can leave a socket open (no FIN) with `reader_loop` blocked forever, holding a
/// dispatch slot and submission credits. The SDK client heartbeats on a fixed
/// cadence, so a connection that has sent nothing for [`LIVENESS_TIMEOUT_MS`] is
/// treated as dead: we mark it closed, wake its reader to tear down (releasing the
/// socket), and unregister it. Jobs it had leased were already protected by the
/// lock deadline and are reclaimed independently.
fn spawn_reaper(registry: Arc<Registry>) {
    tokio::spawn(async move {
        let timeout_ms = liveness_timeout_ms();
        let mut tick = tokio::time::interval(Duration::from_millis(reaper_interval_ms()));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let now = now_millis();
            for conn in registry.all_connections() {
                let last = conn.last_seen_ms.load(Ordering::Relaxed);
                if now.saturating_sub(last) >= timeout_ms {
                    conn.closed.store(true, Ordering::Relaxed);
                    // Break the reader loop; handle_socket then unregisters.
                    // notify_one persists a permit, so this is race-free even if
                    // the reader is not parked at this exact instant.
                    conn.shutdown.notify_one();
                    registry.unregister(conn.id);
                }
            }
        }
    });
}

/// Sends a frame to every live connection (best-effort).
fn broadcast(registry: &Arc<Registry>, frame: &ServerFrame) {
    for conn in registry.all_connections() {
        conn.send(frame.clone());
    }
}

/// Wall-clock millis since the Unix epoch (the engine itself is clock-free; this
/// is only for connection liveness, not journaled state).
fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// One dispatch pass. Connections are serviced CONCURRENTLY, bounded by
/// [`dispatch_concurrency`]: each connection is an independent unit of work that
/// awaits its own activation round-trips, so many activations are in flight across
/// the partition engine threads at once instead of one connection at a time. This
/// fills the engine threads' idle headroom (profiling showed them ~16% busy under
/// the old serial loop — the dispatcher, not the engine, was the ceiling) without
/// weakening at-least-once: job leases are serialized on each engine thread, and
/// per-connection credit/socket-room accounting is owned by exactly one task
/// because the work is sharded by connection. Bounding the concurrency keeps the
/// activation (High-priority) load from swamping completions in the engine mailbox.
async fn dispatch_jobs(server: &ServerImpl, registry: &Arc<Registry>) {
    refresh_assigned_scopes(server, registry).await;
    // Regroup the round-robin plan by connection so each connection's whole
    // workload (every job type it subscribes to) is handled by a single task,
    // keeping its credit and socket-room mutations race-free across the pass.
    #[allow(clippy::type_complexity)]
    let mut by_conn: Vec<(Arc<Connection>, Vec<(String, Arc<Subscription>)>)> = Vec::new();
    let mut index: HashMap<ConnId, usize> = HashMap::new();
    // The worker governor's active dispatch width: cap each job type's per-pass
    // subscriber fan-out so a fixed job supply is concentrated on the streams that
    // keep the drain saturated, instead of diluted across an over-provisioned fleet
    // (which swamps completions with High-priority activations). 0 = no cap.
    let per_type_cap = server.active_worker_cap();
    for (job_type, targets) in registry.dispatch_plan(per_type_cap) {
        for (conn, sub) in targets {
            let slot = *index.entry(conn.id).or_insert_with(|| {
                by_conn.push((conn.clone(), Vec::new()));
                by_conn.len() - 1
            });
            by_conn[slot].1.push((job_type.clone(), sub));
        }
    }
    if by_conn.is_empty() {
        return;
    }
    // Fan the per-connection work out across the runtime's worker threads rather
    // than polling it all on this single dispatcher task. Each connection is still
    // one task (credit/socket-room accounting stays race-free per pass), but the
    // synchronous CPU between awaits — job JSON serialization, frame push — now
    // spreads across cores instead of pinning the dispatcher thread (profiling
    // showed one core at 100% while the engine actors and workers had headroom).
    // A semaphore keeps the in-flight activation count bounded exactly as the old
    // `buffer_unordered` did, so completions are not swamped in the engine mailbox.
    let concurrency = dispatch_concurrency();
    let sem = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let mut set = tokio::task::JoinSet::new();
    for (conn, work) in by_conn {
        let server = server.clone();
        let sem = sem.clone();
        set.spawn(async move {
            let _permit = sem.acquire_owned().await;
            dispatch_to_connection(&server, conn, work).await;
        });
    }
    while set.join_next().await.is_some() {}
}

/// Re-evaluates every `ASSIGNED` subscription's tenant eligibility against the
/// current replicated identity state (#2620) before a dispatch pass, so a
/// membership grant/revoke or a tenant-policy change applies to connected
/// subscribers — including currently excluded ones — without a resubscribe.
/// One batched identity read per pass, and none when no `ASSIGNED` scope exists.
async fn refresh_assigned_scopes(server: &ServerImpl, registry: &Registry) {
    let subs = registry.assigned_subscriptions();
    if subs.is_empty() {
        return;
    }
    let callers = subs.iter().map(|s| s.caller.clone()).collect();
    let resolved = server.subscribers_assigned_tenants(callers).await;
    for (sub, members) in subs.iter().zip(resolved) {
        sub.serves_tenant.store(
            nano_falcon_protocol::tenant_scope_admits(
                None,
                Some(nano_falcon_protocol::TenantFilter::Assigned),
                members.as_deref(),
                nanobpmn_engine_core::DEFAULT_TENANT,
                nanobpmn_engine_core::DEFAULT_TENANT,
            ),
            Ordering::Relaxed,
        );
    }
}

/// Serializes an activated job exactly once — directly to a raw JSON value,
/// skipping the intermediate `serde_json::Value` tree the old path allocated —
/// and enqueues it to the connection. The writer then emits the raw bytes
/// verbatim, so a job is serialized once total on the hot dispatch path. Returns
/// whether the outbound buffer accepted it.
fn send_job(conn: &Connection, granted: &crate::GrantedJob) -> bool {
    match serde_json::value::to_raw_value(&granted.job) {
        Ok(raw) => conn.send(ServerFrame::Job {
            job: raw,
            activated_at: granted.activated_at,
        }),
        Err(_) => false,
    }
}

/// A job activated for a stream worker that was never written to its socket.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct UndeliveredJob {
    job_key: String,
    // What identifies THIS activation: a later one of the job is never touched.
    worker: String,
    #[serde(default)]
    deadline: i64,
    #[serde(skip)]
    activated_at: Option<u64>,
    #[serde(default)]
    job_lease_token: Option<String>,
}

impl UndeliveredJob {
    fn of(granted: &crate::GrantedJob) -> Self {
        let job = &granted.job;
        Self {
            job_key: job.job_key.0.clone(),
            worker: job.worker.clone(),
            deadline: job.deadline,
            activated_at: granted.activated_at,
            job_lease_token: match &job.job_lease_token {
                nanobpm_gateway_rest::types::Nullable::Present(fence) => Some(fence.clone()),
                nanobpm_gateway_rest::types::Nullable::Null => None,
            },
        }
    }

    /// The job a queued frame carries, if it is a job push.
    fn of_frame(frame: &ServerFrame) -> Option<Self> {
        match frame {
            ServerFrame::Job { job, activated_at } => Some(Self {
                activated_at: *activated_at,
                ..serde_json::from_str(job.get()).ok()?
            }),
            _ => None,
        }
    }
}

/// The first and the longest pause before a refused release is tried again.
const RELEASE_RETRY_FIRST: Duration = Duration::from_millis(50);
const RELEASE_RETRY_MAX: Duration = Duration::from_secs(1);

/// An activation to give up, while its lock can still hold the job.
struct PendingRelease {
    key: u64,
    activation: nanobpmn_engine_core::ActivationIdentity,
    deadline: u64,
}

impl PendingRelease {
    fn of(job: UndeliveredJob) -> Option<Self> {
        Some(Self {
            key: job.job_key.parse().ok()?,
            activation: nanobpmn_engine_core::ActivationIdentity {
                worker: job.worker,
                activated_at: job.activated_at?,
                lease_token: job.job_lease_token,
            },
            deadline: u64::try_from(job.deadline).unwrap_or(0),
        })
    }

    /// The length of the lock. Its two ends are on the leader's clock, so only
    /// their difference means anything here.
    fn lock(&self) -> Duration {
        Duration::from_millis(self.deadline.saturating_sub(self.activation.activated_at))
    }
}

/// Gives up the leases of jobs their worker never got (#4902), by ending each
/// job's lock now: the partition's next expiry tick makes the job available
/// again. Without this it stays leased to a worker that is gone for the whole
/// lock timeout. Routed to the partition's CURRENT leader, so it also holds for
/// a peer's job and after a takeover.
///
/// A refused release (the partition has no leader right now, or it cannot be
/// reached) is kept and tried again until a leader answers it or the lock has
/// ended by itself (#4970). A late release is safe with and without a lease
/// token: the leader compares the whole activation (worker, activation time,
/// lease token), so a later activation of the job is never touched.
///
/// Partitions wait independently: one without a leader holds up no other.
async fn release_undelivered_jobs(server: &ServerImpl, jobs: Vec<UndeliveredJob>) {
    let mut by_partition = BTreeMap::<u64, VecDeque<PendingRelease>>::new();
    for release in jobs.into_iter().filter_map(PendingRelease::of) {
        by_partition
            .entry(nanobpmn_engine_core::partition_of(release.key))
            .or_default()
            .push_back(release);
    }
    futures_util::future::join_all(
        by_partition
            .into_values()
            .map(|pending| release_in_partition(server, pending)),
    )
    .await;
}

/// [`release_undelivered_jobs`] for the jobs of one partition.
async fn release_in_partition(server: &ServerImpl, mut pending: VecDeque<PendingRelease>) {
    let started = tokio::time::Instant::now();
    let mut pause = RELEASE_RETRY_FIRST;
    while let Some(release) = pending.pop_front() {
        let key = release.key;
        // The server's own action, not the worker's: no caller to authorize.
        let released = nano_server_raft::caller::scope(
            None,
            nano_server_raft::caller::operator_origin(server.release_job_activation(
                key,
                release.activation.clone(),
                release.deadline,
            )),
        )
        .await;
        match released {
            Ok(released) => {
                pause = RELEASE_RETRY_FIRST;
                if released {
                    tracing::debug!(job_key = key, "falcon: released an undelivered job");
                } else {
                    tracing::debug!(
                        job_key = key,
                        "falcon: an undelivered job was no longer held by its activation"
                    );
                }
            }
            // 503 is every "no leader answered" outcome; repeating it is safe.
            Err((503, detail)) if started.elapsed() < release.lock() => {
                tracing::debug!(
                    job_key = key,
                    "falcon: the release of an undelivered job is tried again: {detail}"
                );
                // Behind the others, so that no single job can hold them up.
                pending.push_back(release);
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(RELEASE_RETRY_MAX);
            }
            Err((status, detail)) => tracing::warn!(
                job_key = key,
                status,
                "falcon: an undelivered job stays leased until its lock times out: {detail}"
            ),
        }
    }
}

/// [`release_undelivered_jobs`] for jobs activated for a request that was already
/// answered without them (#5138).
pub(crate) async fn give_back_jobs(server: &ServerImpl, jobs: &[crate::GrantedJob]) {
    release_undelivered_jobs(server, jobs.iter().map(UndeliveredJob::of).collect()).await;
}

/// Pushes `jobs` to `conn` and returns those it did not accept.
fn refused_jobs(conn: &Connection, jobs: &[crate::GrantedJob]) -> Vec<UndeliveredJob> {
    jobs.iter()
        .filter(|job| !send_job(conn, job))
        .map(UndeliveredJob::of)
        .collect()
}

/// Pushes the jobs activated for `conn` and returns how many it accepted. The
/// others (the connection closed during the activation, or its buffer filled
/// up) are released on a detached task, so a slow release never holds up the
/// dispatch pass.
fn push_jobs(server: &ServerImpl, conn: &Connection, jobs: Vec<crate::GrantedJob>) -> usize {
    let activated = jobs.len();
    let undelivered = refused_jobs(conn, &jobs);
    let pushed = activated - undelivered.len();
    if !undelivered.is_empty() {
        let server = server.clone();
        tokio::spawn(async move { release_undelivered_jobs(&server, undelivered).await });
    }
    pushed
}

/// Services one connection for a dispatch pass: leases and pushes jobs for each of
/// its subscribed job types, in round-robin order, until its credits or outbound
/// socket room run out. Because the pass shards by connection, this task is the
/// sole mutator of `sub.credits` and the connection's socket for the pass, so the
/// relaxed atomics need no cross-task coordination.
async fn dispatch_to_connection(
    server: &ServerImpl,
    conn: Arc<Connection>,
    work: Vec<(String, Arc<Subscription>)>,
) {
    if conn.closed.load(Ordering::Relaxed) {
        return;
    }
    // Remote nodes to draw jobs from once the local pool is drained (job
    // aggregation). Empty on a single-node cluster ⇒ the peer-pull loop never
    // runs and this pass is byte-identical to the pre-cluster dispatcher.
    let peers = server.job_peers();
    for (job_type, sub) in work {
        // #2800: activate as the subscriber, not as no one.
        nano_server_raft::caller::scope(
            sub.caller.clone(),
            dispatch_job_type(server, &conn, &peers, job_type, sub),
        )
        .await;
    }
}

/// Services one subscribed job type of a connection for a dispatch pass (see
/// [`dispatch_to_connection`]).
async fn dispatch_job_type(
    server: &ServerImpl,
    conn: &Arc<Connection>,
    peers: &[u32],
    job_type: String,
    sub: Arc<Subscription>,
) {
    let credits = sub.credits.load(Ordering::Relaxed);
    if credits <= 0 {
        return;
    }
    // Never lease more than we can immediately enqueue to this socket.
    let room = conn.tx.capacity() as i64;
    if room <= 0 {
        // Credited demand we cannot satisfy because the outbound buffer is
        // full: arm a redispatch so the writer wakes us the moment a slot
        // frees, instead of relying on the backstop tick.
        conn.wants_redispatch.store(true, Ordering::Relaxed);
        return;
    }
    let want = credits.min(room).min(PER_STREAM_BATCH as i64) as usize;
    if want == 0 {
        return;
    }
    let mut pushed = 0i64;

    let mode = activation_mode();
    if mode == FairnessMode::Off || peers.is_empty() {
        // Historical local-first dispatch (and the only path on a single
        // node, where `peers` is empty): drain local, then pull the
        // shortfall from peers in fixed id order.

        // 1. Local partitions first — the hot path, no network hop.
        let local = server
            .try_activate(
                &job_type,
                &sub.worker,
                want,
                sub.timeout,
                sub.fetch_variable.as_deref(),
                sub.with_lease,
            )
            .await;
        pushed += push_jobs(server, conn, local) as i64;

        // 2. Cluster: pull the shortfall from peers' partitions so a worker
        //    attached to this gateway is fed by the whole cluster. The peer
        //    leases each job under `sub.timeout`, preserving at-least-once if
        //    this gateway dies before the worker completes (the lease expires
        //    on the owner).
        let mut remaining = want.saturating_sub(pushed as usize);
        if remaining > 0 && !peers.is_empty() {
            for &node in peers {
                // A worker that left during the pass gets no more jobs (#4902).
                if remaining == 0 || conn.closed.load(Ordering::Relaxed) {
                    break;
                }
                let room_now = conn.tx.capacity() as i64;
                if room_now <= 0 {
                    conn.wants_redispatch.store(true, Ordering::Relaxed);
                    break;
                }
                let ask = remaining.min(room_now as usize);
                let jobs = server
                    .activate_from_peer(
                        node,
                        &job_type,
                        &sub.worker,
                        ask,
                        sub.timeout,
                        sub.fetch_variable.as_deref(),
                        sub.with_lease,
                    )
                    .await;
                let accepted = push_jobs(server, conn, jobs);
                pushed += accepted as i64;
                remaining = remaining.saturating_sub(accepted);
            }
        }
    } else {
        // Fairness-aware dispatch (multi-node). Sources are the local engine
        // (index 0) and each peer (1..=peers.len()). The plan is an ordered list
        // of `(source, cap)` probes that the loop walks until `want` is met.
        //   * Stage 1 (`=1`): `fair_plan` rotates the source order and quota-caps
        //     each source equally so a fat backlog on one node cannot consume the
        //     whole budget — purely stateless.
        //   * Stage 2 (`=2`): `fair_plan_weighted` caps each source proportional
        //     to its current backlog (local read live, peers piggybacked on their
        //     activation responses — no extra round-trip), so budget is steered
        //     toward where the jobs actually are — fewer wasted probes on
        //     shallow/empty sources and faster drain of the deepest. Collapses to
        //     Stage 1 when backlogs are balanced.
        // Leases remain exclusive on each owner's single-writer actor, so this
        // only redistributes *where* a worker draws from, never correctness.
        let num_sources = peers.len() + 1;
        let start = DISPATCH_ROTATION.next(num_sources);
        let plan = if mode == FairnessMode::Stage2 {
            // Source backlogs: local is read live (cheap atomic); peers come
            // from the value each piggybacked on its last activation response,
            // but only while that sample is still fresh (see
            // `read_peer_backlog`). A peer with a stale or absent hint — the
            // signature of a node that was down and has just rejoined, whose
            // reclaimed backlog postdates its last sample — is seeded to the
            // deepest currently-known source so `fair_plan_weighted` gives it a
            // real probe share this lap. That re-probe discovers its true depth
            // (refreshing the hint) so the next lap weights it accurately and
            // drains it; a genuinely-empty peer records 0 and stops being
            // over-probed until its hint next goes stale. This is what re-engages
            // a recovered node's stranded backlog without any client signal.
            let local = server.active_backlog();
            let fresh: Vec<Option<i64>> = (0..num_sources)
                .map(|s| {
                    if s == 0 {
                        Some(local)
                    } else {
                        read_peer_backlog(source_node(s, peers))
                    }
                })
                .collect();
            let probe_seed = fresh
                .iter()
                .flatten()
                .copied()
                .max()
                .unwrap_or(local)
                .max(1);
            let hints: Vec<i64> = fresh.iter().map(|h| h.unwrap_or(probe_seed)).collect();
            fair_plan_weighted(want, &hints, start)
        } else {
            fair_plan(want, num_sources, start)
        };
        for (src, cap) in plan {
            let remaining = want.saturating_sub(pushed as usize);
            // A worker that left during the pass gets no more jobs (#4902).
            if remaining == 0 || conn.closed.load(Ordering::Relaxed) {
                break;
            }
            let room_now = conn.tx.capacity() as i64;
            if room_now <= 0 {
                conn.wants_redispatch.store(true, Ordering::Relaxed);
                break;
            }
            let ask = cap.min(remaining).min(room_now as usize);
            if ask == 0 {
                continue;
            }
            let jobs = if src == 0 {
                server
                    .try_activate(
                        &job_type,
                        &sub.worker,
                        ask,
                        sub.timeout,
                        sub.fetch_variable.as_deref(),
                        sub.with_lease,
                    )
                    .await
            } else {
                // `activate_from_peer` records the peer's piggybacked backlog
                // into the cache, refreshing this source's hint for free.
                server
                    .activate_from_peer(
                        peers[src - 1],
                        &job_type,
                        &sub.worker,
                        ask,
                        sub.timeout,
                        sub.fetch_variable.as_deref(),
                        sub.with_lease,
                    )
                    .await
            };
            pushed += push_jobs(server, conn, jobs) as i64;
        }
    }

    if pushed > 0 {
        saturating_credit_sub(&sub.credits, pushed);
        crate::metrics::record_jobs_dispatched(&job_type, pushed as u64);
    }
}

/// Rotates the source order (local + each peer) across activation passes so a
/// worker is not always fed local-partition-first. Process-global, so shared by
/// every job type: see [`RotationCursor`] for why it is not a plain counter.
static DISPATCH_ROTATION: RotationCursor = RotationCursor::new();

/// Plans how a worker's lease budget (`want` jobs) is spread across `num_sources`
/// activation sources (local + each peer), starting from rotated source `start`.
///
/// Returns an ordered list of `(source_index, cap)` probes the dispatcher walks,
/// stopping once `want` is met:
///   * **Lap 1** caps each source at `ceil(want / num_sources)` so no single
///     source (a fat local backlog in particular) can monopolise the budget —
///     this is what breaks the local-first starvation.
///   * **Lap 2** revisits every source with an uncapped allowance so demand left
///     unmet by sources that ran dry is soaked up, keeping the worker full when
///     the cluster as a whole has the jobs.
///
/// Pure and deterministic given its inputs; the async dispatcher executes the
/// plan, computing each actual `ask` from the live remaining demand and socket
/// room. `num_sources == 1` (single node / no peers) yields a single uncapped
/// local probe, i.e. the historical behaviour.
fn fair_plan(want: usize, num_sources: usize, start: usize) -> Vec<(usize, usize)> {
    if num_sources <= 1 {
        return vec![(0, want)];
    }
    let base_quota = want.div_ceil(num_sources).max(1);
    let mut plan = Vec::with_capacity(num_sources * 2);
    // Lap 1: rotated order, each source capped at its quota.
    for k in 0..num_sources {
        plan.push(((start + k) % num_sources, base_quota));
    }
    // Lap 2: rotated order, uncapped — soaks leftover from dry sources.
    for k in 0..num_sources {
        plan.push(((start + k) % num_sources, want));
    }
    plan
}

/// Whether (and how) to use fairness-aware activation routing across cluster
/// nodes.
///
/// `NANOBPMN_ACTIVATION_FAIRNESS` selects the mode (**defaults to `Stage2`** when
/// unset — the self-optimizing posture; the engine steers each worker's lease
/// budget toward where the jobs actually are, on its own):
///   * `0` / `off` / `false` / `no` / `none` → `Off`: strict local-first, then
///     peers in fixed id order — the historical behaviour. An explicit opt-out.
///   * `1` / `true` / `on` / `yes` → `Stage1`: stateless rotation + per-source
///     quota. Spreads a worker's lease budget evenly across `{local, peers}` so a
///     fat local backlog cannot monopolise a worker while peers' partitions
///     starve. No protocol change.
///   * unset / `2` / `weighted` / `stage2` → `Stage2` (default): backlog-weighted
///     routing. Caps each source proportional to its current backlog — local read
///     live, peers from a value each piggybacks on its activation response (no
///     extra round-trip, no new RPC) — steering budget toward where the jobs are.
///     Collapses to Stage 1 when backlogs are balanced.
///
/// Only affects multi-node clusters — with no peers there is a single source and
/// every mode collapses to the historical local-only dispatch, so the `Stage2`
/// default is byte-identical on a single node.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum FairnessMode {
    Off,
    Stage1,
    Stage2,
}

fn activation_mode() -> FairnessMode {
    static M: std::sync::OnceLock<FairnessMode> = std::sync::OnceLock::new();
    *M.get_or_init(|| {
        match std::env::var("NANOBPMN_ACTIVATION_FAIRNESS")
            .ok()
            .as_deref()
            .map(str::trim)
        {
            Some("0") | Some("off") | Some("false") | Some("no") | Some("none") => {
                FairnessMode::Off
            }
            Some("1") | Some("true") | Some("on") | Some("yes") => FairnessMode::Stage1,
            // unset / "2" / "weighted" / "stage2" / anything unrecognised resolve
            // to the self-optimizing default.
            _ => FairnessMode::Stage2,
        }
    })
}

/// Sentinel node id for the local engine in the backlog-hint cache (real peer ids
/// are small; `u32::MAX` cannot collide).
const LOCAL_SOURCE_NODE: u32 = u32::MAX;

/// Maps a dispatch source index to its node id: source 0 is the local engine;
/// source `k` (k≥1) is `peers[k-1]`.
fn source_node(src: usize, peers: &[u32]) -> u32 {
    if src == 0 {
        LOCAL_SOURCE_NODE
    } else {
        peers[src - 1]
    }
}

/// Last-known per-peer backlog (active-instance count) **with the instant it was
/// sampled**, refreshed every time we activate from that peer — the peer
/// piggybacks its current backlog on the activation response, so this costs no
/// extra round-trip. Process-global; a tiny critical section under a mutex is
/// nothing next to the network hop that fills it. Absent for a peer we have not
/// probed yet. The timestamp lets Stage-2 weighting treat a *stale* hint (e.g. a
/// peer that was down and has just rejoined, so its last sample predates its
/// reclaimed backlog) as "unknown → re-probe" rather than trusting a value that
/// no longer reflects reality — this is the rebalance signal for a recovered node.
fn peer_backlog_cache() -> &'static Mutex<HashMap<u32, (i64, Instant)>> {
    static H: std::sync::OnceLock<Mutex<HashMap<u32, (i64, Instant)>>> = std::sync::OnceLock::new();
    H.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Records a peer's piggybacked backlog together with the sample instant. Called
/// from `activate_from_peer` (in `main`) on every successful activation response.
pub(crate) fn record_peer_backlog(node: u32, backlog: i64) {
    peer_backlog_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(node, (backlog.max(0), Instant::now()));
}

/// Parse a migration target process-definition key from its wire string,
/// classifying a malformed value as invalid input (HTTP 400) with the canonical
/// message. This is the single source of truth shared by the public REST handler
/// (`migrate_process_instance_impl`) and the intra-cluster `MigrateInstance`
/// frame handler, so the two paths cannot drift on the status code: a malformed
/// key is 400 INVALID_ARGUMENT (Zeebe parity), and 404 is reserved for
/// well-formed keys that don't resolve to a live definition.
pub(crate) fn parse_migration_target_key(raw: &str) -> Result<u64, (u16, String)> {
    raw.parse::<u64>().map_err(|_| {
        (
            400,
            format!("Target process definition key '{raw}' is not a valid key."),
        )
    })
}

/// Freshness window for a cached peer backlog hint, from
/// `NANOBPMN_PEER_BACKLOG_FRESH_MS` (default 1000ms). A hint older than this is
/// considered stale and forces a re-probe of that peer, so a node that was down
/// and has just rejoined (its last sample now stale) is discovered promptly
/// instead of being under-weighted by an obsolete shallow reading.
fn peer_backlog_fresh_window() -> Duration {
    static W: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *W.get_or_init(|| {
        let ms = std::env::var("NANOBPMN_PEER_BACKLOG_FRESH_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(1000);
        Duration::from_millis(ms)
    })
}

/// Reads a peer's cached backlog **only if the sample is still fresh**. Returns
/// `None` for an unprobed peer OR one whose last sample has aged past
/// [`peer_backlog_fresh_window`] — both cases mean "don't trust a stale/absent
/// reading; probe it" to the Stage-2 weighter.
fn read_peer_backlog(node: u32) -> Option<i64> {
    read_peer_backlog_within(node, peer_backlog_fresh_window())
}

/// Freshness-window-injected core of [`read_peer_backlog`], separated so the
/// staleness policy is unit-testable without depending on the memoized global
/// window or wall-clock sleeps.
fn read_peer_backlog_within(node: u32, window: Duration) -> Option<i64> {
    peer_backlog_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&node)
        .filter(|(_, at)| at.elapsed() < window)
        .map(|(b, _)| *b)
}

/// Stage 2 plan: spread a worker's lease budget (`want`) across `num_sources`
/// sources (local + each peer) *proportional to each source's backlog* `hints`,
/// walking sources in rotated order from `start`.
///
///   * **Lap 1** caps each source at `ceil(want · hint_i / Σhint)` so deeper
///     backlogs draw a larger share and shallow/empty ones are barely probed —
///     this both equalises backlogs (drains the deepest fastest, the negative
///     feedback that closes the SLA gap a static even split leaves under skew) and
///     avoids the wasted round-trips Stage 1's blind even split spends on shallow
///     sources. The rotation-start source keeps a floor of 1 so a believed-empty
///     source is periodically re-checked and its hint refreshed.
///   * **Lap 2** revisits every source uncapped (rotated order) to soak any demand
///     left unmet, keeping the worker full when the cluster has the jobs.
///
/// When all hints are 0 it falls back to the Stage 1 even split so every source is
/// probed and learns a hint. When backlogs are balanced the proportional caps
/// equal `ceil(want / num_sources)` — i.e. identical to Stage 1, so a balanced
/// cluster sees no behaviour change. Pure and deterministic.
fn fair_plan_weighted(want: usize, hints: &[i64], start: usize) -> Vec<(usize, usize)> {
    let n = hints.len();
    if n <= 1 {
        return vec![(0, want)];
    }
    let total: i64 = hints.iter().map(|h| (*h).max(0)).sum();
    if total <= 0 || want == 0 {
        // Cold start / nothing believed available: even split so we probe and learn.
        return fair_plan(want, n, start);
    }
    let mut plan = Vec::with_capacity(n * 2);
    // Lap 1: rotated order, proportional caps.
    for k in 0..n {
        let src = (start + k) % n;
        let w = hints[src].max(0);
        let mut cap = ((want as i64 * w + total - 1) / total) as usize; // ceil
        if k == 0 {
            cap = cap.max(1); // refresh the rotation-start source
        }
        if cap > 0 {
            plan.push((src, cap));
        }
    }
    // Lap 2: rotated order, uncapped — soaks leftover from sources that filled.
    for k in 0..n {
        plan.push(((start + k) % n, want));
    }
    plan
}

/// Number of connections the dispatcher services concurrently in one pass.
/// `NANOBPMN_DISPATCH_CONCURRENCY` overrides the default; values are clamped to at
/// least 1. The default fans out enough activation round-trips to keep the engine
/// threads busy (they idled at ~16% under fully serial dispatch) without an
/// unbounded flood of High-priority activations that would crowd out completions.
fn dispatch_concurrency() -> usize {
    std::env::var("NANOBPMN_DISPATCH_CONCURRENCY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .map(|n| n.max(1))
        .unwrap_or(DEFAULT_DISPATCH_CONCURRENCY)
}

/// Whether any live connection's submission window is below full (a credit grant
/// the dispatcher would otherwise make).
fn any_credit_deficit(registry: &Registry) -> bool {
    registry.all_connections().iter().any(|conn| {
        !conn.closed.load(Ordering::Relaxed)
            && conn.submission_window - conn.submission_outstanding.load(Ordering::Relaxed) > 0
    })
}

/// Refills each connection's submission window when intake is clear, pacing the
/// grant against the drain-stall guard's completion-fed token bucket while the
/// servo is metering. Under a hard block it grants nothing (windows drain); while
/// metering the total grant across connections is bounded by the tokens the
/// completion drain has returned, so intake tracks drain; otherwise each window is
/// topped back to full.
fn topup_submission_credits(server: &ServerImpl, registry: &Arc<Registry>) {
    if server.create_admission_blocked() {
        // Count a withheld grant only when the valve actually withholds one: some
        // live connection has a credit deficit. An empty registry or full windows
        // hold nothing back, so a halted sweep over them is not pacing.
        if server.drain_guard().blocks_creates() && any_credit_deficit(registry) {
            server.drain_guard().note_paced();
        }
        return;
    }
    let metering = server.drain_guard().is_metering();
    for conn in registry.all_connections() {
        if conn.closed.load(Ordering::Relaxed) {
            continue;
        }
        let outstanding = conn.submission_outstanding.load(Ordering::Relaxed);
        let want = conn.submission_window - outstanding;
        if want <= 0 {
            continue;
        }
        // While metering, spend from the shared completion-fed bucket so the
        // node-wide grant rate cannot outrun the drain; the bucket empties and
        // later connections in this pass simply wait for the next tick's refill.
        let grant = if metering {
            server.drain_guard().take_credits(want)
        } else {
            want
        };
        if grant > 0 {
            conn.grant_submission_credits(grant);
        }
    }
}

#[cfg(test)]
mod fair_plan_tests {
    use super::fair_plan;

    /// Executes a `fair_plan` against a per-source supply (how many jobs each
    /// source can actually yield), returning the per-source counts the worker
    /// would receive. Mirrors the dispatcher loop: each probe takes
    /// `min(cap, remaining, supply_left)` from its source.
    fn run(want: usize, supply: &[usize], start: usize) -> Vec<usize> {
        let n = supply.len();
        let mut got = vec![0usize; n];
        let mut pushed = 0usize;
        let mut left: Vec<usize> = supply.to_vec();
        for (src, cap) in fair_plan(want, n, start) {
            let remaining = want - pushed;
            if remaining == 0 {
                break;
            }
            let ask = cap.min(remaining).min(left[src]);
            got[src] += ask;
            left[src] -= ask;
            pushed += ask;
        }
        got
    }

    #[test]
    fn single_source_takes_everything_uncapped() {
        // No peers (num_sources == 1): historical local-only behaviour.
        assert_eq!(fair_plan(64, 1, 0), vec![(0, 64)]);
        assert_eq!(run(64, &[1000], 0), vec![64]);
    }

    #[test]
    fn abundant_supply_spreads_evenly_no_monopoly() {
        // Local (src 0) has a huge backlog but must not monopolise the budget:
        // each source is quota-capped to ceil(64/3)=22 on lap 1.
        let got = run(64, &[10_000, 10_000, 10_000], 0);
        assert_eq!(got.iter().sum::<usize>(), 64);
        // Every source contributes; the spread is within one quota of even.
        assert!(got.iter().all(|&c| c > 0), "no source starved: {got:?}");
        assert!(*got.iter().max().unwrap() - *got.iter().min().unwrap() <= 22);
    }

    #[test]
    fn local_backlog_does_not_starve_a_backed_up_peer() {
        // The reported bug: local always has jobs, so strict local-first never
        // reaches the peer. With fairness, peers still get drawn from.
        let got = run(60, &[10_000, 500, 500], 0);
        assert_eq!(got.iter().sum::<usize>(), 60);
        assert!(got[1] > 0 && got[2] > 0, "peers must be served: {got:?}");
    }

    #[test]
    fn leftover_from_dry_sources_is_soaked_by_others() {
        // Peers are empty; lap 2 lets the local source soak the full budget so
        // the worker still fills rather than going hungry.
        let got = run(64, &[10_000, 0, 0], 0);
        assert_eq!(got, vec![64, 0, 0]);
    }

    #[test]
    fn conserves_to_total_supply_when_cluster_is_underfull() {
        // Total available (30) < want (64): take everything, no over-count.
        let got = run(64, &[10, 10, 10], 1);
        assert_eq!(got, vec![10, 10, 10]);
    }

    #[test]
    fn rotation_changes_which_source_is_short() {
        // An uneven split (65 over 3) shorts the LAST source served by one unit;
        // rotating `start` moves that disadvantage around so no source is
        // permanently penalised over many passes.
        let a = run(65, &[10_000, 10_000, 10_000], 0); // order 0,1,2 -> src2 short
        let b = run(65, &[10_000, 10_000, 10_000], 1); // order 1,2,0 -> src0 short
        assert_eq!(a.iter().sum::<usize>(), 65);
        assert_eq!(b.iter().sum::<usize>(), 65);
        assert_eq!(a, vec![22, 22, 21]);
        assert_eq!(b, vec![21, 22, 22]);
    }
}

#[cfg(test)]
mod registry_tests {
    use super::*;

    /// #2619: an awaited REST-field create stays local (the completion wait
    /// reads this node's read store); fire-and-forget is placed cluster-wide.
    #[test]
    fn rest_field_create_placement_keeps_awaited_creates_local() {
        assert_eq!(rest_create_placement(true), crate::CreatePlacement::Local);
        assert!(!rest_create_placement(true).may_forward());
        assert_eq!(
            rest_create_placement(false),
            crate::CreatePlacement::Cluster
        );
        assert!(rest_create_placement(false).may_forward());
    }

    #[test]
    fn fire_and_forget_spawns_only_with_an_in_flight_slot() {
        // Compliant producer under Raft holding a free in-flight-create slot ->
        // spawn the concurrent fire-and-forget path.
        assert!(should_spawn_fire_and_forget(false, true, true));

        // No free slot (the connection has a full window of creates already in
        // flight — genuinely over budget): fall to the inline (serialized) path so
        // the reader blocks and TCP backpressure throttles just this socket.
        assert!(
            !should_spawn_fire_and_forget(false, true, false),
            "no in-flight slot must not spawn"
        );

        // awaitCompletion always stays inline (completion wait needs local reads),
        // regardless of slot availability.
        assert!(!should_spawn_fire_and_forget(true, true, true));

        // Single-node (no Raft): the spawn path does not apply; creates are inline.
        assert!(!should_spawn_fire_and_forget(false, false, true));
    }

    fn reply_test_connection(queue: usize) -> (Arc<Connection>, mpsc::Receiver<ServerFrame>) {
        let (tx, rx) = mpsc::channel::<ServerFrame>(queue);
        let conn = Arc::new(Connection {
            id: 1,
            tx,
            subs: Mutex::new(HashMap::new()),
            submission_outstanding: AtomicI64::new(0),
            submission_window: 0,
            create_slots: Arc::new(tokio::sync::Semaphore::new(0)),
            await_slots: Arc::new(tokio::sync::Semaphore::new(8)),
            limits: FalconLimits::client_from_env(),
            closed: AtomicBool::new(false),
            disconnected: tokio::sync::watch::channel(false).0,
            peer_stops: tokio::sync::watch::Sender::new(false),
            wants_redispatch: Arc::new(AtomicBool::new(false)),
            last_seen_ms: AtomicU64::new(0),
            reply_overflow: Arc::new(AtomicUsize::new(0)),
            shutdown: Notify::new(),
        });
        (conn, rx)
    }

    /// #3690: a committed reply must not be dropped by a full writer queue;
    /// it waits for writer room and is delivered once the queue drains.
    #[tokio::test]
    async fn committed_reply_waits_for_a_full_writer_queue() {
        let (conn, mut rx) = reply_test_connection(1);
        assert!(conn.send(ServerFrame::Heartbeat), "fill the queue");
        assert!(!conn.send(ServerFrame::Heartbeat), "the queue is full");
        spawn_committed_reply(&conn, 5, Some(64 * 1024), async move {
            (200, Some(serde_json::json!({"ok": true})))
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(matches!(rx.recv().await, Some(ServerFrame::Heartbeat)));
        let reply = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap();
        assert!(matches!(
            reply,
            Some(ServerFrame::CommandResult {
                corr: 5,
                status: 200,
                body: Some(_)
            })
        ));
    }

    /// #3690: the owning peer's pipelined job completion (complete / fail /
    /// throwError) is committed too, so a full writer queue must delay its
    /// reply, never drop it.
    #[tokio::test]
    async fn owner_side_job_reply_waits_for_a_full_writer_queue() {
        let (conn, mut rx) = reply_test_connection(1);
        assert!(conn.send(ServerFrame::Heartbeat), "fill the queue");
        pipeline_job_command(
            &conn,
            11,
            Ok((Arc::new(Vec::new()), Commit::ready())),
            Instant::now(),
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(matches!(rx.recv().await, Some(ServerFrame::Heartbeat)));
        let reply = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap();
        assert!(matches!(
            reply,
            Some(ServerFrame::CommandResult {
                corr: 11,
                status: 200,
                ..
            })
        ));
    }

    /// #3690: in-flight committing writes (e.g. awaited creates waiting for
    /// process completion) must not hold writer capacity, so activation and
    /// control replies on the same link still go out meanwhile.
    #[tokio::test]
    async fn pending_committed_writes_hold_no_writer_capacity() {
        let (conn, mut rx) = reply_test_connection(2);
        for corr in 0..8 {
            spawn_committed_reply(&conn, corr, None, std::future::pending());
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(conn.send(ServerFrame::Heartbeat));
        assert!(conn.send(ServerFrame::Heartbeat));
        assert!(matches!(rx.recv().await, Some(ServerFrame::Heartbeat)));
    }

    /// #3690: a write on a connection that is already gone never applies, so
    /// it never commits a result nobody can receive.
    #[tokio::test]
    async fn committed_reply_does_not_apply_on_a_closed_connection() {
        let (conn, rx) = reply_test_connection(4);
        drop(rx);
        let applied = Arc::new(AtomicBool::new(false));
        let flag = applied.clone();
        spawn_committed_reply(&conn, 5, None, async move {
            flag.store(true, Ordering::SeqCst);
            (204, None)
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!applied.load(Ordering::SeqCst));
    }

    /// #3690: with a reduced peer message limit, a committed reply larger
    /// than one message goes out as slices, each within the limit, through a
    /// writer queue too small to hold them all (later slices wait for room,
    /// never dropped), and reassembles to exactly the committed result.
    #[tokio::test]
    async fn oversized_committed_reply_is_sliced_within_the_peer_limit() {
        let cap = 4096;
        let (conn, mut rx) = reply_test_connection(1);
        let body = serde_json::json!({
            "evaluatedDecisions": (0..400)
                .map(|i| serde_json::json!({"i": i, "output": "é\"x\n".repeat(8)}))
                .collect::<Vec<_>>(),
        });
        assert!(serde_json::to_string(&body).unwrap().len() > 4 * cap);
        let expected = body.clone();
        spawn_committed_reply(&conn, 9, Some(cap), async move { (200, Some(body)) });
        let mut slices = nano_falcon_protocol::reply_transfer::ReplyReassembly::new(usize::MAX);
        let mut count = 0;
        let done = loop {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await
                .unwrap()
                .unwrap();
            let len = serde_json::to_string(&frame).unwrap().len();
            assert!(
                len <= cap,
                "a {len}-byte frame exceeds the {cap}-byte peer limit"
            );
            count += 1;
            let ServerFrame::CommandResultSlice {
                corr,
                seq,
                bytes,
                last,
            } = frame
            else {
                panic!("expected a slice, got {frame:?}");
            };
            assert_eq!(corr, 9);
            if let Some(done) = slices.accept(corr, seq, &bytes, last).unwrap() {
                break done;
            }
        };
        assert!(count > 4);
        assert_eq!(done, (200, Some(expected)));
    }

    /// #4888: a report with an entry per partition reaches a peer on the
    /// smallest message limit. One frame over it closes the peer's Raft lane,
    /// and the next report closes it again.
    #[tokio::test]
    async fn a_report_of_many_partitions_fits_the_smallest_peer_limit() {
        const PARTITIONS: u64 = 4096;
        let cap = nano_server_raft::raft_net::MIN_CLUSTER_WS_MESSAGE_BYTES;
        // A replica of every partition that leads only a few of them.
        let topology = crate::cluster::Topology::genesis(crate::cluster::ClusterSettings {
            node_id: 0,
            peers: (0..64).map(|n| format!("http://n{n}")).collect(),
            num_partitions: PARTITIONS,
            replication_factor: 64,
            observers: Vec::new(),
        });
        let journals = topology
            .local_partitions()
            .iter()
            .map(|p| crate::Journal::in_memory_partition(*p))
            .collect();
        let server = crate::build_server_in_memory(journals, topology);
        let registry = Registry::new();

        for frame in [
            ClientFrame::ReplicaStatus { corr: 9 },
            ClientFrame::ReplicaLineage {
                corr: 9,
                seal: None,
            },
        ] {
            let name = format!("{frame:?}");
            let (conn, mut rx) = reply_test_connection(1);
            handle_client_frame(&server, &registry, &conn, "w", frame, Channel::Cluster).await;
            let mut slices = nano_falcon_protocol::reply_transfer::ReplyReassembly::new(usize::MAX);
            let (status, body) = loop {
                let frame = tokio::time::timeout(std::time::Duration::from_secs(30), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                let len = serde_json::to_string(&frame).unwrap().len();
                assert!(len <= cap, "{name}: a {len}-byte frame, the limit is {cap}");
                let ServerFrame::CommandResultSlice {
                    corr,
                    seq,
                    bytes,
                    last,
                } = frame
                else {
                    panic!("{name}: the report is too small to test the limit");
                };
                assert_eq!(corr, 9);
                if let Some(done) = slices.accept(corr, seq, &bytes, last).unwrap() {
                    break done;
                }
            };
            assert_eq!(status, 200);
            let reported = body.unwrap()["partitions"].as_object().unwrap().len();
            assert_eq!(reported as u64, PARTITIONS, "{name}");
        }
    }

    fn test_connection(id: ConnId) -> Arc<Connection> {
        let (tx, _rx) = mpsc::channel::<ServerFrame>(1);
        Arc::new(Connection {
            id,
            tx,
            subs: Mutex::new(HashMap::new()),
            submission_outstanding: AtomicI64::new(0),
            submission_window: 0,
            create_slots: Arc::new(tokio::sync::Semaphore::new(0)),
            await_slots: Arc::new(tokio::sync::Semaphore::new(8)),
            limits: FalconLimits::client_from_env(),
            closed: AtomicBool::new(false),
            disconnected: tokio::sync::watch::channel(false).0,
            peer_stops: tokio::sync::watch::Sender::new(false),
            wants_redispatch: Arc::new(AtomicBool::new(false)),
            last_seen_ms: AtomicU64::new(0),
            reply_overflow: Arc::new(AtomicUsize::new(0)),
            shutdown: Notify::new(),
        })
    }

    #[test]
    fn falcon_lease_reconciliation_matches_rest_and_is_client_only() {
        // #1283: the public `/falcon` client edge reconciles the canonical
        // `jobLeaseToken` with the legacy `leaseToken` through the SAME shared
        // rule as REST (`reconcile_lease_token`): a matching dual-sent pair is
        // accepted (not rejected as a duplicate the way a `serde` alias would be),
        // and a conflicting pair is refused with a 400. The intra-cluster peer
        // wire always carries the legacy field by byte-compat design, so the
        // cluster channel passes the token through WITHOUT reconciling or counting
        // — otherwise a plain forward hop would inflate the migration metric.
        let (tx, mut rx) = mpsc::channel::<ServerFrame>(4);
        let conn = Arc::new(Connection {
            id: 1,
            tx,
            subs: Mutex::new(HashMap::new()),
            submission_outstanding: AtomicI64::new(0),
            submission_window: 0,
            create_slots: Arc::new(tokio::sync::Semaphore::new(0)),
            await_slots: Arc::new(tokio::sync::Semaphore::new(8)),
            limits: FalconLimits::client_from_env(),
            closed: AtomicBool::new(false),
            disconnected: tokio::sync::watch::channel(false).0,
            peer_stops: tokio::sync::watch::Sender::new(false),
            wants_redispatch: Arc::new(AtomicBool::new(false)),
            last_seen_ms: AtomicU64::new(0),
            reply_overflow: Arc::new(AtomicUsize::new(0)),
            shutdown: Notify::new(),
        });

        // Client edge: matching dual-send is accepted and reconciles to one token.
        assert_eq!(
            reconcile_falcon_lease(
                &conn,
                1,
                Channel::Client,
                Some("t".into()),
                Some("t".into())
            ),
            Some(Some("t".into())),
        );
        // Client edge: canonical-only is accepted and preferred.
        assert_eq!(
            reconcile_falcon_lease(&conn, 1, Channel::Client, Some("t".into()), None),
            Some(Some("t".into())),
        );
        // Client edge: legacy-only is accepted.
        assert_eq!(
            reconcile_falcon_lease(&conn, 1, Channel::Client, None, Some("t".into())),
            Some(Some("t".into())),
        );
        assert!(
            rx.try_recv().is_err(),
            "no error reply on accepted requests"
        );

        // Client edge: a conflicting pair is rejected with a 400 and stops dispatch.
        assert_eq!(
            reconcile_falcon_lease(
                &conn,
                7,
                Channel::Client,
                Some("a".into()),
                Some("b".into())
            ),
            None,
        );
        match rx.try_recv() {
            Ok(ServerFrame::CommandResult { corr, status, .. }) => {
                assert_eq!(corr, 7, "the 400 is addressed to the offending command");
                assert_eq!(status, 400, "a conflicting lease pair is a bad request");
            }
            other => panic!("expected a 400 CommandResult, got {other:?}"),
        }

        // Cluster channel: even a (never-emitted) conflicting pair is passed
        // through untouched — no reconciliation, no 400, no legacy-name count.
        assert_eq!(
            reconcile_falcon_lease(
                &conn,
                1,
                Channel::Cluster,
                Some("a".into()),
                Some("b".into())
            ),
            Some(Some("a".into())),
        );
        assert!(
            rx.try_recv().is_err(),
            "the intra-cluster peer wire is never reconciled or rejected"
        );
    }

    /// #4092 review: with strict mode off the gate admits a cluster frame
    /// before reading its text, so a forwarded frame is never parsed twice.
    #[test]
    fn strict_off_admits_a_cluster_frame_without_parsing_it() {
        let server = crate::ServerImpl::default();
        assert!(!server.engine_enforcement.strict());
        let cancel: ClientFrame = serde_json::from_value(serde_json::json!({
            "type": "cancelInstance", "corr": 1, "instanceKey": "1"
        }))
        .expect("a cancel frame");
        assert!(strict_admits_on(
            &server,
            Channel::Cluster,
            "not json {",
            &cancel
        ));
    }

    /// Review on #2841: a halted dispatcher sweep counts a withheld create only
    /// when some live connection actually lacks credit — an empty registry, full
    /// windows or a closed connection hold nothing back.
    #[test]
    fn halted_sweep_counts_paced_only_for_a_real_credit_deficit() {
        let server = crate::ServerImpl::default();
        server.drain_guard().publish(true, true);
        let registry = Arc::new(Registry::new());
        let base = server.drain_guard().paced();

        topup_submission_credits(&server, &registry);
        assert_eq!(server.drain_guard().paced(), base, "empty registry");

        registry.register(test_connection(1)); // window 0: already full
        topup_submission_credits(&server, &registry);
        assert_eq!(server.drain_guard().paced(), base, "full window");

        let Ok(mut c) = Arc::try_unwrap(test_connection(2)) else {
            panic!("fresh connection is uniquely owned");
        };
        c.submission_window = 4;
        let c = Arc::new(c);
        c.closed.store(true, Ordering::Relaxed);
        registry.register(c.clone());
        topup_submission_credits(&server, &registry);
        assert_eq!(server.drain_guard().paced(), base, "closed connection");

        c.closed.store(false, Ordering::Relaxed);
        topup_submission_credits(&server, &registry);
        assert_eq!(server.drain_guard().paced(), base + 1, "real deficit held");
    }

    #[test]
    fn unregister_is_idempotent_so_the_active_gauge_cannot_drift_negative() {
        // The reaper and handle_socket can both unregister the SAME connection
        // (reaper marks it dead + unregisters; the reader loop then returns and
        // handle_socket unregisters again). The disconnect must be counted exactly
        // once — the second call returns false and does NOT decrement the gauge.
        let registry = Registry::new();
        let conn = test_connection(7);
        registry.register(conn.clone());

        assert_eq!(registry.all_connections().len(), 1, "registered once");
        assert!(registry.unregister(7), "first unregister removes + counts");
        assert!(registry.all_connections().is_empty(), "connection gone");
        assert!(
            !registry.unregister(7),
            "second unregister is a no-op: it must not decrement the gauge again"
        );
        assert!(
            !registry.unregister(999),
            "unregistering an unknown id is a no-op too"
        );
    }

    #[test]
    fn unregistering_the_last_connection_of_a_type_drops_its_zero_count_entry() {
        // Issue #1294 review: `unregister` emptied the per-type roster but left the
        // `by_type` key behind, so `workers_per_type` kept returning a zero-count
        // entry for a fully-disconnected job type. Chained into the provisioning
        // monitor's `current` set, that phantom entry kept the type "current"
        // forever — its Prometheus series was never removed and the 1 Hz collector
        // kept scanning an ever-growing historical set. The fix removes the key
        // once its roster empties.
        let registry = Registry::new();
        let conn = test_connection(21);
        registry.register(conn.clone());
        registry.index("phantom-type", 21);
        registry.index("shared-type", 21);
        let other = test_connection(22);
        registry.register(other.clone());
        registry.index("shared-type", 22);

        // Two types visible while both connections are live.
        let before = registry.workers_per_type();
        assert_eq!(before.get("phantom-type"), Some(&1));
        assert_eq!(before.get("shared-type"), Some(&2));

        // Unregistering conn 21 empties `phantom-type` (its only member) — the key
        // must be dropped — but only *decrements* `shared-type` (conn 22 remains).
        assert!(registry.unregister(21));
        let after = registry.workers_per_type();
        assert!(
            !after.contains_key("phantom-type"),
            "an emptied roster must not leave a zero-count entry behind"
        );
        assert_eq!(
            after.get("shared-type"),
            Some(&1),
            "a type with a surviving connection keeps its (decremented) count"
        );
    }

    #[test]
    fn unregistering_the_last_connection_of_a_type_prunes_its_round_robin_cursor() {
        // Issue #1294 review: `unregister` prunes the emptied `by_type` roster but
        // left the matching round-robin cursor in `rr`. `dispatch_plan` creates an
        // `rr` entry for every subscribed job type, and `Subscribe` accepts
        // caller-supplied job types with no cardinality limit, so repeated
        // subscribe/disconnect cycles would retain one `String` per historical type
        // indefinitely. The fix prunes `rr` against the surviving roster.
        let registry = Registry::new();
        let conn = test_connection(31);
        registry.register(conn.clone());
        registry.index("ephemeral-type", 31);
        registry.index("durable-type", 31);
        let other = test_connection(32);
        registry.register(other.clone());
        registry.index("durable-type", 32);

        // Force the round-robin cursors to exist for both types.
        let _ = registry.dispatch_plan(0);
        {
            let rr = registry.rr.lock().expect("registry poisoned");
            assert!(rr.contains_key("ephemeral-type"));
            assert!(rr.contains_key("durable-type"));
        }

        // Unregistering conn 31 removes `ephemeral-type` entirely (its only member)
        // but leaves `durable-type` with conn 32. The stale cursor for the removed
        // type must be pruned; the surviving type's cursor must be kept.
        assert!(registry.unregister(31));
        let rr = registry.rr.lock().expect("registry poisoned");
        assert!(
            !rr.contains_key("ephemeral-type"),
            "a fully-disconnected job type must not retain its round-robin cursor"
        );
        assert!(
            rr.contains_key("durable-type"),
            "a type with a surviving connection keeps its round-robin cursor"
        );
    }

    #[test]
    fn index_after_unregister_does_not_resurrect_a_phantom_roster_entry() {
        // Issue #1294 review: the reaper/subscribe race. The reaper marks a silent
        // connection closed and unregisters it (removing it from `conns` and pruning
        // its `by_type` rosters), but a concurrent `reader_loop` may already have
        // selected a `Subscribe` frame and be inside `handle_client_frame`, which
        // calls `index`. If that `index` lands AFTER the reaper's prune, the second
        // `unregister` (from `handle_socket`) is a no-op — the connection is already
        // gone from `conns`, so it returns before the `by_type` prune — leaving a
        // permanent phantom roster entry. `workers_per_type` then counts a worker
        // that does not exist and the provisioning monitor suppresses `Starved`.
        // The fix makes `index` reject a connection that is no longer registered
        // (or already marked closed), so the late index is dropped.
        let registry = Registry::new();
        let conn = test_connection(41);
        registry.register(conn.clone());
        registry.index("race-type", 41);
        assert_eq!(registry.workers_per_type().get("race-type"), Some(&1));

        // The reaper wins: it unregisters the connection (removing it from `conns`
        // and pruning the `race-type` roster) before the in-flight Subscribe indexes.
        assert!(registry.unregister(41));
        assert!(
            !registry.workers_per_type().contains_key("race-type"),
            "roster emptied by the reaper"
        );

        // The concurrent Subscribe's `index` now lands — after the prune. It must be
        // rejected, not resurrect a phantom entry.
        registry.index("race-type", 41);
        let after = registry.workers_per_type();
        assert!(
            !after.contains_key("race-type"),
            "a late index for an unregistered connection must not leave a phantom roster entry"
        );

        // The second `unregister` (handle_socket, after the reader loop returns) is a
        // no-op and must not be relied on to clean up.
        assert!(
            !registry.unregister(41),
            "already unregistered by the reaper"
        );
        assert!(
            !registry.workers_per_type().contains_key("race-type"),
            "the phantom entry stays rejected after the no-op second unregister"
        );
    }

    #[test]
    fn index_rejects_a_connection_marked_closed_but_not_yet_unregistered() {
        // The reaper sets `closed` BEFORE it calls `unregister` (spawn_reaper). In
        // that window the connection is still present in `conns`, so a presence-only
        // check would still index it. The `closed` guard covers this window: a
        // connection the reaper has marked dead must not be (re)indexed even while
        // it is still registered.
        let registry = Registry::new();
        let conn = test_connection(42);
        registry.register(conn.clone());
        conn.closed.store(true, Ordering::Relaxed);

        registry.index("closing-type", 42);
        assert!(
            !registry.workers_per_type().contains_key("closing-type"),
            "a connection already marked closed must not be indexed"
        );
    }

    #[cfg(feature = "console")]
    #[test]
    fn consumers_lists_one_row_per_subscription_with_worker_and_last_seen() {
        // A hired Falcon agent = a connection with a job subscription. `consumers`
        // must surface it as (job type, lease-owner worker, last-seen) so the
        // console panel can render it — the core of issue #404.
        let registry = Registry::new();
        let conn = test_connection(11);
        conn.last_seen_ms
            .store(1_700_000_000_000, Ordering::Relaxed);
        conn.subs.lock().unwrap().insert(
            "convergence-loop:review-round".to_string(),
            Arc::new(Subscription {
                worker: "review-agent".to_string(),
                timeout: 0,
                fetch_variable: None,
                with_lease: false,
                credits: AtomicI64::new(0),
                caller: None,
                serves_tenant: AtomicBool::new(true),
                assigned: false,
            }),
        );
        registry.register(conn);

        let got = registry.consumers();
        assert_eq!(got.len(), 1, "one subscription ⇒ one consumer row");
        assert_eq!(got[0].job_type, "convergence-loop:review-round");
        assert_eq!(got[0].worker, "review-agent");
        assert_eq!(
            got[0].last_seen_ms, 1_700_000_000_000,
            "carries the connection's last-seen timestamp"
        );
    }

    #[cfg(feature = "console")]
    #[test]
    fn consumers_is_empty_with_no_subscriptions() {
        let registry = Registry::new();
        registry.register(test_connection(12)); // connected but not subscribed
        assert!(
            registry.consumers().is_empty(),
            "a connection with no subscriptions is not a job consumer"
        );
    }

    fn test_connection_with_rx(
        id: ConnId,
        cap: usize,
    ) -> (Arc<Connection>, mpsc::Receiver<ServerFrame>) {
        let (tx, rx) = mpsc::channel::<ServerFrame>(cap);
        let conn = Arc::new(Connection {
            id,
            tx,
            subs: Mutex::new(HashMap::new()),
            submission_outstanding: AtomicI64::new(0),
            submission_window: 0,
            create_slots: Arc::new(tokio::sync::Semaphore::new(0)),
            await_slots: Arc::new(tokio::sync::Semaphore::new(8)),
            limits: FalconLimits::client_from_env(),
            closed: AtomicBool::new(false),
            disconnected: tokio::sync::watch::channel(false).0,
            peer_stops: tokio::sync::watch::Sender::new(false),
            wants_redispatch: Arc::new(AtomicBool::new(false)),
            last_seen_ms: AtomicU64::new(0),
            reply_overflow: Arc::new(AtomicUsize::new(0)),
            shutdown: Notify::new(),
        });
        (conn, rx)
    }

    /// #3899: a correlated `CommandResult` is never dropped by a full outbound
    /// buffer. Under a large drain the dispatcher keeps the buffer full of
    /// activations, so a reply that went through the drop-on-full path (e.g. a
    /// timed-out job command's 503 for a command that applied later) was lost
    /// and the worker saw "no commandResult; outcome unknown".
    #[tokio::test]
    async fn correlated_command_result_survives_a_full_outbound_buffer() {
        let (conn, mut rx) = test_connection_with_rx(77, 2);
        assert!(conn.send(ServerFrame::Heartbeat));
        assert!(conn.send(ServerFrame::Heartbeat));
        // Buffer full: an uncorrelated frame is shed (slow-consumer guard)...
        assert!(!conn.send(ServerFrame::Heartbeat));
        // ...but a correlated command result is still delivered.
        conn.send(ServerFrame::CommandResult {
            corr: 9,
            status: 503,
            body: None,
        });
        let mut got = false;
        for _ in 0..3 {
            match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(ServerFrame::CommandResult { corr: 9, .. })) => {
                    got = true;
                    break;
                }
                Ok(Some(_)) => {}
                _ => break,
            }
        }
        assert!(got, "the correlated reply was dropped by a full buffer");
        assert!(!conn.closed.load(Ordering::Relaxed));
    }

    /// #3899: when a client stops reading so long that overflowed replies pile
    /// up past the bound, the connection is closed (the client sees the
    /// disconnect) instead of silently dropping a result.
    #[tokio::test]
    async fn reply_overflow_past_the_bound_closes_the_connection() {
        let (conn, _rx) = test_connection_with_rx(78, 1);
        assert!(conn.send(ServerFrame::Heartbeat));
        for corr in 1..=(REPLY_OVERFLOW_CAP as u64) {
            assert!(conn.send(ServerFrame::CommandResult {
                corr,
                status: 200,
                body: None,
            }));
        }
        assert!(!conn.closed.load(Ordering::Relaxed));
        assert!(!conn.send(ServerFrame::CommandResult {
            corr: u64::MAX,
            status: 200,
            body: None,
        }));
        assert!(
            conn.closed.load(Ordering::Relaxed),
            "overflow must close, not drop"
        );
        assert!(
            *conn.disconnected.subscribe().borrow(),
            "overflow close must signal the writer so a stalled send is released"
        );
    }

    /// #3899: an awaited instance's `InstanceCompleted` is a correlated reply
    /// sent exactly once, so a full buffer must not drop it either.
    #[tokio::test]
    async fn correlated_instance_completed_survives_a_full_outbound_buffer() {
        let (conn, mut rx) = test_connection_with_rx(79, 1);
        assert!(conn.send(ServerFrame::Heartbeat));
        assert!(!conn.send(ServerFrame::Heartbeat));
        assert!(conn.send(ServerFrame::InstanceCompleted {
            corr: 5,
            process_instance_key: "1".into(),
            process_completed: true,
            variables: serde_json::Value::Null,
        }));
        let mut got = false;
        for _ in 0..2 {
            match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(ServerFrame::InstanceCompleted { corr: 5, .. })) => {
                    got = true;
                    break;
                }
                Ok(Some(_)) => {}
                _ => break,
            }
        }
        assert!(got, "the awaited completion was dropped by a full buffer");
    }

    /// #3899: the overflow-close path ends a writer stalled on a peer that
    /// stopped reading, releasing a reader blocked in `send_committed`.
    #[tokio::test(start_paused = true)]
    async fn reply_overflow_close_releases_a_send_blocked_behind_a_stalled_writer() {
        let (conn, rx) = test_connection_with_rx(80, 1);
        let sink = Box::pin(futures_util::sink::unfold((), |(), _m: Message| {
            std::future::pending::<Result<(), ()>>()
        }));
        let writer = tokio::spawn(writer_task(
            Arc::new(AtomicBool::new(false)),
            sink,
            rx,
            Arc::new(Notify::new()),
            conn.disconnected.subscribe(),
        ));
        // Fill the buffer behind the stalled writer.
        for _ in 0..8 {
            conn.send(ServerFrame::Heartbeat);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!conn.send(ServerFrame::Heartbeat), "buffer is full");
        let blocked = {
            let conn = conn.clone();
            tokio::spawn(async move {
                conn.send_committed(ServerFrame::CommandResult {
                    corr: 1,
                    status: 200,
                    body: None,
                })
                .await
            })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!blocked.is_finished(), "the inline reply is blocked");
        conn.reply_overflow
            .store(REPLY_OVERFLOW_CAP, Ordering::Release);
        assert!(!conn.send(ServerFrame::CommandResult {
            corr: 2,
            status: 200,
            body: None,
        }));
        tokio::time::timeout(Duration::from_secs(1), writer)
            .await
            .expect("writer stops on overflow close")
            .unwrap();
        let delivered = tokio::time::timeout(Duration::from_secs(1), blocked)
            .await
            .expect("blocked send released")
            .unwrap();
        assert!(
            !delivered,
            "the blocked send fails: the client sees a disconnect"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn session_watchdog_unregisters_a_revoked_connection_while_the_reader_is_busy() {
        // #2706: revocation must not depend on the reader reaching its next
        // select (it may be awaiting a command), so the watchdog alone ends it.
        use nano_server_net::security::session::{SessionHandle, SessionStore};
        let store = Arc::new(SessionStore::new(Duration::from_secs(100)));
        let principal = nano_server_net::security::Principal::new(
            "alice",
            nano_server_net::security::PrincipalKind::User,
            "basic",
        );
        let n = store.create(principal, None).unwrap();
        let handle = SessionHandle::capture(store.clone(), &n.id).unwrap();
        let registry = Registry::new();
        let conn = test_connection(41);
        registry.register(conn.clone());
        let watchdog = tokio::spawn(session_watchdog(handle, registry.clone(), conn.clone()));
        tokio::time::sleep(SESSION_RECHECK * 2).await;
        assert!(!conn.closed.load(Ordering::Relaxed), "live session stays");
        store.remove(&n.id);
        tokio::time::timeout(SESSION_RECHECK * 3, watchdog)
            .await
            .expect("watchdog ends after logout")
            .unwrap();
        assert!(conn.closed.load(Ordering::Relaxed));
        assert!(*conn.disconnected.subscribe().borrow());
        assert!(!registry.unregister(41), "already unregistered");
    }

    #[tokio::test(start_paused = true)]
    async fn writer_stops_on_disconnect_even_when_the_send_is_stalled() {
        // #2706: a peer that stops reading must not keep the writer draining
        // buffered jobs after the connection is unregistered.
        let sink = Box::pin(futures_util::sink::unfold((), |(), _m: Message| {
            std::future::pending::<Result<(), ()>>()
        }));
        let (tx, rx) = mpsc::channel::<ServerFrame>(4);
        tx.try_send(ServerFrame::Heartbeat).unwrap();
        let (gone, gone_rx) = tokio::sync::watch::channel(false);
        let writer = tokio::spawn(writer_task(
            Arc::new(AtomicBool::new(false)),
            sink,
            rx,
            Arc::new(Notify::new()),
            gone_rx,
        ));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!writer.is_finished(), "the send is stalled");
        gone.send_replace(true);
        tokio::time::timeout(Duration::from_secs(1), writer)
            .await
            .expect("writer stops on disconnect")
            .unwrap();
        drop(tx);
    }

    /// Falcon frames have no generated request validator, so an out-of-range
    /// `businessId` on a `PublishMessage` reaches the engine's check and must
    /// come back as a 400 `CommandResult` rather than panicking the
    /// correlation path (#1295 review). The 256-character boundary is accepted.
    #[tokio::test]
    async fn publish_message_with_an_out_of_range_business_id_is_a_400() {
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, mut rx) = test_connection_with_rx(7, 8);
        let publish = |corr: u64, business_id: String| ClientFrame::PublishMessage {
            synchronous_correlation: false,
            corr,
            name: "m".into(),
            correlation_key: "k".into(),
            variables: None,
            business_id: Some(business_id),
            only_partitions: None,
            operation_reference: None,
            message_key: None,
            time_to_live: None,
            message_id: None,
            deadline: None,
        };
        let status_of = |frame: Option<ServerFrame>| match frame {
            Some(ServerFrame::CommandResult { status, .. }) => status,
            other => panic!("expected a CommandResult, got {other:?}"),
        };

        for (corr, id) in [(1, "x".repeat(257)), (2, String::new())] {
            handle_client_frame(
                &server,
                &registry,
                &conn,
                "w",
                publish(corr, id),
                Channel::Cluster,
            )
            .await;
            assert_eq!(status_of(rx.try_recv().ok()), 400);
        }
        handle_client_frame(
            &server,
            &registry,
            &conn,
            "w",
            publish(3, "x".repeat(256)),
            Channel::Cluster,
        )
        .await;
        assert_eq!(status_of(rx.try_recv().ok()), 200);
    }

    /// #1434 (PR #1786 review): only an OMITTED `messageKey` selects the
    /// minting path. A present but unparseable key (non-numeric, overflowing)
    /// is rejected with 400 rather than silently replaced by a fresh key.
    #[tokio::test]
    async fn publish_message_with_an_invalid_message_key_is_a_400() {
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, mut rx) = test_connection_with_rx(7, 8);
        let publish = |corr: u64, message_key: Option<String>| ClientFrame::PublishMessage {
            synchronous_correlation: false,
            corr,
            name: "m".into(),
            correlation_key: "k".into(),
            variables: None,
            business_id: None,
            only_partitions: None,
            operation_reference: None,
            message_key,
            time_to_live: None,
            message_id: None,
            deadline: None,
        };
        let status_of = |frame: Option<ServerFrame>| match frame {
            Some(ServerFrame::CommandResult { status, .. }) => status,
            other => panic!("expected a CommandResult, got {other:?}"),
        };
        for (corr, key, want) in [
            (1, Some("abc".to_string()), 400),
            (2, Some("99999999999999999999999".to_string()), 400),
            (3, Some(String::new()), 400),
            (4, None, 200),
        ] {
            handle_client_frame(
                &server,
                &registry,
                &conn,
                "w",
                publish(corr, key),
                Channel::Cluster,
            )
            .await;
            assert_eq!(status_of(rx.try_recv().ok()), want, "corr {corr}");
        }
    }

    /// #1943: a peer `PublishMessage` carries the publication's `timeToLive`
    /// / `messageId` into the engine: a buffered message's id published again
    /// is rejected 409 (ALREADY_EXISTS) so the originating gateway can surface
    /// it, while an id-less or TTL-less republish still applies (200).
    #[tokio::test]
    async fn publish_message_threads_buffering_and_rejects_a_duplicate_id_409() {
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, mut rx) = test_connection_with_rx(7, 8);
        let publish = |corr: u64, time_to_live: Option<u64>, message_id: Option<&str>| {
            ClientFrame::PublishMessage {
                synchronous_correlation: false,
                corr,
                name: "m".into(),
                correlation_key: "k".into(),
                variables: None,
                business_id: None,
                only_partitions: None,
                operation_reference: None,
                message_key: None,
                time_to_live,
                message_id: message_id.map(Into::into),
                deadline: None,
            }
        };
        let status_of = |frame: Option<ServerFrame>| match frame {
            Some(ServerFrame::CommandResult { status, .. }) => status,
            other => panic!("expected a CommandResult, got {other:?}"),
        };
        for (corr, ttl, id, want) in [
            (1, Some(60_000), Some("id-1"), 200),
            (2, Some(60_000), Some("id-1"), 409),
            (3, Some(60_000), Some("id-2"), 200),
            (4, None, None, 200),
        ] {
            handle_client_frame(
                &server,
                &registry,
                &conn,
                "w",
                publish(corr, ttl, id),
                Channel::Cluster,
            )
            .await;
            assert_eq!(status_of(rx.try_recv().ok()), want, "corr {corr}");
        }
    }

    #[test]
    fn a_dropped_credit_grant_does_not_inflate_outstanding() {
        // Regression: `send` drops frames when the outbound buffer is full. If the
        // grant is accounted before the (dropped) send, `submission_outstanding`
        // inflates permanently and `topup`'s `window - outstanding` computes 0
        // forever, wedging the producer. grant_submission_credits must account only
        // on a successful enqueue.
        let (conn, _rx) = test_connection_with_rx(1, 1);
        // tx buffer capacity is 1; fill it so the next enqueue fails.
        assert!(
            conn.send(ServerFrame::SubmissionCredits { n: 1 }),
            "buffer has room"
        );
        assert!(
            !conn.grant_submission_credits(8),
            "grant is dropped when the outbound buffer is full"
        );
        assert_eq!(
            conn.submission_outstanding.load(Ordering::Relaxed),
            0,
            "a dropped grant must NOT inflate outstanding"
        );
    }

    #[test]
    fn a_refused_credit_grant_never_exposes_a_transient_credit() {
        // Regression (#2302): the counter was credited before a full-buffer send
        // failed and then rolled back, so a concurrent reader could consume the
        // transient credit and leave a negative balance that a later top-up
        // over-grants. Capacity must be reserved before the counter moves.
        let (conn, _rx) = test_connection_with_rx(1, 1);
        assert!(conn.send(ServerFrame::SubmissionCredits { n: 1 }));
        let stop = AtomicBool::new(false);
        let stolen = std::thread::scope(|s| {
            let reader = s.spawn(|| {
                let mut stolen = 0u32;
                while !stop.load(Ordering::Relaxed) {
                    if consume_submission_credit(&conn.submission_outstanding, true).is_some() {
                        stolen += 1;
                    }
                }
                stolen
            });
            for _ in 0..200_000 {
                assert!(!conn.grant_submission_credits(1));
            }
            stop.store(true, Ordering::Relaxed);
            reader.join().unwrap_or(u32::MAX)
        });
        assert_eq!(stolen, 0, "no create may be admitted on a refused grant");
        assert_eq!(conn.submission_outstanding.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn connection_admission_reserves_slots_atomically_and_releases_on_drop() {
        // Regression (#2302): the cap was a `len() < cap` check before the
        // upgrade with registration later, so concurrent upgrades could all pass.
        let registry = Registry::new();
        let cap = 3;
        let slots: Vec<_> = std::thread::scope(|s| {
            let hs: Vec<_> = (0..16)
                .map(|_| s.spawn(|| registry.try_admit(cap)))
                .collect();
            hs.into_iter()
                .filter_map(|h| h.join().ok().flatten())
                .collect()
        });
        assert_eq!(slots.len(), cap, "exactly `cap` concurrent admissions win");
        assert!(registry.try_admit(cap).is_none(), "full channel refuses");
        drop(slots);
        assert!(
            registry.try_admit(cap).is_some(),
            "dropping slots frees them"
        );
    }

    #[test]
    fn the_handshake_grants_exactly_one_window() {
        // Regression (#2302): the server sent Welcome{window} AND
        // SubmissionCredits{window}; clients adding both held 2x the window the
        // server enforces. The Welcome alone carries the initial grant.
        match welcome_frame(256) {
            ServerFrame::Welcome {
                submission_credits, ..
            } => assert_eq!(submission_credits, 256),
            other => panic!("expected Welcome, got {other:?}"),
        }
    }

    #[test]
    fn a_credit_grant_is_counted_before_the_frame_is_observable() {
        // Regression (#2302): the counter was credited after the send, so a
        // client acting on the frame could race the add and get a spurious 429.
        let (conn, mut rx) = test_connection_with_rx(1, 4);
        assert!(conn.grant_submission_credits(3));
        assert!(matches!(
            rx.try_recv().ok(),
            Some(ServerFrame::SubmissionCredits { n: 3 })
        ));
        assert_eq!(conn.submission_outstanding.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn a_delivered_credit_grant_accounts_outstanding() {
        let (conn, _rx) = test_connection_with_rx(1, 4);
        assert!(
            conn.grant_submission_credits(5),
            "grant enqueues when the buffer has room"
        );
        assert_eq!(
            conn.submission_outstanding.load(Ordering::Relaxed),
            5,
            "a delivered grant accounts exactly n"
        );
    }

    /// Registers `conn` and indexes a `job`-type subscription on it with `credits`
    /// outstanding demand, mirroring what a `Subscribe` frame sets up.
    fn subscribe(registry: &Arc<Registry>, conn: &Arc<Connection>, job: &str, credits: i64) {
        conn.subs.lock().unwrap().insert(
            job.to_string(),
            Arc::new(Subscription {
                worker: format!("w{}", conn.id),
                timeout: 0,
                fetch_variable: None,
                with_lease: false,
                credits: AtomicI64::new(credits),
                caller: None,
                serves_tenant: AtomicBool::new(true),
                assigned: false,
            }),
        );
        registry.register(conn.clone());
        registry.index(job, conn.id);
    }

    #[test]
    fn workers_per_type_excludes_tenant_excluded_subscriptions() {
        // #2620: a worker scoped only to another tenant is never a dispatch
        // target, so it must not mask the zero-worker (starved) condition.
        let registry = Registry::new();
        let job = "tenant-type";
        let scoped = test_connection_with_rx(1, 8).0;
        subscribe(&registry, &scoped, job, 5);
        let excluded = |conn: &Arc<Connection>, serves_tenant: bool| {
            conn.subs.lock().unwrap().insert(
                job.to_string(),
                Arc::new(Subscription {
                    worker: "w".to_string(),
                    timeout: 0,
                    fetch_variable: None,
                    with_lease: false,
                    credits: AtomicI64::new(5),
                    serves_tenant: AtomicBool::new(serves_tenant),
                    assigned: false,
                    caller: None,
                }),
            );
        };
        // Initial subscription scoped away from the default tenant.
        excluded(&scoped, false);
        assert_eq!(registry.workers_per_type().get(job), Some(&0));
        // Scope change back to admitting the default tenant.
        excluded(&scoped, true);
        assert_eq!(registry.workers_per_type().get(job), Some(&1));
        // And scoped away again.
        excluded(&scoped, false);
        assert_eq!(registry.workers_per_type().get(job), Some(&0));
    }

    #[test]
    fn dispatch_plan_never_targets_a_zero_credit_subscriber() {
        // Issue #468: a subscriber that dies mid-flight stops replenishing credits,
        // so its credits drain to zero. The round-robin must PROVABLY never build a
        // dispatch target for a zero-credit subscription — otherwise jobs leased to
        // it stall until the ~15s heartbeat reaper evicts it. Jobs must route only
        // to live, credited workers.
        let registry = Registry::new();
        let job = "demo-work";
        let live = test_connection_with_rx(1, 8).0;
        let dead = test_connection_with_rx(2, 8).0; // killed mid-flight: credits drained
        subscribe(&registry, &live, job, 5);
        subscribe(&registry, &dead, job, 0);

        // Many passes so the round-robin cursor visits both ring positions.
        for _ in 0..6 {
            let plan = registry.dispatch_plan(0);
            let targets = &plan.iter().find(|(t, _)| t == job).expect("job planned").1;
            assert!(
                targets.iter().all(|(c, _)| c.id == live.id),
                "the zero-credit (dead) subscriber must never be a dispatch target"
            );
            assert_eq!(
                targets.len(),
                1,
                "only the live, credited subscriber is served"
            );
        }
    }

    #[test]
    fn dispatch_plan_never_targets_a_closed_connection() {
        // A connection the reaper marked dead but has not yet unindexed must not be
        // selected: the round-robin skips `closed` connections up front.
        let registry = Registry::new();
        let job = "demo-work";
        let live = test_connection_with_rx(1, 8).0;
        let dead = test_connection_with_rx(2, 8).0;
        subscribe(&registry, &live, job, 5);
        subscribe(&registry, &dead, job, 5); // still has credits, but the socket died
        dead.closed.store(true, Ordering::Relaxed);

        for _ in 0..6 {
            let plan = registry.dispatch_plan(0);
            let targets = &plan.iter().find(|(t, _)| t == job).expect("job planned").1;
            assert!(
                targets.iter().all(|(c, _)| c.id == live.id),
                "a closed connection must never be a dispatch target"
            );
        }
    }

    #[test]
    fn governor_width_is_spent_on_live_credited_subscribers_not_a_dead_one() {
        // Under the worker governor (`per_type_cap`), a scarce active-width slot must
        // not be wasted on a dead/zero-credit subscriber sitting in the rotation: the
        // cap should select a LIVE, credited subscriber so a narrow width keeps the
        // drain saturated instead of stalling every time the cursor lands on the dead
        // one. Two live subs (ids 1, 3) straddle a dead one (id 2, no credits).
        let registry = Registry::new();
        let job = "demo-work";
        let a = test_connection_with_rx(1, 8).0;
        let dead = test_connection_with_rx(2, 8).0;
        let b = test_connection_with_rx(3, 8).0;
        subscribe(&registry, &a, job, 5);
        subscribe(&registry, &dead, job, 0);
        subscribe(&registry, &b, job, 5);

        // Width 1: every pass must yield exactly one LIVE target, never the dead one,
        // and over the ring both live subscribers must be reachable (fair rotation).
        let mut seen = std::collections::HashSet::new();
        for _ in 0..9 {
            for (_, targets) in registry.dispatch_plan(1) {
                assert_eq!(targets.len(), 1, "width 1 ⇒ exactly one live target");
                for (conn, _) in targets {
                    assert_ne!(
                        conn.id, dead.id,
                        "the governor width must skip the dead subscriber"
                    );
                    seen.insert(conn.id);
                }
            }
        }
        assert!(
            seen.contains(&a.id) && seen.contains(&b.id),
            "both live subscribers are reachable under rotation: {seen:?}"
        );
    }

    #[test]
    fn registry_accessors_recover_from_poisoned_locks() {
        // Epic #1357: a panic while holding any registry lock (`conns`,
        // `by_type`, `rr`, or a connection's `subs`) poisons it. Every accessor
        // now recovers the inner guard instead of `.expect("registry poisoned")`,
        // so one unlucky panic cannot cascade a crash into dispatch, the
        // worker-count snapshot, the consumer listing, or teardown. The registry
        // and its connections are locally-owned fixtures, so poisoning them here
        // never touches a process-global or a sibling test.
        fn poison_in_thread<F>(f: F)
        where
            F: FnOnce() + Send + 'static,
        {
            assert!(
                std::thread::spawn(f).join().is_err(),
                "the closure must panic while holding the lock to poison it"
            );
        }

        let registry = Registry::new();
        let conn = test_connection(7);
        registry.register(conn.clone());
        registry.index("pay", 7);
        // A credited subscription so the recovered dispatch plan yields a target.
        conn.subs.lock().unwrap().insert(
            "pay".to_string(),
            Arc::new(Subscription {
                worker: "w".to_string(),
                with_lease: false,
                timeout: 0,
                fetch_variable: None,
                credits: AtomicI64::new(5),
                caller: None,
                serves_tenant: AtomicBool::new(true),
                assigned: false,
            }),
        );

        // Poison every lock the accessors touch.
        {
            let r = Arc::clone(&registry);
            poison_in_thread(move || {
                let _g = r.conns.lock().unwrap();
                panic!("poison conns");
            });
        }
        {
            let r = Arc::clone(&registry);
            poison_in_thread(move || {
                let _g = r.by_type.lock().unwrap();
                panic!("poison by_type");
            });
        }
        {
            let r = Arc::clone(&registry);
            poison_in_thread(move || {
                let _g = r.rr.lock().unwrap();
                panic!("poison rr");
            });
        }
        {
            let c = Arc::clone(&conn);
            poison_in_thread(move || {
                let _g = c.subs.lock().unwrap();
                panic!("poison subs");
            });
        }
        assert!(registry.conns.is_poisoned(), "conns is poisoned");
        assert!(registry.by_type.is_poisoned(), "by_type is poisoned");
        assert!(registry.rr.is_poisoned(), "rr is poisoned");
        assert!(conn.subs.is_poisoned(), "subs is poisoned");

        // Every accessor recovers rather than panicking on the poison.
        assert_eq!(
            registry.workers_per_type().get("pay"),
            Some(&1),
            "workers_per_type recovers the poisoned by_type lock"
        );
        assert_eq!(
            registry.all_connections().len(),
            1,
            "all_connections recovers the poisoned conns lock"
        );
        let plan = registry.dispatch_plan(0);
        assert!(
            plan.iter()
                .any(|(jt, targets)| jt == "pay" && !targets.is_empty()),
            "dispatch_plan recovers conns/by_type/rr/subs and still yields a target"
        );
        assert!(
            registry.unregister(7),
            "unregister recovers conns/by_type/rr and still removes the connection"
        );
        assert!(
            registry.all_connections().is_empty(),
            "the connection is gone after the recovered unregister"
        );
    }
}

#[cfg(test)]
mod fair_plan_weighted_tests {
    use super::{fair_plan, fair_plan_weighted};

    /// Executes a weighted plan against a per-source supply, mirroring the
    /// dispatcher loop (each probe takes `min(cap, remaining, supply_left)`).
    fn run(want: usize, hints: &[i64], supply: &[usize], start: usize) -> Vec<usize> {
        let n = supply.len();
        let mut got = vec![0usize; n];
        let mut pushed = 0usize;
        let mut left: Vec<usize> = supply.to_vec();
        for (src, cap) in fair_plan_weighted(want, hints, start) {
            let remaining = want - pushed;
            if remaining == 0 {
                break;
            }
            let ask = cap.min(remaining).min(left[src]);
            got[src] += ask;
            left[src] -= ask;
            pushed += ask;
        }
        got
    }

    #[test]
    fn single_source_takes_everything() {
        assert_eq!(fair_plan_weighted(64, &[10_000], 0), vec![(0, 64)]);
    }

    #[test]
    fn cold_start_falls_back_to_even_split() {
        // All hints 0 (nothing learned yet): identical to the Stage 1 even split,
        // so every source is probed and learns a hint.
        assert_eq!(fair_plan_weighted(64, &[0, 0, 0], 0), fair_plan(64, 3, 0));
    }

    #[test]
    fn balanced_backlog_matches_stage1() {
        // Equal hints ⇒ proportional caps equal ceil(want/n) ⇒ no behaviour change
        // versus Stage 1 on a balanced cluster.
        let w = fair_plan_weighted(64, &[500, 500, 500], 0);
        let s1 = fair_plan(64, 3, 0);
        // Lap-1 caps match (lap-2 soak is identical by construction).
        assert_eq!(&w[..3], &s1[..3]);
    }

    #[test]
    fn skewed_backlog_steers_budget_to_the_deepest() {
        // Source 1 holds the lion's share of the backlog; it should draw the
        // largest cap and thus the most jobs, draining the deepest fastest.
        let hints = [100, 800, 100];
        let got = run(64, &hints, &[10_000, 10_000, 10_000], 0);
        assert_eq!(got.iter().sum::<usize>(), 64);
        assert!(
            got[1] > got[0] && got[1] > got[2],
            "deepest source should be served most: {got:?}"
        );
    }

    #[test]
    fn empty_sources_are_barely_probed_but_not_starved_of_refresh() {
        // Sources 1,2 believed empty; nearly all budget goes to the deep source 0,
        // but the rotation-start source still gets a refresh probe of >= 1.
        let plan = fair_plan_weighted(60, &[600, 0, 0], 0);
        // Start source (0) is deep and first; give a skewed-empty start a refresh.
        let plan2 = fair_plan_weighted(60, &[0, 600, 0], 0);
        let start_cap = plan2
            .iter()
            .find(|(s, _)| *s == 0)
            .map(|(_, c)| *c)
            .unwrap();
        assert!(
            start_cap >= 1,
            "rotation-start source keeps a refresh probe"
        );
        // The deep source still carries the bulk.
        let deep_cap: usize = plan
            .iter()
            .filter(|(s, _)| *s == 0)
            .map(|(_, c)| *c)
            .max()
            .unwrap();
        assert!(deep_cap >= 30, "deep source carries the budget: {plan:?}");
    }

    #[test]
    fn soaks_residual_when_deep_estimate_was_stale() {
        // Hint says source 0 is deep, but it only has 5 jobs now; the uncapped lap 2
        // soaks the rest from the genuinely-available peers so the worker fills.
        let got = run(60, &[1000, 10, 10], &[5, 10_000, 10_000], 0);
        assert_eq!(got.iter().sum::<usize>(), 60);
        assert_eq!(got[0], 5, "drained the shallow-but-believed-deep source");
    }
}

#[cfg(test)]
mod peer_backlog_freshness_tests {
    use std::time::Duration;

    use super::{peer_backlog_cache, read_peer_backlog_within, record_peer_backlog};

    /// A backlog sampled within the freshness window is trusted.
    #[test]
    fn fresh_hint_is_returned() {
        let node = 90_001;
        record_peer_backlog(node, 15_650);
        assert_eq!(
            read_peer_backlog_within(node, Duration::from_secs(3600)),
            Some(15_650),
            "a hint sampled just now is fresh"
        );
    }

    /// A backlog sampled longer ago than the window reads as `None` — the signal
    /// that forces the Stage-2 weighter to re-probe a node whose last sample is
    /// stale (exactly the case for a node that was down and has just rejoined
    /// holding a reclaimed backlog its old reading never saw).
    #[test]
    fn stale_hint_reads_as_none() {
        let node = 90_002;
        record_peer_backlog(node, 15_650);
        // A zero-length window makes any prior sample immediately stale.
        assert_eq!(
            read_peer_backlog_within(node, Duration::ZERO),
            None,
            "a sample older than the window is not trusted"
        );
    }

    /// An unprobed peer also reads as `None` (seeded high for a probe), and a
    /// re-sample refreshes both value and timestamp.
    #[test]
    fn unprobed_reads_none_and_resample_refreshes() {
        let node = 90_003;
        assert_eq!(
            read_peer_backlog_within(node, Duration::from_secs(3600)),
            None,
            "never-probed peer is unknown"
        );
        record_peer_backlog(node, 42);
        assert_eq!(
            read_peer_backlog_within(node, Duration::from_secs(3600)),
            Some(42)
        );
        // A fresh empty sample stops the over-probing once the peer is drained.
        record_peer_backlog(node, 0);
        assert_eq!(
            read_peer_backlog_within(node, Duration::from_secs(3600)),
            Some(0),
            "a drained peer records 0 fresh and is no longer over-probed"
        );
        // housekeeping so the process-global cache doesn't leak across tests.
        peer_backlog_cache().lock().unwrap().remove(&node);
    }

    /// Lock-poison recovery (epic #1357): a panic while holding the
    /// `peer_backlog_cache` mutex poisons it. `record_peer_backlog` /
    /// `read_peer_backlog_within` now recover the inner guard instead of
    /// `.expect(...)`, so one unlucky panic cannot cascade into every Stage-2
    /// weighting decision that samples a peer's backlog.
    ///
    /// Like `REST_POLLS`, `peer_backlog_cache` is a process-global static and
    /// `cargo test --workspace` runs this binary's tests on many threads in ONE
    /// process, where the sibling freshness tests above lock it with `.unwrap()`.
    /// Poisoning it in-process would flake them during the poison window, so the
    /// poison scenario runs in a freshly re-exec'd CHILD process whose poisoned
    /// static dies with it.
    #[test]
    fn peer_backlog_cache_recovers_from_a_poisoned_lock() {
        const CHILD_ENV: &str = "NANO_PEER_BACKLOG_POISON_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            // CHILD: poison the real static, then prove the real accessors recover
            // instead of panicking. Isolated to this process.
            let poisoned = std::panic::catch_unwind(|| {
                let _guard = peer_backlog_cache()
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                panic!("intentionally poison peer_backlog_cache");
            });
            assert!(poisoned.is_err(), "the panicking closure must unwind");
            assert!(
                peer_backlog_cache().is_poisoned(),
                "peer_backlog_cache must now be poisoned"
            );
            // The real assertions: both accessors return instead of panicking.
            record_peer_backlog(91_001, 777);
            assert_eq!(
                read_peer_backlog_within(91_001, Duration::from_secs(3600)),
                Some(777),
                "record/read recover the poisoned peer-backlog lock"
            );
            return;
        }

        // PARENT: re-exec just this test in a child process with the gate set.
        let exe = std::env::current_exe().expect("test binary path");
        let status = std::process::Command::new(exe)
            .args([
                "falcon::peer_backlog_freshness_tests::peer_backlog_cache_recovers_from_a_poisoned_lock",
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, "1")
            .status()
            .expect("spawn peer-backlog poison-recovery child test process");
        assert!(
            status.success(),
            "the isolated child must exercise poison recovery without panicking"
        );
    }
}

#[cfg(test)]
mod migration_target_key_tests {
    use super::parse_migration_target_key;

    /// A well-formed key parses through unchanged.
    #[test]
    fn well_formed_key_parses() {
        assert_eq!(parse_migration_target_key("42"), Ok(42));
    }

    /// A malformed key is classified as 400 INVALID_ARGUMENT (Zeebe parity),
    /// NOT 404 — this is the single source of truth shared by the REST handler
    /// and the intra-cluster `MigrateInstance` frame handler, so neither path can
    /// misreport a malformed key as `NotFound`.
    #[test]
    fn malformed_key_is_400_not_404() {
        let (status, message) = parse_migration_target_key("not-a-key").unwrap_err();
        assert_eq!(status, 400, "malformed target key must be 400, not 404");
        assert_eq!(
            message,
            "Target process definition key 'not-a-key' is not a valid key."
        );
    }
}

/// `docs/falcon.asyncapi.yaml` (a WebSocket protocol can't be modelled
/// by OpenAPI, so it is not code-generated). These tests pin the spec to the
/// `ClientFrame` / `ServerFrame` enums it claims to mirror, so the spec — and
/// the `/asyncapi` docs generated from it — cannot silently drift out of sync.
#[cfg(test)]
mod asyncapi_spec_guard {
    use std::collections::BTreeSet;

    use serde_json::json;

    use super::{ClientFrame, ServerFrame};

    /// The spec, embedded at compile time (repo `docs/`, two levels up from
    /// `server/src/`). If this path breaks, the spec moved and the docs pipeline
    /// (`console/scripts/copy-asyncapi.mjs`) needs the same update.
    const SPEC: &str = include_str!("../../docs/falcon.asyncapi.yaml");

    /// The public client→server frames. The many intra-cluster `ClientFrame`
    /// variants (deploy, raft, forwardCreate, getByKey, …) are deliberately NOT
    /// part of the public protocol and are intentionally absent from the spec.
    const PUBLIC_CLIENT: &[&str] = &[
        "subscribe",
        "jobCredits",
        "createInstance",
        "completeJob",
        "failJob",
        "throwError",
        "awaitInstance",
        "heartbeat",
    ];

    /// The public server→client frames: every `ServerFrame` variant except the
    /// intra-cluster ones in `INTERNAL_SERVER`; the guard below derives both
    /// from the type.
    const PUBLIC_SERVER: &[&str] = &[
        "welcome",
        "job",
        "commandResult",
        "instanceCompleted",
        "submissionCredits",
        "pressure",
        "workerAdvice",
        "heartbeat",
    ];

    /// Server frames sent only on the authenticated `/cluster` channel, never
    /// to a public `/falcon` client, and therefore absent from the spec.
    const INTERNAL_SERVER: &[&str] = &["commandResultSlice"];

    /// Compile-time tripwire: an exhaustive match (no `_` arm) over every
    /// `ServerFrame` variant. Adding a variant breaks the build *here*, forcing
    /// the author to (a) list it in `PUBLIC_SERVER`, (b) add an instance to the
    /// `all` array in `server_frame_type_tags_match_the_spec`, and (c) document
    /// it in `falcon.asyncapi.yaml`. This is the guard that `WorkerAdvice`
    /// originally slipped past when the check was a hand-maintained array alone.
    fn server_frame_is_exhaustively_guarded(f: &ServerFrame) {
        match f {
            ServerFrame::Welcome { .. }
            | ServerFrame::Job { .. }
            | ServerFrame::CommandResult { .. }
            | ServerFrame::InstanceCompleted { .. }
            | ServerFrame::SubmissionCredits { .. }
            | ServerFrame::Pressure { .. }
            | ServerFrame::WorkerAdvice { .. }
            | ServerFrame::Heartbeat => {}
            // Intra-cluster only (#3690): never sent on `/falcon`, so not in
            // the public spec — listed in `INTERNAL_SERVER` instead.
            ServerFrame::CommandResultSlice { .. } => {}
        }
    }

    /// Collect every message discriminator the spec documents, i.e. each
    /// `const: <x>` declared on a `type` property in the schemas section.
    fn documented_discriminators() -> BTreeSet<String> {
        SPEC.lines()
            .filter_map(|l| l.trim().strip_prefix("const:"))
            .map(|c| c.trim().trim_matches('"').to_string())
            .collect()
    }

    #[test]
    fn spec_documents_exactly_the_public_protocol() {
        let documented = documented_discriminators();
        let expected: BTreeSet<String> = PUBLIC_CLIENT
            .iter()
            .chain(PUBLIC_SERVER)
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            documented, expected,
            "falcon.asyncapi.yaml documents a different frame set than the public \
             protocol contract — update the spec (and PUBLIC_CLIENT/PUBLIC_SERVER if the \
             public protocol genuinely changed)."
        );
    }

    #[test]
    fn server_frame_type_tags_match_the_spec() {
        // Construct every ServerFrame variant so the set of `type` tags is derived
        // straight from the enum: add a variant and this fails until it is documented.
        let all = [
            ServerFrame::Welcome {
                submission_credits: 1,
                heartbeat_ms: 1,
            },
            ServerFrame::Job {
                job: serde_json::value::to_raw_value(&json!({})).unwrap(),
                activated_at: None,
            },
            ServerFrame::CommandResult {
                corr: 1,
                status: 200,
                body: None,
            },
            ServerFrame::InstanceCompleted {
                corr: 1,
                process_instance_key: "1".into(),
                process_completed: true,
                variables: json!({}),
            },
            ServerFrame::SubmissionCredits { n: 1 },
            ServerFrame::Pressure {
                level: nano_falcon_protocol::PressureLevel::Green,
                retry_after_ms: None,
            },
            ServerFrame::WorkerAdvice {
                recommended_concurrency: 1,
            },
            ServerFrame::Heartbeat,
            ServerFrame::CommandResultSlice {
                corr: 1,
                seq: 0,
                bytes: String::new(),
                last: true,
            },
        ];
        let tags: BTreeSet<String> = all
            .iter()
            .inspect(|f| server_frame_is_exhaustively_guarded(f))
            .map(|f| {
                serde_json::to_value(f).unwrap()["type"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        let expected: BTreeSet<String> = PUBLIC_SERVER
            .iter()
            .chain(INTERNAL_SERVER)
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            tags, expected,
            "ServerFrame's serialized `type` tags drifted from the documented server frames."
        );
    }

    #[test]
    fn public_client_frames_deserialize_under_their_documented_type() {
        // A minimal valid frame for each documented client `type` must decode into
        // a ClientFrame — proving the discriminator the spec advertises is real.
        let minimal = |t: &str| match t {
            "subscribe" => json!({"type":"subscribe","jobType":"x"}),
            "jobCredits" => json!({"type":"jobCredits","jobType":"x","n":1}),
            "createInstance" => json!({"type":"createInstance","corr":1}),
            "completeJob" => json!({"type":"completeJob","corr":1,"jobKey":"1"}),
            "failJob" => json!({"type":"failJob","corr":1,"jobKey":"1"}),
            "throwError" => json!({"type":"throwError","corr":1,"jobKey":"1","errorCode":"E"}),
            "awaitInstance" => json!({"type":"awaitInstance","corr":1,"processInstanceKey":"1"}),
            "heartbeat" => json!({"type":"heartbeat"}),
            other => panic!("no minimal frame for documented client type {other:?}"),
        };
        for &t in PUBLIC_CLIENT {
            let frame: ClientFrame = serde_json::from_value(minimal(t))
                .unwrap_or_else(|e| panic!("documented client type {t:?} no longer decodes: {e}"));
            let got = serde_json::to_value(&frame).unwrap()["type"]
                .as_str()
                .unwrap()
                .to_string();
            assert_eq!(got, t, "client type {t:?} round-trips to a different tag");
        }
    }

    // ------------------------------------------------------------------
    // Field-level drift guard (#2536): every documented message is compared,
    // field by field, with the JSON Schema DERIVED from the Rust frame types
    // (`nano_falcon_protocol::{client,server}_frame_schema`) — names, types,
    // signedness/format, optionality (required + nullable) and enum values.
    // Adding a field to a public frame fails the build until it is documented.
    // ------------------------------------------------------------------

    use std::collections::BTreeMap;

    use serde_json::Value;

    /// The normalised shape of one field, comparable across the spec's
    /// OpenAPI-flavoured schema and the derived JSON Schema.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Shape {
        /// JSON types without `null`; empty = any value.
        types: BTreeSet<String>,
        nullable: bool,
        format: Option<String>,
        /// `minimum: 0` — the wire value is unsigned.
        unsigned: bool,
        /// Allowed string values (`enum` / `const`), if restricted.
        values: Option<BTreeSet<String>>,
        items: Option<Box<Shape>>,
        /// Value schema of a map (`additionalProperties: <schema>`); `None` =
        /// any value (`true` / absent).
        map_values: Option<Box<Shape>>,
        /// `additionalProperties: false` — the object rejects unknown keys.
        closed_map: bool,
        /// A tagged object union (`#[serde(tag = "…")]`): discriminator value
        /// (`prop=value`) → that variant's fields, compared field by field.
        variants: Option<BTreeMap<String, Message>>,
    }

    fn spec_json() -> Value {
        serde_yaml::from_str(SPEC).expect("falcon.asyncapi.yaml parses")
    }

    fn resolve<'a>(root: &'a Value, reference: &str) -> &'a Value {
        let path = reference.strip_prefix('#').expect("local $ref");
        root.pointer(path)
            .unwrap_or_else(|| panic!("dangling $ref {reference}"))
    }

    fn shape(root: &Value, schema: &Value) -> Shape {
        if let Some(r) = schema.get("$ref").and_then(Value::as_str) {
            let mut s = shape(root, resolve(root, r));
            s.nullable |= schema.get("nullable").and_then(Value::as_bool) == Some(true);
            return s;
        }
        // Derived unions: `Option<T>` renders as `anyOf: [T, null]`, a unit-only
        // enum as `oneOf` of string `const`s, a tagged enum as `oneOf` objects.
        if let Some(members) = schema
            .get("anyOf")
            .or(schema.get("oneOf"))
            .and_then(Value::as_array)
        {
            let nullable = members
                .iter()
                .any(|m| m.get("type").and_then(Value::as_str) == Some("null"));
            let rest: Vec<Shape> = members
                .iter()
                .filter(|m| m.get("type").and_then(Value::as_str) != Some("null"))
                .map(|m| shape(root, m))
                .collect();
            let mut s = match rest.as_slice() {
                [one] => one.clone(),
                many if many.iter().all(|m| m.values.is_some()) => Shape {
                    types: BTreeSet::from(["string".to_string()]),
                    nullable: false,
                    format: None,
                    unsigned: false,
                    values: Some(
                        many.iter()
                            .flat_map(|m| m.values.clone().unwrap_or_default())
                            .collect(),
                    ),
                    items: None,
                    map_values: None,
                    closed_map: false,
                    variants: None,
                },
                // A tagged object union: each variant is compared field by
                // field, keyed by its discriminator value.
                many if many.iter().all(|m| m.types.contains("object")) => Shape {
                    types: BTreeSet::from(["object".to_string()]),
                    nullable: false,
                    format: None,
                    unsigned: false,
                    values: None,
                    items: None,
                    map_values: None,
                    closed_map: false,
                    variants: Some(tagged_variants(root, members)),
                },
                // Any other union (mixed scalar types, scalars mixed with
                // objects, an untagged object union) has no comparison here.
                // Fail closed: silently treating it as "any value" would let
                // its documentation drift unchecked (#2561).
                _ => panic!(
                    "union shape the drift guard cannot compare: {schema}; \
                     teach `shape` this union before using it in a frame"
                ),
            };
            s.nullable |= nullable;
            return s;
        }
        let mut types = BTreeSet::new();
        let mut nullable = schema.get("nullable").and_then(Value::as_bool) == Some(true);
        match schema.get("type") {
            Some(Value::String(t)) => {
                types.insert(t.clone());
            }
            Some(Value::Array(ts)) => {
                for t in ts.iter().filter_map(Value::as_str) {
                    if t == "null" {
                        nullable = true;
                    } else {
                        types.insert(t.to_string());
                    }
                }
            }
            _ => {}
        }
        let values = match (schema.get("enum"), schema.get("const")) {
            (Some(Value::Array(vs)), _) => Some(
                vs.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect(),
            ),
            (_, Some(Value::String(c))) => Some(BTreeSet::from([c.clone()])),
            _ => None,
        };
        if values.is_some() && types.is_empty() {
            types.insert("string".into());
        }
        Shape {
            types,
            nullable,
            format: schema
                .get("format")
                .and_then(Value::as_str)
                .map(str::to_string),
            unsigned: schema.get("minimum").and_then(Value::as_f64) == Some(0.0),
            values,
            items: schema.get("items").map(|i| Box::new(shape(root, i))),
            map_values: schema
                .get("additionalProperties")
                .filter(|a| a.is_object())
                .map(|a| Box::new(shape(root, a))),
            closed_map: schema.get("additionalProperties") == Some(&Value::Bool(false)),
            variants: None,
        }
    }

    /// Discriminator value (`prop=value`) → variant message, for a tagged
    /// object union. The discriminator is the property every variant pins to a
    /// single `const`; a union without one is untagged and fails closed.
    fn tagged_variants(root: &Value, members: &[Value]) -> BTreeMap<String, Message> {
        let msgs: Vec<Message> = members
            .iter()
            .filter(|m| m.get("type").and_then(Value::as_str) != Some("null"))
            .map(|m| message(root, m))
            .collect();
        let tag_of = |m: &Message, prop: &str| {
            m.fields
                .get(prop)
                .and_then(|f| f.values.as_ref())
                .filter(|v| v.len() == 1)
                .and_then(|v| v.iter().next().cloned())
        };
        let prop = msgs
            .first()
            .and_then(|first| {
                first
                    .fields
                    .keys()
                    .find(|p| msgs.iter().all(|m| tag_of(m, p).is_some()))
                    .cloned()
            })
            .unwrap_or_else(|| {
                panic!("object union without a const discriminator (untagged): {members:?}")
            });
        let mut out = BTreeMap::new();
        for m in msgs {
            let key = format!("{prop}={}", tag_of(&m, &prop).unwrap_or_default());
            assert!(
                out.insert(key.clone(), m).is_none(),
                "duplicate union discriminator {key}"
            );
        }
        out
    }

    /// One message's fields and required set.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Message {
        fields: BTreeMap<String, Shape>,
        required: BTreeSet<String>,
        /// `additionalProperties: false` declared (serde ignores unknown fields,
        /// so the spec must not claim the server rejects them).
        closed: bool,
    }

    fn message(root: &Value, schema: &Value) -> Message {
        let schema = match schema.get("$ref").and_then(Value::as_str) {
            Some(r) => resolve(root, r),
            None => schema,
        };
        let fields = schema["properties"]
            .as_object()
            .map(|p| p.iter().map(|(k, v)| (k.clone(), shape(root, v))).collect())
            .unwrap_or_default();
        let required = schema["required"]
            .as_array()
            .map(|r| {
                r.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        Message {
            fields,
            required,
            closed: schema.get("additionalProperties") == Some(&Value::Bool(false)),
        }
    }

    /// `type` tag → derived message, from a frame enum's derived schema.
    fn derived(root: &Value) -> BTreeMap<String, Message> {
        root["oneOf"]
            .as_array()
            .expect("tagged frame enum derives a oneOf")
            .iter()
            .map(|variant| {
                let m = message(root, variant);
                let tag = m.fields["type"]
                    .values
                    .as_ref()
                    .and_then(|v| v.iter().next().cloned())
                    .expect("variant carries a const `type` tag");
                (tag, m)
            })
            .collect()
    }

    /// `type` tag → documented message, for one AsyncAPI operation.
    fn documented(spec: &Value, operation: &str) -> BTreeMap<String, Message> {
        spec["operations"][operation]["messages"]
            .as_array()
            .unwrap_or_else(|| panic!("operation {operation} lists its messages"))
            .iter()
            .map(|m| {
                let channel_msg = resolve(spec, m["$ref"].as_str().expect("message $ref"));
                let component =
                    resolve(spec, channel_msg["$ref"].as_str().expect("component $ref"));
                let msg = message(spec, &component["payload"]);
                let tag = msg.fields["type"]
                    .values
                    .as_ref()
                    .and_then(|v| v.iter().next().cloned())
                    .expect("documented message has a const `type`");
                (tag, msg)
            })
            .collect()
    }

    /// Every field-level difference between the documented and derived message.
    fn diff(tag: &str, doc: &Message, code: &Message, out: &mut Vec<String>) {
        if doc.closed {
            out.push(format!(
                "{tag}: `additionalProperties: false` is wrong — the server ignores unknown fields"
            ));
        }
        for name in code.fields.keys().filter(|k| !doc.fields.contains_key(*k)) {
            out.push(format!(
                "{tag}.{name}: in the Rust frame but not documented"
            ));
        }
        for name in doc.fields.keys().filter(|k| !code.fields.contains_key(*k)) {
            out.push(format!(
                "{tag}.{name}: documented but not in the Rust frame"
            ));
        }
        if doc.required != code.required {
            out.push(format!(
                "{tag}: required {:?} documented, {:?} in the Rust frame",
                doc.required, code.required
            ));
        }
        for (name, c) in &code.fields {
            let Some(d) = doc.fields.get(name) else {
                continue;
            };
            compare(&format!("{tag}.{name}"), d, c, out);
        }
    }

    fn compare(at: &str, d: &Shape, c: &Shape, out: &mut Vec<String>) {
        // A derived "any value" field (opaque JSON, `null` included) accepts
        // every wire value, so the spec must not document a narrower one: any
        // type, format, minimum, enum or items constraint would reject valid
        // payloads.
        if c.types.is_empty() {
            if !d.types.is_empty()
                || d.format.is_some()
                || d.unsigned
                || d.values.is_some()
                || d.items.is_some()
                || d.map_values.is_some()
                || d.closed_map
            {
                out.push(format!(
                    "{at}: documented with constraints {d:?}, but any JSON value is valid in code"
                ));
            }
            return;
        }
        if d.nullable != c.nullable {
            out.push(format!(
                "{at}: nullable {} documented, {} in code",
                d.nullable, c.nullable
            ));
        }
        if d.types != c.types {
            out.push(format!(
                "{at}: type {:?} documented, {:?} in code",
                d.types, c.types
            ));
        }
        if d.format != c.format {
            out.push(format!(
                "{at}: format {:?} documented, {:?} in code",
                d.format, c.format
            ));
        }
        if d.unsigned != c.unsigned {
            out.push(format!(
                "{at}: unsigned (minimum: 0) {} documented, {} in code",
                d.unsigned, c.unsigned
            ));
        }
        if d.values != c.values {
            out.push(format!(
                "{at}: values {:?} documented, {:?} in code",
                d.values, c.values
            ));
        }
        match (&d.items, &c.items) {
            (Some(di), Some(ci)) => compare(&format!("{at}[]"), di, ci, out),
            (None, None) => {}
            _ => out.push(format!(
                "{at}: array items documented differently from code"
            )),
        }
        // Map values (e.g. `variables`): a documented value schema must match
        // the derived one; restricting an open `Map<String, Value>` would
        // reject valid payloads.
        match (&d.map_values, &c.map_values) {
            (Some(dv), Some(cv)) => compare(&format!("{at}{{}}"), dv, cv, out),
            (None, None) => {}
            (Some(dv), None) => {
                // The code accepts any value: compare against an unrestricted
                // shape so every constraint check (minimum, format, enum, …)
                // applies, not only the type set.
                let any = Shape {
                    types: BTreeSet::new(),
                    nullable: true,
                    format: None,
                    unsigned: false,
                    values: None,
                    items: None,
                    map_values: None,
                    closed_map: false,
                    variants: None,
                };
                compare(&format!("{at}{{}}"), dv, &any, out);
            }
            _ => out.push(format!("{at}: map values documented differently from code")),
        }
        // A tagged object union: same variants, each with the same fields.
        match (&d.variants, &c.variants) {
            (Some(dv), Some(cv)) => {
                for k in cv.keys().filter(|k| !dv.contains_key(*k)) {
                    out.push(format!(
                        "{at}: union variant {k} in code but not documented"
                    ));
                }
                for k in dv.keys().filter(|k| !cv.contains_key(*k)) {
                    out.push(format!(
                        "{at}: union variant {k} documented but not in code"
                    ));
                }
                for (k, cm) in cv {
                    if let Some(dm) = dv.get(k) {
                        diff(&format!("{at}<{k}>"), dm, cm, out);
                    }
                }
            }
            (None, None) => {}
            _ => out.push(format!(
                "{at}: documented as {} a tagged union, but code is {}",
                if d.variants.is_some() { "" } else { "not" },
                if c.variants.is_some() { "one" } else { "not" }
            )),
        }
        // A closed object (`additionalProperties: false`) rejects keys the
        // code accepts (or vice versa), so closedness must match too.
        if d.closed_map != c.closed_map {
            out.push(format!(
                "{at}: additionalProperties: false {} documented, {} in code",
                d.closed_map, c.closed_map
            ));
        }
    }

    fn drift(operation: &str, code_root: &Value, public: &[&str]) -> Vec<String> {
        let spec = spec_json();
        let doc = documented(&spec, operation);
        let code = derived(code_root);
        let mut out = Vec::new();
        for &tag in public {
            match (doc.get(tag), code.get(tag)) {
                (Some(d), Some(c)) => diff(tag, d, c, &mut out),
                (None, _) => out.push(format!("{tag}: not documented under {operation}")),
                (_, None) => out.push(format!("{tag}: not a variant of the Rust frame enum")),
            }
        }
        out
    }

    #[test]
    fn client_frames_match_the_derived_schema_field_by_field() {
        let drift = drift(
            "sendCommand",
            &nano_falcon_protocol::client_frame_schema(),
            PUBLIC_CLIENT,
        );
        assert!(
            drift.is_empty(),
            "docs/falcon.asyncapi.yaml drifted from ClientFrame:\n  {}",
            drift.join("\n  ")
        );
    }

    #[test]
    fn server_frames_match_the_derived_schema_field_by_field() {
        let drift = drift(
            "receiveEvent",
            &nano_falcon_protocol::server_frame_schema(),
            PUBLIC_SERVER,
        );
        assert!(
            drift.is_empty(),
            "docs/falcon.asyncapi.yaml drifted from ServerFrame:\n  {}",
            drift.join("\n  ")
        );
    }

    /// A derived "any value" field accepts every JSON value, so documenting a
    /// type, format, minimum, enum or items constraint on it is drift.
    #[test]
    fn constraints_on_an_unrestricted_field_are_drift() {
        let any = Shape {
            types: BTreeSet::new(),
            nullable: true,
            format: None,
            unsigned: false,
            values: None,
            items: None,
            map_values: None,
            closed_map: false,
            variants: None,
        };
        let with = |f: fn(&mut Shape)| {
            let mut d = any.clone();
            f(&mut d);
            d
        };
        let cases = [
            with(|d| {
                d.types.insert("string".into());
            }),
            with(|d| d.format = Some("int64".into())),
            with(|d| d.unsigned = true),
            with(|d| d.values = Some(BTreeSet::from(["A".to_string()]))),
            with(|d| {
                d.items = Some(Box::new(Shape {
                    types: BTreeSet::new(),
                    nullable: false,
                    format: None,
                    unsigned: false,
                    values: None,
                    items: None,
                    map_values: None,
                    closed_map: false,
                    variants: None,
                }))
            }),
            with(|d| {
                d.map_values = Some(Box::new(Shape {
                    types: BTreeSet::from(["string".to_string()]),
                    nullable: false,
                    format: None,
                    unsigned: false,
                    values: None,
                    items: None,
                    map_values: None,
                    closed_map: false,
                    variants: None,
                }))
            }),
        ];
        for d in &cases {
            let mut out = Vec::new();
            compare("f", d, &any, &mut out);
            assert!(!out.is_empty(), "{d:?} on an unrestricted field passed");
        }
        let mut out = Vec::new();
        compare("f", &any, &any, &mut out);
        assert!(out.is_empty(), "{out:?}");
    }

    /// An open variables map (`Map<String, Value>`) must not be documented
    /// with a narrower value schema, and an object's nullability is compared.
    #[test]
    fn map_value_restrictions_and_object_nullability_are_drift() {
        let root = json!({});
        let code = shape(
            &root,
            &json!({"type": ["object", "null"], "additionalProperties": true}),
        );
        let ok = shape(
            &root,
            &json!({"type": "object", "nullable": true, "additionalProperties": true}),
        );
        let mut out = Vec::new();
        compare("v", &ok, &code, &mut out);
        assert!(out.is_empty(), "{out:?}");
        for bad in [
            json!({"type": "object", "nullable": true, "additionalProperties": {"type": "string"}}),
            json!({"type": "object", "additionalProperties": true}),
            // A closed variables schema would reject every non-empty map.
            json!({"type": "object", "nullable": true, "additionalProperties": false}),
            // A typeless but constrained value schema still rejects valid values.
            json!({"type": "object", "nullable": true, "additionalProperties": {"minimum": 0}}),
            json!({"type": "object", "nullable": true, "additionalProperties": {"format": "int64"}}),
            json!({"type": "object", "nullable": true, "additionalProperties": {"enum": ["A"]}}),
        ] {
            let mut out = Vec::new();
            compare("v", &shape(&root, &bad), &code, &mut out);
            assert!(!out.is_empty(), "{bad} passed");
        }
        // A nullable tagged object union keeps its nullability and object type.
        let union = shape(
            &root,
            &json!({"anyOf": [
                {"oneOf": [
                    {"type": "object", "properties": {"k": {"const": "a"}, "a": {"type": "string"}}},
                    {"type": "object", "properties": {"k": {"const": "b"}, "b": {"type": "string"}}}
                ]},
                {"type": "null"}
            ]}),
        );
        assert!(
            union.nullable && union.types.contains("object"),
            "{union:?}"
        );
        let mut out = Vec::new();
        compare(
            "u",
            &shape(&root, &json!({"type": "object"})),
            &union,
            &mut out,
        );
        assert!(
            !out.is_empty(),
            "non-nullable doc of a nullable union passed"
        );
    }

    // ------------------------------------------------------------------
    // Union shapes (#2561): every `anyOf`/`oneOf` the frame types derive must
    // be a shape `shape` compares, and each shape must catch its own drift.
    // ------------------------------------------------------------------

    /// The union shapes `shape` knows how to compare.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum UnionKind {
        /// `Option<T>`: `anyOf: [T, null]`.
        Optional,
        /// A unit-only enum: string `const`s / `enum`s (possibly mixed).
        StringValues,
        /// `#[serde(tag = …)]` enum: objects with a const discriminator.
        TaggedObjects,
    }

    /// Every union in a derived schema, classified (panics on an unknown one).
    fn unions(root: &Value, node: &Value, out: &mut Vec<UnionKind>) {
        match node {
            Value::Object(o) => {
                if let Some(members) = o.get("anyOf").or(o.get("oneOf")).and_then(Value::as_array) {
                    let s = shape(root, node);
                    let non_null = members
                        .iter()
                        .filter(|m| m.get("type").and_then(Value::as_str) != Some("null"))
                        .count();
                    out.push(if s.variants.is_some() {
                        UnionKind::TaggedObjects
                    } else if non_null == 1 {
                        UnionKind::Optional
                    } else {
                        assert!(s.values.is_some(), "unclassified union {node}");
                        UnionKind::StringValues
                    });
                }
                o.values().for_each(|v| unions(root, v, out));
            }
            Value::Array(a) => a.iter().for_each(|v| unions(root, v, out)),
            _ => {}
        }
    }

    #[test]
    fn every_derived_union_shape_is_compared() {
        let mut kinds = Vec::new();
        for root in [
            nano_falcon_protocol::client_frame_schema(),
            nano_falcon_protocol::server_frame_schema(),
        ] {
            unions(&root, &root, &mut kinds);
        }
        let seen: BTreeSet<UnionKind> = kinds.into_iter().collect();
        // Each known shape is really exercised by the frame types, so the
        // drift tests below cover live shapes, not hypothetical ones.
        assert_eq!(
            seen,
            BTreeSet::from([
                UnionKind::Optional,
                UnionKind::StringValues,
                UnionKind::TaggedObjects
            ])
        );
    }

    fn drifts(doc: &Value, code: &Value) -> Vec<String> {
        let root = json!({});
        let mut out = Vec::new();
        compare("f", &shape(&root, doc), &shape(&root, code), &mut out);
        out
    }

    #[test]
    fn optional_union_drift_is_caught() {
        let code = json!({"anyOf": [{"type": "integer", "format": "int64"}, {"type": "null"}]});
        assert!(
            drifts(
                &json!({"type": "integer", "format": "int64", "nullable": true}),
                &code
            )
            .is_empty()
        );
        assert!(
            drifts(
                &json!({"type": ["integer", "null"], "format": "int64"}),
                &code
            )
            .is_empty()
        );
        for bad in [
            json!({"type": "integer", "format": "int64"}),
            json!({"type": "string", "nullable": true}),
            json!({"type": "integer", "format": "int32", "nullable": true}),
        ] {
            assert!(!drifts(&bad, &code).is_empty(), "{bad} passed");
        }
    }

    #[test]
    fn string_value_union_drift_is_caught() {
        // Mixed `enum` + `const` members, as schemars derives for an enum with
        // documented and undocumented unit variants.
        let code = json!({"oneOf": [
            {"type": "string", "enum": ["a", "b"]},
            {"type": "string", "const": "c"}
        ]});
        assert!(drifts(&json!({"type": "string", "enum": ["a", "b", "c"]}), &code).is_empty());
        for bad in [
            json!({"type": "string", "enum": ["a", "b"]}),
            json!({"type": "string", "enum": ["a", "b", "c", "d"]}),
            json!({"type": "string"}),
            json!({"type": "string", "enum": ["a", "b", "c"], "nullable": true}),
        ] {
            assert!(!drifts(&bad, &code).is_empty(), "{bad} passed");
        }
    }

    #[test]
    fn tagged_object_union_drift_is_caught() {
        let code = json!({"oneOf": [
            {"type": "object", "required": ["by", "key"],
             "properties": {"by": {"const": "key"}, "key": {"type": "integer", "minimum": 0}}},
            {"type": "object", "required": ["by", "id"],
             "properties": {"by": {"const": "id"}, "id": {"type": "string"}}}
        ]});
        assert!(drifts(&code, &code).is_empty());
        let bad = [
            // A variant missing.
            json!({"oneOf": [
                {"type": "object", "required": ["by", "key"],
                 "properties": {"by": {"const": "key"}, "key": {"type": "integer", "minimum": 0}}}
            ]}),
            // A variant's field type drifted.
            json!({"oneOf": [
                {"type": "object", "required": ["by", "key"],
                 "properties": {"by": {"const": "key"}, "key": {"type": "integer"}}},
                {"type": "object", "required": ["by", "id"],
                 "properties": {"by": {"const": "id"}, "id": {"type": "string"}}}
            ]}),
            // A variant's required set drifted.
            json!({"oneOf": [
                {"type": "object", "required": ["by"],
                 "properties": {"by": {"const": "key"}, "key": {"type": "integer", "minimum": 0}}},
                {"type": "object", "required": ["by", "id"],
                 "properties": {"by": {"const": "id"}, "id": {"type": "string"}}}
            ]}),
            // Documented as a plain object.
            json!({"type": "object"}),
        ];
        for b in &bad {
            assert!(!drifts(b, &code).is_empty(), "{b} passed");
        }
    }

    #[test]
    #[should_panic(expected = "union shape the drift guard cannot compare")]
    fn mixed_scalar_union_fails_closed() {
        shape(
            &json!({}),
            &json!({"oneOf": [{"type": "string"}, {"type": "integer"}]}),
        );
    }

    #[test]
    #[should_panic(expected = "untagged")]
    fn untagged_object_union_fails_closed() {
        shape(
            &json!({}),
            &json!({"oneOf": [
                {"type": "object", "properties": {"a": {"type": "string"}}},
                {"type": "object", "properties": {"b": {"type": "string"}}}
            ]}),
        );
    }

    /// Hand-written frames for the variants whose required payloads (engine
    /// commands, events) a type placeholder cannot satisfy.
    fn undecodable_fixture(tag: &str) -> Option<Value> {
        let frame = match tag {
            "applyClusterVariable" => json!({
                "type": tag, "corr": 1, "partition": 1,
                "command": {"DeleteProcessInstanceHistory": {"instance_key": 1}}
            }),
            "applyIdentityCommand" => json!({
                "type": tag, "corr": 1, "command": {"DeleteGroup": {"group_id": "g"}}
            }),
            "applyResourceDeletion" => json!({
                "type": tag, "corr": 1, "partition": 1, "resourceKey": 1, "kind": "Process"
            }),
            "forwardInstanceLessCreate" => json!({
                "type": tag, "corr": 1,
                "command": {"EvaluateConditionalStartEvents": {"variables": {}}},
                "forwardId": "f", "recoverOnly": true
            }),
            "installDeployment" => json!({"type": tag, "corr": 1, "events": []}),
            "installDeploymentIntoPartition" => json!({
                "type": tag, "corr": 1, "partition": 1, "version": 1, "events": []
            }),
            "routeSubscription" => json!({
                "type": tag, "corr": 1,
                "event": {"MessageSubscriptionClosing": {
                    "subscription_key": 1, "instance_key": 2, "element_instance_key": 3,
                    "element_id": "e", "message_name": "m", "correlation_key": "k",
                    "delivery_key": 0
                }}
            }),
            "setProcessDefinitionSuspension" => json!({
                "type": tag, "corr": 1, "suspended": false,
                "selection": {"by": "key", "processDefinitionKey": 1}
            }),
            _ => return None,
        };
        Some(frame)
    }

    /// `is_public` (the trust-boundary allowlist) and the documented client
    /// frames are the same set, derived from the enum's own schema.
    #[test]
    fn public_client_allowlist_matches_is_public() {
        let code = derived(&nano_falcon_protocol::client_frame_schema());
        for tag in code.keys() {
            let documented = PUBLIC_CLIENT.contains(&tag.as_str());
            let mut frame = json!({"type": tag});
            // Fill every required field with a placeholder of its type so the
            // frame decodes; `is_public` only looks at the variant.
            for req in &code[tag].required {
                let s = &code[tag].fields[req];
                if req == "type" {
                    continue;
                }
                frame[req] = match s.types.iter().next().map(String::as_str) {
                    Some("integer") => json!(1),
                    Some("boolean") => json!(false),
                    Some("array") => json!([]),
                    Some("object") => json!({}),
                    Some("string") => match &s.values {
                        Some(v) => json!(v.iter().next()),
                        None => json!("1"),
                    },
                    _ => Value::Null,
                };
            }
            // Opaque engine payloads (events, commands) cannot be synthesised
            // from the schema: those variants take a hand-written fixture. Every
            // variant must decode, so none escapes the `is_public` check.
            if let Some(fixture) = undecodable_fixture(tag) {
                frame = fixture;
            }
            let decoded = serde_json::from_value::<ClientFrame>(frame.clone())
                .unwrap_or_else(|e| {
                    panic!("client frame {tag} does not decode from {frame}: {e}; add a fixture to undecodable_fixture")
                });
            assert_eq!(
                decoded.is_public(),
                documented,
                "ClientFrame::is_public and PUBLIC_CLIENT disagree on {tag:?}"
            );
        }
    }

    // ------------------------------------------------------------------
    // Connection-level constants (#2536): each value the spec documents in
    // `x-nano-limits` is pinned to the Rust constant, so a changed default or
    // renamed env var fails here until the spec changes too.
    // ------------------------------------------------------------------

    #[test]
    fn documented_limits_match_the_rust_constants() {
        let spec = spec_json();
        let limits = &spec["channels"]["falcon"]["x-nano-limits"];
        let default = |k: &str| {
            limits[k]["default"]
                .as_u64()
                .unwrap_or_else(|| panic!("x-nano-limits.{k}.default missing"))
        };
        let env = |k: &str| {
            limits[k]["env"]
                .as_str()
                .unwrap_or_else(|| panic!("x-nano-limits.{k}.env missing"))
                .to_string()
        };
        assert_eq!(
            default("submissionWindow"),
            super::DEFAULT_SUBMISSION_WINDOW as u64
        );
        assert_eq!(env("submissionWindow"), super::ENV_SUBMISSION_WINDOW);
        assert_eq!(default("heartbeatMs"), super::HEARTBEAT_MS);
        assert_eq!(default("livenessTimeoutMs"), super::LIVENESS_TIMEOUT_MS);
        assert_eq!(env("livenessTimeoutMs"), super::ENV_LIVENESS_MS);
        assert_eq!(
            default("maxConnections"),
            super::DEFAULT_MAX_CONNECTIONS as u64
        );
        assert_eq!(env("maxConnections"), super::ENV_MAX_CONNECTIONS);
        assert_eq!(
            default("maxSubscriptions"),
            super::DEFAULT_MAX_SUBSCRIPTIONS as u64
        );
        assert_eq!(env("maxSubscriptions"), super::ENV_MAX_SUBSCRIPTIONS);
        assert_eq!(default("maxAwaits"), super::DEFAULT_MAX_AWAITS as u64);
        assert_eq!(env("maxAwaits"), super::ENV_MAX_AWAITS);
        assert_eq!(default("defaultJobLockMs"), super::DEFAULT_JOB_LOCK_MS);
        assert_eq!(env("apiToken"), nano_server_net::remote_auth::API_TOKEN_ENV);
        // The welcome frame really advertises the documented defaults.
        match super::welcome_frame(super::DEFAULT_SUBMISSION_WINDOW) {
            ServerFrame::Welcome {
                submission_credits,
                heartbeat_ms,
            } => {
                assert_eq!(submission_credits as u64, default("submissionWindow"));
                assert_eq!(heartbeat_ms, default("heartbeatMs"));
            }
            other => panic!("welcome_frame built {other:?}"),
        }
        // Every documented limit is pinned above: a new key would otherwise
        // be documented with nothing checking it.
        let keys: BTreeSet<&str> = limits
            .as_object()
            .expect("x-nano-limits is a map")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            BTreeSet::from([
                "submissionWindow",
                "heartbeatMs",
                "livenessTimeoutMs",
                "maxConnections",
                "maxSubscriptions",
                "maxAwaits",
                "defaultJobLockMs",
                "apiToken",
            ]),
            "x-nano-limits keys changed: pin each new one to its Rust constant"
        );
        let stale = stale_limit_prose(&spec);
        assert!(
            stale.is_empty(),
            "stale limit prose:\n  {}",
            stale.join("\n  ")
        );
    }

    /// HTTP statuses and the uncorrelated `corr`, which prose quotes next to
    /// limits but which are not limit values.
    const NON_LIMIT_NUMBERS: &[u64] = &[0, 101, 400, 401, 403, 429, 503];

    /// Limits with no env var, and the prose phrase that names each one.
    const LIMIT_PROSE_NAMES: &[(&str, &str)] = &[
        ("heartbeatMs", "heartbeatMs"),
        ("defaultJobLockMs", "activation lock"),
    ];

    /// Every `description` string in the spec, wherever it sits (info,
    /// servers, message payload fields, ...), so no prose escapes the check.
    /// `x-nano-limits` itself is skipped: it is the source of truth.
    fn collect_descriptions<'a>(node: &'a Value, out: &mut Vec<&'a str>) {
        match node {
            Value::Object(map) => {
                for (k, v) in map {
                    match (k.as_str(), v) {
                        ("x-nano-limits", _) => {}
                        ("description", Value::String(s)) => out.push(s),
                        _ => collect_descriptions(v, out),
                    }
                }
            }
            Value::Array(items) => items.iter().for_each(|v| collect_descriptions(v, out)),
            _ => {}
        }
    }

    /// Drift between the spec's prose and its pinned `x-nano-limits` (#2561).
    /// For each paragraph that names a limit (by env var, or `heartbeatMs`),
    /// its numbers must be exactly the defaults of the limits it names, in the
    /// order it first names them, so each value is tied to its own limit.
    /// Every env var the
    /// spec mentions must be a pinned limit's.
    fn stale_limit_prose(spec: &Value) -> Vec<String> {
        let limits = spec["channels"]["falcon"]["x-nano-limits"]
            .as_object()
            .expect("x-nano-limits is a map");
        let mut out = Vec::new();
        let envs: BTreeSet<&str> = limits.values().filter_map(|l| l["env"].as_str()).collect();
        // Scan the decoded strings, not `spec.to_string()`: serialized JSON
        // escapes a newline as `\\n`, gluing an `n` onto the next word
        // (`nNANOBPMN_...`) so a misspelled env var there escaped the check.
        let mut strings = Vec::new();
        collect_strings(spec, &mut strings);
        for word in strings
            .iter()
            .flat_map(|t| t.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')))
        {
            if (word.starts_with("NANOBPMN_") || word.starts_with("NANOBPM_"))
                && !envs.contains(word)
            {
                out.push(format!(
                    "{word}: mentioned but not a pinned x-nano-limits env"
                ));
            }
        }
        let mut descriptions = Vec::new();
        collect_descriptions(spec, &mut descriptions);
        for para in descriptions.iter().flat_map(|d| d.split("\n\n")) {
            // Each named limit, at the position of its first mention.
            let mut named: Vec<(usize, &String, u64)> = limits
                .iter()
                .filter_map(|(k, l)| {
                    let env_at = l["env"].as_str().and_then(|e| para.find(e));
                    let name_at = LIMIT_PROSE_NAMES
                        .iter()
                        .filter(|(key, _)| key == k)
                        .find_map(|(_, name)| para.find(name));
                    let at = match (env_at, name_at) {
                        (Some(a), Some(b)) => Some(a.min(b)),
                        (a, b) => a.or(b),
                    }?;
                    l["default"].as_u64().map(|d| (at, k, d))
                })
                .collect();
            if named.is_empty() {
                continue;
            }
            named.sort();
            // The paragraph's limit values must be exactly the named limits'
            // defaults, in the order the limits are named: this ties each
            // value to its own limit, so swapped defaults are drift too.
            let numbers: Vec<u64> = para
                .split(|c: char| !c.is_ascii_digit())
                .filter_map(|n| n.parse().ok())
                .filter(|n| !NON_LIMIT_NUMBERS.contains(n))
                .collect();
            let expected: Vec<u64> = named.iter().map(|(_, _, d)| *d).collect();
            if numbers != expected {
                out.push(format!(
                    "paragraph about {:?} quotes {numbers:?}, expected their defaults {expected:?}",
                    named.iter().map(|(_, k, _)| k).collect::<Vec<_>>()
                ));
            }
        }
        out
    }

    /// Every string in the spec, keys and values, decoded (no JSON escapes).
    fn collect_strings<'a>(node: &'a Value, out: &mut Vec<&'a str>) {
        match node {
            Value::Object(map) => {
                for (k, v) in map {
                    out.push(k);
                    collect_strings(v, out);
                }
            }
            Value::Array(items) => items.iter().for_each(|v| collect_strings(v, out)),
            Value::String(s) => out.push(s),
            _ => {}
        }
    }

    /// #3599: an env var right after a newline must still be checked, and
    /// so must one after any other character JSON escapes.
    #[test]
    fn misspelled_env_after_escaped_char_is_caught() {
        let base = spec_json();
        for sep in ["\n", "\t", "\"", "\\"] {
            let mut spec = base.clone();
            let desc = spec["info"]["description"].as_str().unwrap().to_string();
            spec["info"]["description"] = json!(format!("{desc}{sep}NANOBPMN_FALCON_MAX_AWAIT"));
            assert!(
                stale_limit_prose(&spec)
                    .iter()
                    .any(|e| e.starts_with("NANOBPMN_FALCON_MAX_AWAIT:")),
                "misspelling after {sep:?} passed"
            );
        }
    }

    #[test]
    fn stale_limit_prose_is_caught() {
        let mut spec = spec_json();
        assert!(stale_limit_prose(&spec).is_empty());
        let desc = spec["info"]["description"].as_str().unwrap().to_string();
        for (from, to) in [
            ("default 4096", "default 2048"),
            ("At most 256 distinct", "At most 128 distinct"),
            (
                "`NANOBPMN_FALCON_MAX_AWAITS`",
                "`NANOBPMN_FALCON_MAX_AWAIT`",
            ),
            ("45000 ms", "60000 ms"),
        ] {
            assert!(
                desc.contains(from),
                "fixture text {from:?} gone from the spec"
            );
            spec["info"]["description"] = json!(desc.replace(from, to));
            assert!(
                !stale_limit_prose(&spec).is_empty(),
                "{from:?} -> {to:?} passed"
            );
        }
    }

    /// Swapping two limits' defaults keeps every value in the paragraph, so
    /// the check must tie each value to its own limit.
    #[test]
    fn swapped_limit_defaults_are_caught() {
        let base = spec_json();
        let desc = base["info"]["description"].as_str().unwrap().to_string();
        for [(a, a2), (b, b2)] in [
            [
                ("At most 256 distinct", "At most 1024 distinct"),
                ("and 1024 in-flight", "and 256 in-flight"),
            ],
            [
                ("(15000 ms)", "(45000 ms)"),
                ("intervals — 45000 ms", "intervals — 15000 ms"),
            ],
        ] {
            assert!(
                desc.contains(a) && desc.contains(b),
                "fixture {a:?}/{b:?} gone"
            );
            let mut spec = base.clone();
            spec["info"]["description"] = json!(desc.replace(a, a2).replace(b, b2));
            assert!(
                !stale_limit_prose(&spec).is_empty(),
                "swap {a:?}/{b:?} passed"
            );
        }
    }

    #[test]
    fn stale_limit_prose_outside_info_is_caught() {
        let base = spec_json();
        let server = "/servers/local/description";
        let timeout = "/components/schemas/Subscribe/properties/timeout/description";
        for (path, from, to) in [
            (server, "(default 256)", "(default 128)"),
            (timeout, "60000 ms", "30000 ms"),
        ] {
            let mut spec = base.clone();
            let text = spec
                .pointer(path)
                .and_then(Value::as_str)
                .unwrap_or_else(|| panic!("{path} gone from the spec"))
                .to_string();
            assert!(
                text.contains(from),
                "fixture text {from:?} gone from {path}"
            );
            *spec.pointer_mut(path).unwrap() = json!(text.replace(from, to));
            assert!(
                !stale_limit_prose(&spec).is_empty(),
                "{path}: {from:?} -> {to:?} passed"
            );
        }
    }

    #[test]
    fn security_scheme_is_bearer_on_the_falcon_operations() {
        let spec = spec_json();
        let scheme = &spec["components"]["securitySchemes"]["bearerToken"];
        assert_eq!(scheme["type"], "http");
        assert_eq!(scheme["scheme"], "bearer");
        for op in ["sendCommand", "receiveEvent"] {
            let refs: Vec<&str> = spec["operations"][op]["security"]
                .as_array()
                .map(|a| a.iter().filter_map(|r| r["$ref"].as_str()).collect())
                .unwrap_or_default();
            assert_eq!(
                refs,
                ["#/components/securitySchemes/bearerToken"],
                "operation {op} must require exactly the bearer security scheme"
            );
        }
        assert!(
            spec["channels"]["falcon"]["bindings"]["ws"]["query"]["properties"]["worker"]
                .is_object(),
            "the `?worker=` query parameter must be documented as a ws binding"
        );
    }

    // ------------------------------------------------------------------
    // TypeScript client (#2536): `clients/node-stream/src/frames.ts` mirrors
    // the same derived schema — every field name, its optionality, and the
    // values of enum-typed fields.
    // ------------------------------------------------------------------

    const FRAMES_TS: &str = include_str!("../../clients/node-stream/src/frames.ts");

    /// `type` tag → (field → (optional, type text)) for every `export interface`.
    fn ts_frames() -> BTreeMap<String, BTreeMap<String, (bool, String)>> {
        let mut out: BTreeMap<String, BTreeMap<String, (bool, String)>> = BTreeMap::new();
        let mut current: Option<BTreeMap<String, (bool, String)>> = None;
        for line in FRAMES_TS.lines() {
            if line.starts_with("export interface ") {
                current = Some(BTreeMap::new());
                continue;
            }
            if line.starts_with('}') {
                if let Some(fields) = current.take()
                    && let Some((_, ty)) = fields.get("type")
                {
                    let tag = ty.trim_matches(|c| c == '\'' || c == ';').to_string();
                    out.entry(tag).or_default().extend(fields);
                }
                continue;
            }
            // Top-level members are indented exactly two spaces.
            let Some(member) = line.strip_prefix("  ") else {
                continue;
            };
            if member.starts_with([' ', '/', '*']) {
                continue;
            }
            let Some((name, ty)) = member.split_once(':') else {
                continue;
            };
            if let Some(fields) = current.as_mut() {
                let optional = name.ends_with('?');
                fields.insert(
                    name.trim_end_matches('?').trim().to_string(),
                    (optional, ty.trim().trim_end_matches(';').to_string()),
                );
            }
        }
        out
    }

    /// The complete set of string literals a field's TypeScript type admits,
    /// resolving a same-file `export type Alias = ...;`. `None` when the type
    /// is not a pure union of string literals (e.g. `string`), which can never
    /// equal a Rust enum's value set.
    fn ts_literal_set_in(src: &str, ty: &str) -> Option<BTreeSet<String>> {
        let ty = ty.trim();
        // A nullable alias (`Alias | null`) is a valid optional wire type: the
        // `null` arm is absence, not a value, so strip it before resolving.
        let ty = ty.strip_suffix("| null").map_or(ty, str::trim);
        let resolved = src
            .lines()
            .find_map(|l| {
                l.strip_prefix(&format!("export type {ty} = "))
                    .map(|rest| rest.trim_end_matches(';').to_string())
            })
            .unwrap_or_else(|| ty.to_string());
        let mut set = BTreeSet::new();
        for part in resolved.split('|') {
            let lit = part.trim().strip_prefix('\'')?.strip_suffix('\'')?;
            set.insert(lit.to_string());
        }
        Some(set)
    }

    fn ts_literal_set(ty: &str) -> Option<BTreeSet<String>> {
        ts_literal_set_in(FRAMES_TS, ty)
    }

    #[test]
    fn ts_literal_set_rejects_unconstrained_narrowed_and_widened_types() {
        let src =
            "export type Level = 'red' | 'green';\nexport type Wide = 'red' | 'green' | 'blue';\n";
        let want: BTreeSet<String> = ["red", "green"].iter().map(|s| s.to_string()).collect();
        assert_eq!(ts_literal_set_in(src, "Level"), Some(want.clone()));
        assert_eq!(
            ts_literal_set_in(src, "'green' | 'red'"),
            Some(want.clone())
        );
        assert_eq!(ts_literal_set_in(src, "Level | null"), Some(want.clone()));
        assert_eq!(ts_literal_set_in(src, "string"), None);
        assert_eq!(ts_literal_set_in(src, "string | null"), None);
        assert_ne!(ts_literal_set_in(src, "'red'"), Some(want.clone()));
        assert_ne!(ts_literal_set_in(src, "Wide"), Some(want.clone()));
        assert_ne!(
            ts_literal_set_in(src, "'red' | 'green' | 'blue'"),
            Some(want)
        );
    }

    #[test]
    fn typescript_frames_match_the_derived_schema() {
        let ts = ts_frames();
        let mut drift = Vec::new();
        for (root, public) in [
            (nano_falcon_protocol::client_frame_schema(), PUBLIC_CLIENT),
            (nano_falcon_protocol::server_frame_schema(), PUBLIC_SERVER),
        ] {
            let code = derived(&root);
            for &tag in public {
                let c = &code[tag];
                let Some(t) = ts.get(tag) else {
                    drift.push(format!("{tag}: no TypeScript interface"));
                    continue;
                };
                for (name, shape) in &c.fields {
                    let Some((optional, ty)) = t.get(name) else {
                        drift.push(format!("{tag}.{name}: missing from frames.ts"));
                        continue;
                    };
                    let required = c.required.contains(name);
                    if *optional == required {
                        drift.push(format!(
                            "{tag}.{name}: optional={optional} in frames.ts, required={required} in Rust"
                        ));
                    }
                    if name != "type"
                        && let Some(values) = &shape.values
                    {
                        let want: BTreeSet<String> = values.iter().cloned().collect();
                        let got = ts_literal_set(ty);
                        if got.as_ref() != Some(&want) {
                            drift.push(format!(
                                "{tag}.{name}: frames.ts type `{ty}` has literals {got:?}, Rust enum has {want:?}"
                            ));
                        }
                    }
                }
                for name in t.keys().filter(|k| !c.fields.contains_key(*k)) {
                    drift.push(format!(
                        "{tag}.{name}: in frames.ts but not in the Rust frame"
                    ));
                }
            }
        }
        assert!(
            drift.is_empty(),
            "frames.ts drifted from the Rust frames:\n  {}",
            drift.join("\n  ")
        );
    }

    #[test]
    fn forward_create_origin_protocol_round_trips_and_defaults_to_none() {
        // Regression for the create double-count fix: an intra-cluster
        // `ForwardCreate` carries the ORIGINAL client transport so the owner can
        // record the create exactly once under the true protocol. The field must
        // round-trip, and — for wire-compatibility with peers that predate it — a
        // frame WITHOUT `originProtocol` must decode to `None` (the handler then
        // treats a missing value as "rest").
        let with_origin = json!({
            "type": "forwardCreate",
            "corr": 7,
            "processDefinitionId": "demo",
            "originProtocol": "stream",
        });
        match serde_json::from_value::<ClientFrame>(with_origin).expect("decodes") {
            ClientFrame::ForwardCreate {
                origin_protocol, ..
            } => assert_eq!(origin_protocol.as_deref(), Some("stream")),
            other => panic!("expected ForwardCreate, got {other:?}"),
        }

        // Backward-compatible: the field is absent on an older peer's frame.
        let without_origin = json!({
            "type": "forwardCreate",
            "corr": 8,
            "processDefinitionId": "demo",
        });
        match serde_json::from_value::<ClientFrame>(without_origin).expect("decodes") {
            ClientFrame::ForwardCreate {
                origin_protocol, ..
            } => assert_eq!(origin_protocol, None),
            other => panic!("expected ForwardCreate, got {other:?}"),
        }
    }

    #[test]
    fn is_public_accepts_exactly_the_documented_client_protocol() {
        // Every documented public client frame must classify as public (allowed
        // on `/falcon`). Reuses the same minimal fixtures as the spec drift guard
        // so the trust boundary tracks the documented protocol automatically.
        let minimal = |t: &str| match t {
            "subscribe" => json!({"type":"subscribe","jobType":"x"}),
            "jobCredits" => json!({"type":"jobCredits","jobType":"x","n":1}),
            "createInstance" => json!({"type":"createInstance","corr":1}),
            "completeJob" => json!({"type":"completeJob","corr":1,"jobKey":"1"}),
            "failJob" => json!({"type":"failJob","corr":1,"jobKey":"1"}),
            "throwError" => json!({"type":"throwError","corr":1,"jobKey":"1","errorCode":"E"}),
            "awaitInstance" => json!({"type":"awaitInstance","corr":1,"processInstanceKey":"1"}),
            "heartbeat" => json!({"type":"heartbeat"}),
            other => panic!("no minimal frame for documented client type {other:?}"),
        };
        for &t in PUBLIC_CLIENT {
            let frame: ClientFrame = serde_json::from_value(minimal(t)).unwrap();
            assert!(
                frame.is_public(),
                "documented client frame {t:?} must be permitted on the client channel"
            );
        }
    }

    /// #2284: the versioned partition-install frame names the version it
    /// refuses and the one this build speaks, so an operator can tell an
    /// upgrade-boundary mismatch from any other install failure.
    #[test]
    fn install_into_partition_version_error_names_both_versions() {
        let got = super::install_into_partition_version_error(
            7,
            nanobpmn_engine_core::InstallStage::Publish,
            None,
        );
        assert!(got.contains("version 7"), "{got}");
        assert!(
            got.contains(&nano_falcon_protocol::INSTALL_INTO_PARTITION_VERSION.to_string()),
            "{got}"
        );
        // #2387: a staged batch under the unstaged version is refused too.
        let staged = super::install_into_partition_version_error(
            nano_falcon_protocol::INSTALL_INTO_PARTITION_VERSION,
            nanobpmn_engine_core::InstallStage::Begin { unit: 1 },
            None,
        );
        assert!(
            staged
                .contains(&nano_falcon_protocol::INSTALL_INTO_PARTITION_VERSION_STAGED.to_string()),
            "{staged}"
        );
        // #2420: a fragment under the marked version is refused, naming the
        // fragment version it needs.
        let fragment = nanobpmn_engine_core::InstallFragment {
            bytes: "{".to_string(),
            last: false,
            identity: false,
            model_capabilities: Vec::new(),
            revision: false,
        };
        let stage = nanobpmn_engine_core::InstallStage::MarkedContinue { unit: 1, seq: 1 };
        assert_eq!(
            nano_falcon_protocol::install_into_partition_version_for(stage, Some(&fragment)),
            nano_falcon_protocol::INSTALL_INTO_PARTITION_VERSION_FRAGMENT
        );
        let fragmented = super::install_into_partition_version_error(
            nano_falcon_protocol::INSTALL_INTO_PARTITION_VERSION_MARKED,
            stage,
            Some(&fragment),
        );
        assert!(
            fragmented.contains(&format!(
                "speaks {}",
                nano_falcon_protocol::INSTALL_INTO_PARTITION_VERSION_FRAGMENT
            )),
            "{fragmented}"
        );
    }

    #[test]
    fn is_public_rejects_intra_cluster_frames() {
        // A representative spread of intra-cluster control/data-plane frames must
        // NOT classify as public: on `/falcon` these are refused (ADR 0039) so a
        // client cannot reach the cluster control plane. Peers send them on the
        // authenticated `/cluster` channel instead.
        let peer_frames = vec![
            ClientFrame::Promote {
                partition: 0,
                epoch: 1,
                leader_node: 2,
                leader_addr: "http://n2".into(),
            },
            ClientFrame::SetVariables {
                corr: 1,
                scope_key: "1".into(),
                variables: None,
                local: false,
                operation_reference: None,
            },
            ClientFrame::CancelInstance {
                corr: 1,
                instance_key: "1".into(),
                operation_reference: None,
            },
            ClientFrame::Deploy {
                corr: 1,
                resources: vec![],
                tenant_id: None,
            },
            ClientFrame::Raft {
                corr: 1,
                partition: 0,
                rpc: String::new(),
                zip: false,
            },
            ClientFrame::InstallDeploymentIntoPartition {
                corr: 1,
                version: nano_falcon_protocol::INSTALL_INTO_PARTITION_VERSION,
                partition: 1,
                events: vec![],
                stage: Default::default(),
                fragment: None,
            },
        ];
        for frame in &peer_frames {
            assert!(
                !frame.is_public(),
                "intra-cluster frame {frame:?} must be refused on the client channel"
            );
        }
    }
}

#[cfg(test)]
mod limits_tests {
    //! #2302: `/falcon` resource limits — subscription/await/connection caps,
    //! an enforced submission window, and saturating credit arithmetic.
    use super::*;

    fn conn_with(
        limits: FalconLimits,
        awaits: usize,
    ) -> (Arc<Connection>, mpsc::Receiver<ServerFrame>) {
        let (tx, rx) = mpsc::channel::<ServerFrame>(16);
        let conn = Arc::new(Connection {
            id: 1,
            tx,
            subs: Mutex::new(HashMap::new()),
            submission_outstanding: AtomicI64::new(0),
            submission_window: 0,
            create_slots: Arc::new(tokio::sync::Semaphore::new(0)),
            await_slots: Arc::new(tokio::sync::Semaphore::new(awaits)),
            limits,
            closed: AtomicBool::new(false),
            disconnected: tokio::sync::watch::channel(false).0,
            peer_stops: tokio::sync::watch::Sender::new(false),
            wants_redispatch: Arc::new(AtomicBool::new(false)),
            last_seen_ms: AtomicU64::new(0),
            reply_overflow: Arc::new(AtomicUsize::new(0)),
            shutdown: Notify::new(),
        });
        (conn, rx)
    }

    fn limits(max_subscriptions: usize) -> FalconLimits {
        FalconLimits {
            max_connections: 2,
            max_subscriptions,
            max_awaits: 1,
            enforce_submission_window: true,
        }
    }

    fn status(frame: Option<ServerFrame>) -> u16 {
        match frame {
            Some(ServerFrame::CommandResult { status, .. }) => status,
            other => panic!("expected CommandResult, got {other:?}"),
        }
    }

    fn subscribe(job_type: &str) -> ClientFrame {
        ClientFrame::Subscribe {
            job_type: job_type.into(),
            with_lease: false,
            job_credits: 1,
            fetch_variable: None,
            timeout: None,
            worker: None,
            tenant_ids: None,
            tenant_filter: None,
        }
    }

    #[test]
    fn credit_arithmetic_saturates() {
        let c = AtomicI64::new(i64::MAX - 1);
        saturating_credit_add(&c, i64::MAX);
        assert_eq!(c.load(Ordering::Relaxed), i64::MAX);
        let c = AtomicI64::new(i64::MIN + 1);
        assert_eq!(saturating_credit_sub(&c, i64::MAX), i64::MIN + 1);
        assert_eq!(c.load(Ordering::Relaxed), i64::MIN);
    }

    #[test]
    fn admission_kernels() {
        assert!(admit_connection(1, 2));
        assert!(!admit_connection(2, 2));
        assert!(admit_subscription(1, false, 2));
        assert!(!admit_subscription(2, false, 2));
        assert!(admit_subscription(2, true, 2));
        assert!(admit_submission(true, 1));
        assert!(!admit_submission(true, 0));
        assert!(admit_submission(false, -5));
        // A refused create never touches the counter (no transient negative
        // the top-up pass could read and overgrant from).
        let c = AtomicI64::new(0);
        assert_eq!(consume_submission_credit(&c, true), None);
        assert_eq!(c.load(Ordering::Relaxed), 0);
        let c = AtomicI64::new(1);
        assert_eq!(consume_submission_credit(&c, true), Some(1));
        assert_eq!(c.load(Ordering::Relaxed), 0);
        assert_eq!(consume_submission_credit(&c, false), Some(0));
        assert_eq!(c.load(Ordering::Relaxed), -1);
    }

    #[test]
    fn cluster_limits_are_unbounded_and_unenforced() {
        let l = FalconLimits::cluster();
        assert!(!l.enforce_submission_window);
        assert_eq!(l.max_subscriptions, usize::MAX);
    }

    /// A forwarded hard pause waits for a commit and then for the exporter's
    /// acknowledgement (#3448); it must not stall the peer read loop: a frame
    /// sent after it on the same connection is answered while it is pending.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pending_exporting_pause_does_not_block_the_peer_read_loop() {
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, mut rx) = conn_with(limits(0), 1);
        // Hold the partition worker so the pause stays pending (neither
        // committed nor acknowledged by the exporter) until released.
        let (release, hold) = std::sync::mpsc::channel::<()>();
        let only = server.engine.all().first().cloned().expect("partition 0");
        only.spawn_job(move |_journal| {
            let _ = hold.recv();
        });
        let pause = ClientFrame::ExportingPhase {
            corr: 7,
            partition: 0,
            phase: Some(nanobpmn_engine_core::ExportingPhase::Paused),
            revision: 1,
        };
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            handle_client_frame(&server, &registry, &conn, "w", pause, Channel::Client),
        )
        .await
        .expect("the pending pause must not block the read loop");
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            handle_client_frame(
                &server,
                &registry,
                &conn,
                "w",
                subscribe("a"),
                Channel::Client,
            ),
        )
        .await
        .expect("the second frame is handled");
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("a reply arrives");
        assert_eq!(status(first), 429, "the second frame is answered first");
        release.send(()).expect("release the partition worker");
        let paused = tokio::time::timeout(std::time::Duration::from_secs(30), rx.recv())
            .await
            .expect("the pause reply arrives once released");
        match paused {
            Some(ServerFrame::CommandResult { corr, status, .. }) => {
                assert_eq!(corr, 7);
                assert_eq!(status, 200);
            }
            other => panic!("expected the pause CommandResult, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn subscriptions_past_the_cap_are_refused() {
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, mut rx) = conn_with(limits(1), 1);
        handle_client_frame(
            &server,
            &registry,
            &conn,
            "w",
            subscribe("a"),
            Channel::Client,
        )
        .await;
        assert!(rx.try_recv().is_err(), "first subscription admitted");
        // Re-subscribing the same type replaces, so it is admitted.
        handle_client_frame(
            &server,
            &registry,
            &conn,
            "w",
            subscribe("a"),
            Channel::Client,
        )
        .await;
        assert!(rx.try_recv().is_err());
        handle_client_frame(
            &server,
            &registry,
            &conn,
            "w",
            subscribe("b"),
            Channel::Client,
        )
        .await;
        let refused = rx.try_recv().ok();
        if let Some(ServerFrame::CommandResult { body, .. }) = &refused {
            assert_eq!(
                body.as_ref().and_then(|b| b.get("jobType")),
                Some(&Value::String("b".into()))
            );
        }
        assert_eq!(status(refused), 429);
        assert_eq!(conn.subs.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn subscribe_tenant_scope_gates_job_push() {
        // #2620: `tenantIds` / `tenantFilter` on `subscribe` scope the job push.
        // Every Nano job is owned by the default tenant, so a subscription scoped
        // to other tenants must never be a dispatch target (nothing is leased for
        // it), while the default / assigned scopes still are.
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, _rx) = conn_with(limits(8), 1);
        registry.register(conn.clone());
        let scoped = |job: &str, ids: Option<&[&str]>, filter| ClientFrame::Subscribe {
            job_type: job.into(),
            with_lease: false,
            job_credits: 1,
            fetch_variable: None,
            timeout: None,
            worker: None,
            tenant_ids: ids.map(|v| v.iter().map(|s| s.to_string()).collect()),
            tenant_filter: filter,
        };
        use nano_falcon_protocol::TenantFilter;
        let d = nanobpmn_engine_core::DEFAULT_TENANT;
        for frame in [
            scoped("other", Some(&["acme"]), None),
            scoped("default", None, None),
            scoped("listed", Some(&["acme", d]), Some(TenantFilter::Provided)),
            scoped("assigned", Some(&["acme"]), Some(TenantFilter::Assigned)),
        ] {
            handle_client_frame(&server, &registry, &conn, "w", frame, Channel::Client).await;
        }
        let planned: std::collections::BTreeSet<String> = registry
            .dispatch_plan(0)
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        assert_eq!(
            planned,
            ["assigned", "default", "listed"]
                .into_iter()
                .map(String::from)
                .collect(),
            "only subscriptions whose tenant scope admits the engine's tenant are served"
        );
    }

    #[tokio::test]
    async fn assigned_tenant_scope_requires_membership_when_checks_are_enforced() {
        // #2620: with tenant checks enforced, `ASSIGNED` admits the subscriber's
        // resolved tenant memberships only — a principal not assigned to the
        // default tenant must not receive default-tenant jobs.
        use nano_falcon_protocol::TenantFilter;
        use nanobpmn_engine_core::identity::IdentityCommand;
        use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
        let server = ServerImpl::default();
        server
            .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
                authorizations_enabled: false,
                multi_tenancy_checks_enabled: true,
            }))
            .await
            .expect("policy applies");
        let registry = Registry::new();
        let (conn, _rx) = conn_with(limits(8), 1);
        registry.register(conn.clone());
        let assigned = |job: &str| ClientFrame::Subscribe {
            job_type: job.into(),
            with_lease: false,
            job_credits: 1,
            fetch_variable: None,
            timeout: None,
            worker: None,
            tenant_ids: None,
            tenant_filter: Some(TenantFilter::Assigned),
        };
        nano_server_storage::caller_scope::scope(
            Some(nanobpmn_engine_core::CallerClaims::user("alice")),
            handle_client_frame(
                &server,
                &registry,
                &conn,
                "w",
                assigned("alice"),
                Channel::Client,
            ),
        )
        .await;
        // No principal: tenant checks do not apply, so the default tenant stands.
        handle_client_frame(
            &server,
            &registry,
            &conn,
            "w",
            assigned("nobody"),
            Channel::Client,
        )
        .await;
        let planned: std::collections::BTreeSet<String> = registry
            .dispatch_plan(0)
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        assert_eq!(
            planned,
            std::iter::once("nobody".to_string()).collect(),
            "an ASSIGNED subscriber without default-tenant membership is never served"
        );
    }

    #[tokio::test]
    async fn assigned_tenant_scope_follows_membership_changes_while_connected() {
        // #2620: `ASSIGNED` eligibility is re-evaluated before each dispatch
        // pass, so granting default-tenant membership to an excluded subscriber
        // serves it, and revoking it stops dispatch — without a resubscribe. Driven
        // through `dispatch_jobs` itself (no manual refresh), so the test fails
        // if the dispatcher stops refreshing ASSIGNED scopes.
        use nano_falcon_protocol::TenantFilter;
        use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
        use nanobpmn_engine_core::identity::{
            EntityType, IdentityCommand, IdentityInitialization, Membership, MembershipTarget,
        };
        let server = ServerImpl::default();
        for cmd in [
            IdentityCommand::Initialize(IdentityInitialization::default()),
            IdentityCommand::CreateUser {
                username: "alice".into(),
                name: "Alice".into(),
                email: "alice@example.com".into(),
                password_hash: String::new(),
            },
            IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
                authorizations_enabled: false,
                multi_tenancy_checks_enabled: true,
            }),
        ] {
            server
                .apply_identity_command(cmd)
                .await
                .expect("identity applies");
        }
        let registry = Registry::new();
        let (conn, _rx) = conn_with(limits(8), 1);
        registry.register(conn.clone());
        nano_server_storage::caller_scope::scope(
            Some(nanobpmn_engine_core::CallerClaims::user("alice")),
            handle_client_frame(
                &server,
                &registry,
                &conn,
                "w",
                ClientFrame::Subscribe {
                    job_type: "alice".into(),
                    with_lease: false,
                    job_credits: 1,
                    fetch_variable: None,
                    timeout: None,
                    worker: None,
                    tenant_ids: None,
                    tenant_filter: Some(TenantFilter::Assigned),
                },
                Channel::Client,
            ),
        )
        .await;
        let planned = |registry: &Registry| registry.dispatch_plan(0).len();
        dispatch_jobs(&server, &registry).await;
        assert_eq!(planned(&registry), 0, "not a default-tenant member yet");
        let membership = Membership {
            target: MembershipTarget::Tenant,
            target_id: nanobpmn_engine_core::DEFAULT_TENANT.into(),
            entity_type: EntityType::User,
            entity_id: "alice".into(),
        };
        server
            .apply_identity_command(IdentityCommand::AddMember(membership.clone()))
            .await
            .expect("grant applies");
        dispatch_jobs(&server, &registry).await;
        assert_eq!(planned(&registry), 1, "a grant while connected serves it");
        assert_eq!(registry.workers_per_type().get("alice"), Some(&1));
        server
            .apply_identity_command(IdentityCommand::RemoveMember(membership))
            .await
            .expect("revoke applies");
        dispatch_jobs(&server, &registry).await;
        assert_eq!(
            planned(&registry),
            0,
            "a revoke while connected stops dispatch"
        );
        assert_eq!(registry.workers_per_type().get("alice"), Some(&0));
    }

    #[tokio::test]
    async fn job_credits_saturate_instead_of_wrapping() {
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, _rx) = conn_with(limits(4), 1);
        handle_client_frame(
            &server,
            &registry,
            &conn,
            "w",
            subscribe("a"),
            Channel::Client,
        )
        .await;
        for _ in 0..2 {
            handle_client_frame(
                &server,
                &registry,
                &conn,
                "w",
                ClientFrame::JobCredits {
                    job_type: "a".into(),
                    n: i64::MAX,
                },
                Channel::Client,
            )
            .await;
        }
        let credits = conn.subs.lock().unwrap()["a"]
            .credits
            .load(Ordering::Relaxed);
        assert_eq!(credits, i64::MAX);
    }

    #[tokio::test]
    async fn a_create_without_a_held_credit_is_refused() {
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, mut rx) = conn_with(limits(4), 1);
        handle_client_frame(
            &server,
            &registry,
            &conn,
            "w",
            ClientFrame::CreateInstance {
                corr: 9,
                process_definition_id: Some("nope".into()),
                process_definition_key: None,
                variables: None,
                await_completion: None,
                fetch_variables: None,
                request_timeout: None,
                rest: Default::default(),
            },
            Channel::Client,
        )
        .await;
        assert_eq!(status(rx.try_recv().ok()), 429);
        assert_eq!(
            conn.submission_outstanding.load(Ordering::Relaxed),
            0,
            "refusal does not consume"
        );
    }

    #[tokio::test]
    async fn forbidden_creates_hand_their_credit_back() {
        // One-credit window: every denied create must replenish the credit,
        // or the next create hangs instead of getting its 403.
        let server = ServerImpl::default();
        let (conn, mut rx) = conn_with(limits(4), 1);
        conn.submission_outstanding.store(1, Ordering::Relaxed);
        let create = ClientFrame::CreateInstance {
            corr: 7,
            process_definition_id: Some("p".into()),
            process_definition_key: None,
            variables: None,
            await_completion: None,
            fetch_variables: None,
            request_timeout: None,
            rest: Default::default(),
        };
        for _ in 0..3 {
            refuse_forbidden_frame(&server, &conn, &create);
            assert!(matches!(
                rx.try_recv().ok(),
                Some(ServerFrame::SubmissionCredits { n: 1 })
            ));
            assert_eq!(status(rx.try_recv().ok()), 403);
            assert_eq!(conn.submission_outstanding.load(Ordering::Relaxed), 1);
        }
        // A non-create frame spends no credit, so none is handed back.
        refuse_forbidden_frame(&server, &conn, &ClientFrame::Heartbeat);
        assert!(!matches!(
            rx.try_recv().ok(),
            Some(ServerFrame::SubmissionCredits { .. })
        ));
        assert_eq!(conn.submission_outstanding.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn awaits_past_the_cap_are_refused() {
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, mut rx) = conn_with(limits(4), 0);
        handle_client_frame(
            &server,
            &registry,
            &conn,
            "w",
            ClientFrame::AwaitInstance {
                corr: 3,
                process_instance_key: "123".into(),
                fetch_variables: None,
                request_timeout: None,
            },
            Channel::Client,
        )
        .await;
        assert_eq!(status(rx.try_recv().ok()), 429);
    }

    #[tokio::test]
    async fn an_awaiting_create_at_the_await_cap_is_refused_once_before_creating() {
        // Review on #2379: the cap was checked after the 200, so the client got
        // a second (ignored) result and its await hung. Now exactly one 429.
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, mut rx) = conn_with(limits(4), 0);
        conn.submission_outstanding.store(1, Ordering::Relaxed);
        handle_client_frame(
            &server,
            &registry,
            &conn,
            "w",
            ClientFrame::CreateInstance {
                corr: 5,
                process_definition_id: Some("nope".into()),
                process_definition_key: None,
                variables: None,
                await_completion: Some(true),
                fetch_variables: None,
                request_timeout: None,
                rest: Default::default(),
            },
            Channel::Client,
        )
        .await;
        match rx.try_recv().ok() {
            Some(ServerFrame::CommandResult {
                corr: 5,
                status: 429,
                body: Some(Value::String(msg)),
            }) => assert!(msg.contains("await"), "{msg}"),
            other => panic!("expected one await-cap 429, got {other:?}"),
        }
        assert!(
            !matches!(rx.try_recv().ok(), Some(ServerFrame::CommandResult { .. })),
            "no second result for the same corr"
        );
    }

    #[tokio::test]
    async fn disconnect_cancels_connection_owned_waits() {
        // Review on #2379: detached waits outlived their connection, so
        // connect/await/disconnect cycles accumulated tasks without bound.
        let server = ServerImpl::default();
        let registry = Registry::new();
        for _ in 0..3 {
            let (conn, _rx) = conn_with(limits(4), 1);
            registry.register(conn.clone());
            handle_client_frame(
                &server,
                &registry,
                &conn,
                "w",
                ClientFrame::AwaitInstance {
                    corr: 1,
                    process_instance_key: "123".into(),
                    fetch_variables: None,
                    request_timeout: Some(600_000),
                },
                Channel::Client,
            )
            .await;
            assert_eq!(conn.await_slots.available_permits(), 0, "wait in flight");
            assert!(registry.unregister(conn.id));
            tokio::time::timeout(Duration::from_secs(5), async {
                while conn.await_slots.available_permits() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("disconnect must cancel the wait and free its permit");
        }
    }

    /// Deploys `start -> service_task(fail-vars) -> end`, starts one instance
    /// and activates its job; returns `(instance_key, job_key)`.
    async fn failing_job_instance(server: &ServerImpl) -> (u64, String) {
        let proc = nanobpmn_engine_core::ProcessBuilder::new("fail-vars")
            .start_event("s")
            .service_task("work", "fail-vars")
            .end_event("e")
            .connect("s", "work")
            .connect("work", "e")
            .build()
            .expect("valid process");
        let mut names = HashMap::new();
        names.insert("fail-vars".to_string(), "fail-vars.bpmn".to_string());
        server
            .deploy_resources_locally(vec![proc], &names, Vec::new(), &HashMap::new(), "<default>")
            .await
            .expect("deploy succeeds");
        let (instance_key, _) = server
            .create_for_stream(Some("fail-vars".into()), None, Default::default())
            .await
            .expect("create the instance");
        let mut jobs = Vec::new();
        for _ in 0..200 {
            jobs = server
                .activate_for_stream_with_lease("fail-vars", "w", 1, 60_000, None, false)
                .await;
            if !jobs.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let job = jobs.first().expect("the fail-vars job is activatable");
        (instance_key, job.job_key.0.clone())
    }

    /// The instance's variables as `(scope relative to instance, name, value)`.
    async fn variables_after_fail(
        server: &ServerImpl,
        instance_key: u64,
    ) -> Vec<(bool, String, String)> {
        for _ in 0..200 {
            let mut vars: Vec<_> = server
                .store
                .instance_variables(instance_key)
                .into_iter()
                .map(|v| (v.scope_key == instance_key, v.name, v.value))
                .collect();
            if !vars.is_empty() {
                vars.sort();
                return vars;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        Vec::new()
    }

    /// #2614: `failJob` over FALCON carries `variables` exactly like REST
    /// `failJob` (`JobFailRequest.variables`): the same failure with the same
    /// variables leaves the instance with the same variables on both surfaces.
    #[tokio::test]
    async fn falcon_fail_job_variables_match_rest_fail_job() {
        let variables = serde_json::json!({ "attempt": 3, "reason": "upstream down" });

        let rest = ServerImpl::default();
        let (rest_instance, rest_job) = failing_job_instance(&rest).await;
        let body: Option<crate::models::JobFailRequest> = Some(
            serde_json::from_value(serde_json::json!({
                "retries": 1,
                "errorMessage": "boom",
                "variables": variables,
            }))
            .expect("valid JobFailRequest"),
        );
        let path = crate::models::FailJobPathParams { job_key: rest_job };
        assert!(matches!(
            rest.fail_job_impl(&path, &body).await,
            Ok(crate::apis::job::FailJobResponse::Status204_TheJobIsFailed)
        ));
        let rest_vars = variables_after_fail(&rest, rest_instance).await;

        let falcon = ServerImpl::default();
        let (falcon_instance, falcon_job) = failing_job_instance(&falcon).await;
        let registry = Registry::new();
        let (conn, mut rx) = conn_with(limits(4), 1);
        let frame: ClientFrame = serde_json::from_value(serde_json::json!({
            "type": "failJob",
            "corr": 9,
            "jobKey": falcon_job,
            "retries": 1,
            "errorMessage": "boom",
            "variables": variables,
        }))
        .expect("failJob frame with variables decodes");
        handle_client_frame(&falcon, &registry, &conn, "w", frame, Channel::Client).await;
        let reply = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
            .await
            .expect("a failJob reply");
        assert_eq!(status(reply), 200);
        let falcon_vars = variables_after_fail(&falcon, falcon_instance).await;

        assert!(
            rest_vars
                .iter()
                .any(|(_, name, value)| name == "attempt" && value == "3"),
            "REST failJob sets its variables: {rest_vars:?}"
        );
        assert_eq!(falcon_vars, rest_vars, "FALCON failJob variables == REST");
    }
}

#[cfg(test)]
mod reject_frame_tests {
    use nano_falcon_protocol::ReadKind;

    use super::*;

    /// A denied REST-backed create keeps its 403 over Falcon (#2828); a
    /// genuine internal error stays 500.
    #[test]
    fn rest_create_problem_keeps_forbidden() {
        let p = |status: u16, title: &str| crate::models::ProblemDetail {
            r_type: "about:blank".into(),
            title: title.into(),
            status,
            detail: "d".into(),
            instance: String::new(),
        };
        assert_eq!(rest_create_problem(500, p(403, "FORBIDDEN")).0, 403);
        assert_eq!(rest_create_problem(500, p(500, "INTERNAL")).0, 500);
        assert_eq!(rest_create_problem(400, p(400, "INVALID_ARGUMENT")).0, 400);
    }

    /// The leader-forward fallback and the local REST create share
    /// `stream_create_outcome`, so a FORBIDDEN problem on the 500 variant
    /// is 403 on both (the fallback used to hard-code 500).
    #[test]
    fn stream_create_outcome_keeps_forbidden_on_the_500_variant() {
        use crate::apis::process_instance::CreateProcessInstanceResponse as Resp;
        let p = |status: u16, title: &str| crate::models::ProblemDetail {
            r_type: "about:blank".into(),
            title: title.into(),
            status,
            detail: "d".into(),
            instance: String::new(),
        };
        let forbidden =
            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p(403, "FORBIDDEN"));
        assert_eq!(
            stream_create_outcome(forbidden),
            Err((403, "d".to_string()))
        );
        let internal =
            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p(500, "INTERNAL"));
        assert_eq!(stream_create_outcome(internal), Err((500, "d".to_string())));
    }

    /// A denied, correlated frame keeps its correlation id on the 403; only an
    /// uncorrelated frame gets `0`.
    #[test]
    fn denial_preserves_the_correlation_id() {
        let frame = ClientFrame::GetByKey {
            corr: 42,
            kind: ReadKind::Incident,
            key: 7,
        };
        match reject_frame(&frame, "forbidden") {
            ServerFrame::CommandResult { corr, status, .. } => {
                assert_eq!((corr, status), (42, 403));
            }
            other => panic!("unexpected frame {other:?}"),
        }
        match reject_frame(&ClientFrame::Heartbeat, "forbidden") {
            ServerFrame::CommandResult { corr, .. } => assert_eq!(corr, 0),
            other => panic!("unexpected frame {other:?}"),
        }
    }

    /// #4092: a strict-mode hold is a retryable `503`, a denial a `403`; both
    /// keep the correlation id.
    #[test]
    fn refusals_carry_their_own_status() {
        let frame = ClientFrame::GetByKey {
            corr: 9,
            kind: ReadKind::Incident,
            key: 7,
        };
        for (refusal, want) in [
            (Refusal::Forbidden, 403),
            (Refusal::EnforcementPending, 503),
        ] {
            match refusal.frame(&frame) {
                ServerFrame::CommandResult { corr, status, body } => {
                    assert_eq!((corr, status), (9, want));
                    assert_eq!(body, Some(Value::String(refusal.reason().to_string())));
                }
                other => panic!("unexpected frame {other:?}"),
            }
        }
    }
}

#[cfg(test)]
#[path = "falcon_undelivered_tests.rs"]
pub(crate) mod undelivered_tests;

/// #2800: a subscription's job activations run on the global dispatcher,
/// outside the `Subscribe` frame's caller scope, so they must carry the
/// caller the subscription was admitted under.
#[cfg(test)]
mod subscription_caller_tests {
    use nano_server_storage::caller_scope;
    use nanobpm_gateway_rest::models;
    use nanobpmn_engine_core::{CallerClaims, Event};

    use super::*;
    use crate::Journal;

    const SERVICE_TASK_BPMN: &str = r#"
  <bpmn:definitions
      xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
      xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"
      xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI"
      xmlns:dc="http://www.omg.org/spec/DD/20100524/DC"
      xmlns:di="http://www.omg.org/spec/DD/20100524/DI">
    <bpmn:process id="sub-caller">
      <bpmn:startEvent id="s" />
      <bpmn:serviceTask id="t">
        <bpmn:extensionElements><zeebe:taskDefinition type="sub-caller-work" /></bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:endEvent id="e" />
      <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="t" />
      <bpmn:sequenceFlow id="f1" sourceRef="t" targetRef="e" />
    </bpmn:process>
    <bpmndi:BPMNDiagram id="d">
      <bpmndi:BPMNPlane id="p" bpmnElement="sub-caller">
        <bpmndi:BPMNShape id="s_di" bpmnElement="s"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
        <bpmndi:BPMNShape id="t_di" bpmnElement="t"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
        <bpmndi:BPMNShape id="e_di" bpmnElement="e"><dc:Bounds x="350" y="100" width="36" height="36" /></bpmndi:BPMNShape>
        <bpmndi:BPMNEdge id="f0_di" bpmnElement="f0"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
        <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="290" y="118" /><di:waypoint x="350" y="118" /></bpmndi:BPMNEdge>
      </bpmndi:BPMNPlane>
    </bpmndi:BPMNDiagram>
  </bpmn:definitions>"#;

    #[tokio::test]
    async fn subscription_driven_activation_journals_the_subscribers_caller() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("p1.journal");
        let journal = Journal::open(&path).expect("journal");
        let server =
            crate::build_server_in_memory(vec![journal], crate::cluster::Topology::single(1));
        server
            .deploy_centralized(
                vec![("sub-caller.bpmn".into(), SERVICE_TASK_BPMN.into())],
                "<default>".into(),
            )
            .await
            .expect("deploy");
        let body =
            models::ProcessInstanceCreationInstruction::ProcessInstanceCreationInstructionById(
                models::ProcessInstanceCreationInstructionById::new("sub-caller".to_string()),
            );
        let _created = server
            .create_process_instance_impl(&body)
            .await
            .expect("create");

        let registry = Registry::new();
        let (conn, mut rx) = test_connection(9);
        registry.register(conn.clone());
        let alice = CallerClaims::user("alice");
        // The frame is handled in the caller's scope, as the reader loop does.
        caller_scope::scope(
            Some(alice.clone()),
            handle_client_frame(
                &server,
                &registry,
                &conn,
                "w",
                ClientFrame::Subscribe {
                    job_type: "sub-caller-work".into(),
                    // A leased activation is durable (journaled).
                    with_lease: true,
                    job_credits: 1,
                    fetch_variable: None,
                    timeout: None,
                    worker: None,
                    tenant_ids: None,
                    tenant_filter: None,
                },
                Channel::Client,
            ),
        )
        .await;
        // The dispatcher runs later, in no caller scope.
        let mut delivered = false;
        for _ in 0..200 {
            dispatch_jobs(&server, &registry).await;
            if matches!(rx.try_recv(), Ok(ServerFrame::Job { .. })) {
                delivered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(delivered, "the job is pushed to the subscriber");

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let callers = loop {
            let events = Journal::read_events(&path).expect("read journal");
            let callers: Vec<CallerClaims> = events
                .iter()
                .filter_map(|e| match e {
                    Event::CallerAttributed { caller, .. } => Some(caller.clone()),
                    _ => None,
                })
                .collect();
            if !callers.is_empty() || std::time::Instant::now() > deadline {
                break callers;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(callers, vec![alice], "the activation is attributed");
    }

    /// The `ProcessInstanceCreated` events in the journal at `path`, with the
    /// per-instance key and start instant zeroed so two creates compare.
    fn created_events(path: &std::path::Path) -> Vec<Event> {
        Journal::read_events(path)
            .expect("read journal")
            .into_iter()
            .filter_map(|e| match e {
                Event::ProcessInstanceCreated { .. } => Some(e),
                _ => None,
            })
            .map(|mut e| {
                if let Event::ProcessInstanceCreated {
                    instance_key,
                    created_at,
                    ..
                } = &mut e
                {
                    *instance_key = 0;
                    *created_at = 0;
                }
                e
            })
            .collect()
    }

    /// #3155: an inline create (here non-Raft, carrying REST-only fields)
    /// returns early from the frame dispatch; its processing time must still
    /// land in `nanobpm_stream_frame_processing_seconds`.
    #[tokio::test]
    async fn inline_create_records_frame_processing_time() {
        let server = ServerImpl::default();
        let registry = Registry::new();
        let (conn, mut rx) = test_connection(9);
        conn.submission_outstanding.store(16, Ordering::Relaxed);
        let frame = ClientFrame::CreateInstance {
            corr: 1,
            process_definition_id: Some("missing".into()),
            process_definition_key: None,
            variables: None,
            await_completion: None,
            fetch_variables: None,
            request_timeout: None,
            rest: CreateInstanceRestFields {
                business_id: Some(serde_json::json!("order-1")),
                ..Default::default()
            },
        };
        let recorded = std::cell::Cell::new(0u32);
        handle_client_frame_timed(
            &server,
            &registry,
            &conn,
            "w",
            frame,
            Channel::Client,
            |_| recorded.set(recorded.get() + 1),
        )
        .await;
        assert!(matches!(
            rx.try_recv(),
            Ok(ServerFrame::CommandResult { corr: 1, .. })
        ));
        assert_eq!(
            recorded.get(),
            1,
            "inline create must record frame processing time exactly once"
        );
    }

    /// #2619: a `createInstance` frame carrying the REST-only create fields
    /// applies them exactly as REST `createProcessInstance` does — same
    /// created event (business id, tags, pinned version) and the same
    /// rejections — instead of silently dropping them.
    #[tokio::test]
    async fn create_instance_frame_applies_rest_fields_like_rest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("p1.journal");
        let journal = Journal::open(&path).expect("journal");
        let server =
            crate::build_server_in_memory(vec![journal], crate::cluster::Topology::single(1));
        server
            .deploy_centralized(
                vec![("sub-caller.bpmn".into(), SERVICE_TASK_BPMN.into())],
                "<default>".into(),
            )
            .await
            .expect("deploy");
        let registry = Registry::new();
        let (conn, mut rx) = test_connection(9);
        conn.submission_outstanding.store(16, Ordering::Relaxed);
        let rest = CreateInstanceRestFields {
            business_id: Some(serde_json::json!("order-42")),
            operation_reference: Some(serde_json::json!(7)),
            process_definition_version: Some(serde_json::json!(1)),
            tags: Some(serde_json::json!(["team:alpha"])),
            ..Default::default()
        };
        let frame = |corr: u64, rest: CreateInstanceRestFields| ClientFrame::CreateInstance {
            corr,
            process_definition_id: Some("sub-caller".into()),
            process_definition_key: None,
            variables: None,
            await_completion: None,
            fetch_variables: None,
            request_timeout: None,
            rest,
        };
        let mut send = async |f: ClientFrame| {
            handle_client_frame(&server, &registry, &conn, "w", f, Channel::Client).await;
            loop {
                match rx.recv().await {
                    Some(ServerFrame::CommandResult { status, body, .. }) => {
                        break (status, body);
                    }
                    Some(_) => continue,
                    None => panic!("connection closed"),
                }
            }
        };

        // Applied: the FALCON create journals the same instance as REST, and is
        // counted as `stream` traffic, not REST (#2619).
        let stream_creates = || {
            crate::metrics::gather()
                .lines()
                .find_map(|l| l.strip_prefix("nanobpm_creates_total{protocol=\"stream\"} "))
                .and_then(|v| v.trim().parse::<f64>().ok())
                .unwrap_or(0.0)
        };
        let before = stream_creates();
        let frames_before = crate::metrics::stream_frame_processing_count();
        let (status, body) = send(frame(1, rest.clone())).await;
        assert_eq!(status, 200, "{body:?}");
        assert!(stream_creates() > before, "FALCON create counted as stream");
        // The REST-field create returns early from `handle_client_frame`; its
        // processing time must still be recorded (#3115).
        assert!(
            crate::metrics::stream_frame_processing_count() > frames_before,
            "REST-field create early return records frame processing time"
        );
        let falcon_created = created_events(&path);
        let body = rest_create_instruction(Some("sub-caller".into()), None, None, rest.clone())
            .expect("REST instruction");
        let resp = server
            .create_process_instance_impl(&body)
            .await
            .expect("create");
        assert!(matches!(
            resp,
            crate::apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(_)
        ));
        let all = created_events(&path);
        assert_eq!(all.len(), 2);
        assert_eq!(falcon_created, all[..1], "FALCON create journaled");
        assert_eq!(all[0], all[1], "FALCON and REST creates are identical");
        match &all[0] {
            Event::ProcessInstanceCreated {
                tags, business_id, ..
            } => {
                assert_eq!(tags, &vec!["team:alpha".to_string()]);
                assert_eq!(business_id.as_deref(), Some("order-42"));
            }
            other => panic!("unexpected {other:?}"),
        }

        // Rejected the same way as REST: a version-tag create is a 400.
        let tagged = CreateInstanceRestFields {
            process_definition_version_tag: Some(serde_json::json!("v1")),
            ..Default::default()
        };
        let (status, body) = send(frame(2, tagged.clone())).await;
        assert_eq!(status, 400);
        let rest_body =
            rest_create_instruction(Some("sub-caller".into()), None, None, tagged).expect("decode");
        match server.create_process_instance_impl(&rest_body).await.expect("create") {
            crate::apis::process_instance::CreateProcessInstanceResponse::Status400_TheProvidedDataIsNotValid(p) => {
                assert_eq!(body, Some(Value::String(p.detail)));
            }
            other => panic!("REST answered {other:?}"),
        }

        // A malformed REST field is a 400, not silently ignored.
        let bad = CreateInstanceRestFields {
            start_instructions: Some(serde_json::json!(["not-an-object"])),
            ..Default::default()
        };
        let (status, _) = send(frame(3, bad)).await;
        assert_eq!(status, 400);

        // An explicit null version tag is a 400 as over REST, not a fast-path
        // create of the latest version (#2619).
        let null_tag = CreateInstanceRestFields {
            process_definition_version_tag: Some(Value::Null),
            ..Default::default()
        };
        let (status, _) = send(frame(4, null_tag)).await;
        assert_eq!(status, 400);

        // A wrongly-typed field (e.g. a fractional version, which the Node SDK's
        // `number` permits) still decodes as a frame, so its correlated answer is
        // the REST 400 rather than an uncorrelated decode error (#2619).
        for (corr, field, value) in [
            (5, "processDefinitionVersion", serde_json::json!(1.5)),
            (6, "operationReference", serde_json::json!("x")),
            (7, "businessId", serde_json::json!(42)),
            (8, "tags", serde_json::json!("not-a-list")),
            (9, "tenantId", serde_json::json!(false)),
        ] {
            let decoded: ClientFrame = serde_json::from_value(serde_json::json!({
                "type": "createInstance", "corr": corr,
                "processDefinitionId": "sub-caller", field: value,
            }))
            .expect("a wrongly-typed REST field must not fail frame decoding");
            let (status, _) = send(decoded).await;
            assert_eq!(status, 400, "{field}");
        }
        assert_eq!(created_events(&path).len(), 2, "nothing else created");
    }

    /// A frame with no REST-only field keeps the stream fast path, and the
    /// fields round-trip on the wire under their REST names.
    #[test]
    fn create_instance_rest_fields_use_rest_wire_names() {
        let frame: ClientFrame = serde_json::from_value(serde_json::json!({
            "type": "createInstance",
            "corr": 1,
            "processDefinitionId": "p",
            "businessId": "b",
            "operationReference": 3,
            "processDefinitionVersion": 2,
            "processDefinitionVersionTag": "t",
            "tags": ["x"],
            "tenantId": "<default>",
            "startInstructions": [{"elementId": "a"}],
            "runtimeInstructions": [],
        }))
        .expect("decode");
        let ClientFrame::CreateInstance { rest, .. } = frame else {
            panic!("not a create");
        };
        assert!(!rest.is_empty());
        assert_eq!(rest.business_id, Some(serde_json::json!("b")));
        assert_eq!(rest.operation_reference, Some(serde_json::json!(3)));
        assert_eq!(rest.process_definition_version, Some(serde_json::json!(2)));
        assert_eq!(
            rest.process_definition_version_tag,
            Some(serde_json::json!("t"))
        );
        assert_eq!(rest.tenant_id, Some(serde_json::json!("<default>")));
        assert_eq!(rest.runtime_instructions, Some(serde_json::json!([])));
        let plain: ClientFrame = serde_json::from_value(serde_json::json!({
            "type": "createInstance", "corr": 1, "processDefinitionId": "p"
        }))
        .expect("decode");
        let ClientFrame::CreateInstance { rest, .. } = plain else {
            panic!("not a create");
        };
        assert!(rest.is_empty());
        // An explicit `null` is preserved (REST rejects it with 400) rather than
        // collapsed into "absent" and silently taking the fast path (#2619).
        let nulled: ClientFrame = serde_json::from_value(serde_json::json!({
            "type": "createInstance", "corr": 1, "processDefinitionId": "p",
            "processDefinitionVersionTag": null, "businessId": null
        }))
        .expect("decode");
        let ClientFrame::CreateInstance { rest, .. } = nulled else {
            panic!("not a create");
        };
        assert!(!rest.is_empty());
        assert_eq!(rest.process_definition_version_tag, Some(Value::Null));
        let body = serde_json::to_value(&rest).expect("encode");
        assert_eq!(body["processDefinitionVersionTag"], Value::Null);
        assert!(
            body.as_object()
                .is_some_and(|m| m.contains_key("businessId"))
        );
    }

    fn test_connection(id: ConnId) -> (Arc<Connection>, mpsc::Receiver<ServerFrame>) {
        let (tx, rx) = mpsc::channel::<ServerFrame>(8);
        let conn = Arc::new(Connection {
            id,
            tx,
            subs: Mutex::new(HashMap::new()),
            submission_outstanding: AtomicI64::new(0),
            submission_window: 0,
            create_slots: Arc::new(tokio::sync::Semaphore::new(0)),
            await_slots: Arc::new(tokio::sync::Semaphore::new(8)),
            limits: FalconLimits::client_from_env(),
            closed: AtomicBool::new(false),
            disconnected: tokio::sync::watch::channel(false).0,
            peer_stops: tokio::sync::watch::Sender::new(false),
            wants_redispatch: Arc::new(AtomicBool::new(false)),
            last_seen_ms: AtomicU64::new(0),
            reply_overflow: Arc::new(AtomicUsize::new(0)),
            shutdown: Notify::new(),
        });
        (conn, rx)
    }
}

/// #3189: a pipelined job command's `200` must imply a durable journal write.
#[cfg(test)]
mod job_command_reply_tests {
    use serde_json::Value;
    use tokio::sync::oneshot;

    use super::{JOB_COMMAND_NOT_DURABLE, job_command_reply};
    use crate::journal::Commit;

    #[tokio::test]
    async fn acked_write_replies_200() {
        let (tx, rx) = oneshot::channel();
        tx.send(()).unwrap();
        assert_eq!(
            job_command_reply(Commit::from_ack(rx), std::time::Duration::ZERO).await,
            (200, None)
        );
        assert_eq!(
            job_command_reply(Commit::ready(), std::time::Duration::ZERO).await,
            (200, None)
        );
    }

    /// The defect class: `Commit::wait` resolves when the writer vanishes
    /// unacked, so a reply gated on it would answer `200` for a write that is
    /// not in the journal. The reply must be a retryable `503` instead.
    #[tokio::test]
    async fn unacknowledged_write_never_replies_200() {
        let (tx, rx) = oneshot::channel::<()>();
        drop(tx);
        let expected = (
            503,
            Some(Value::String(JOB_COMMAND_NOT_DURABLE.to_string())),
        );
        assert_eq!(
            job_command_reply(Commit::from_ack(rx), std::time::Duration::ZERO).await,
            expected
        );
        assert_eq!(
            job_command_reply(Commit::failed(), std::time::Duration::ZERO).await,
            expected
        );
    }

    /// #3270 defect class: a write the writer never answers (neither acked nor
    /// dropped — a wedged writer) must not strand its ack waiter. On v0.23.0
    /// this wait never resolved; it must now end in a retryable 503 within the
    /// bound, and be counted.
    #[tokio::test(start_paused = true)]
    async fn unanswered_write_times_out_to_a_retryable_503() {
        let (_held_tx, rx) = oneshot::channel::<()>();
        let before = crate::metrics::job_ack_timeouts();
        let limit = std::time::Duration::from_secs(30);
        let result =
            super::await_job_ack(Commit::from_ack(rx), limit, std::time::Duration::ZERO).await;
        assert_eq!(result, Err(super::JOB_COMMAND_ACK_TIMED_OUT));
        assert_eq!(
            super::take_last_ack_timeout_stage(),
            Some(super::JobAckStage::DurableWrite)
        );
        assert!(crate::metrics::job_ack_timeouts() > before);
    }

    /// The stream reply path itself is bounded (it must use the bounded wait,
    /// not an unbounded one): a never-answered write ends in a 503.
    #[tokio::test(start_paused = true)]
    async fn stream_reply_for_an_unanswered_write_is_bounded() {
        let (_held_tx, rx) = oneshot::channel::<()>();
        let (status, body) =
            job_command_reply(Commit::from_ack(rx), std::time::Duration::ZERO).await;
        assert_eq!(status, 503);
        assert_eq!(
            body,
            Some(Value::String(super::JOB_COMMAND_ACK_TIMED_OUT.to_string()))
        );
    }

    #[test]
    fn ack_timeout_is_always_bounded() {
        use std::time::Duration;
        assert_eq!(super::parse_job_ack_timeout(None), Duration::from_secs(30));
        assert_eq!(
            super::parse_job_ack_timeout(Some("garbage")),
            Duration::from_secs(30)
        );
        assert_eq!(
            super::parse_job_ack_timeout(Some("5000")),
            Duration::from_secs(5)
        );
        // No value disables the bound: 0 and tiny values clamp to the floor.
        assert_eq!(
            super::parse_job_ack_timeout(Some("0")),
            Duration::from_secs(1)
        );
        assert_eq!(
            super::parse_job_ack_timeout(Some("10")),
            Duration::from_secs(1)
        );
    }
}

/// The `CommandResult` answering a collection frame (#3374): with a `page`
/// request, one byte-bounded [`nano_falcon_protocol::collection_page::CollectionPage`]
/// sized to the peer WebSocket message limit; without one (an older gateway),
/// the legacy whole key array. A listing error answers its non-200 — never a
/// partial list.
fn key_listing_reply(
    corr: u64,
    page: Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    keys: Result<Vec<u64>, (u16, String)>,
) -> ServerFrame {
    key_listing_reply_within(corr, page, keys, own_page_budget(page.as_ref()))
}

/// The `CommandResult` answering `CollectInstanceFacts` (#3411): with a `page`
/// request, one byte-bounded [`nano_falcon_protocol::collection_page::FactPage`];
/// without one (an older gateway), the legacy whole fact array. An error
/// answers its non-200 — never a partial list.
fn fact_listing_reply(
    corr: u64,
    page: Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    facts: Result<Vec<nano_falcon_protocol::collection_page::KeyedFact>, (u16, String)>,
) -> ServerFrame {
    fact_listing_reply_within(corr, page, facts, own_page_budget(page.as_ref()))
}

/// The page byte budget for a reply from this node: its own peer WebSocket
/// limit, clamped to the requesting gateway's.
fn own_page_budget(
    page: Option<&nano_falcon_protocol::collection_page::CollectionPageRequest>,
) -> usize {
    let own = nano_server_raft::raft_net::max_cluster_ws_message_bytes();
    page.map_or_else(
        || nano_falcon_protocol::collection_page::collection_page_budget(own),
        |req| nano_falcon_protocol::collection_page::request_page_budget(own, req),
    )
}

/// [`key_listing_reply`] with an explicit page byte budget.
fn key_listing_reply_within(
    corr: u64,
    page: Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    keys: Result<Vec<u64>, (u16, String)>,
    budget_bytes: usize,
) -> ServerFrame {
    listing_reply(corr, page, keys, |keys, req| match req {
        None => Ok(Value::from(keys)),
        Some(req) => serde_json::to_value(nano_falcon_protocol::collection_page::page_keys(
            keys,
            req.after,
            budget_bytes,
        ))
        .map_err(encode_failed),
    })
}

/// [`fact_listing_reply`] with an explicit page byte budget.
fn fact_listing_reply_within(
    corr: u64,
    page: Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    facts: Result<Vec<nano_falcon_protocol::collection_page::KeyedFact>, (u16, String)>,
    budget_bytes: usize,
) -> ServerFrame {
    listing_reply(corr, page, facts, |facts, req| match req {
        None => Ok(Value::Array(facts.into_iter().map(|f| f.fact).collect())),
        Some(req) => {
            // A single fact over the page budget cannot be sent within the
            // peer message limit: answer a bounded 413, never an oversized
            // frame that disconnects the peer (#3411 review).
            let page =
                nano_falcon_protocol::collection_page::page_facts(facts, req.after, budget_bytes)
                    .map_err(|e| (413, e.to_string()))?;
            serde_json::to_value(page).map_err(encode_failed)
        }
    })
}

/// A page that failed to encode answers 500.
fn encode_failed(e: serde_json::Error) -> (u16, String) {
    (500, format!("collection page encode failed: {e}"))
}

/// The ONE reply shape behind every collection frame: a listing error answers
/// its non-200, else `encode` (given the page request, if any) is the 200 body;
/// an encode failure answers 500 — never a partial list.
fn listing_reply<T>(
    corr: u64,
    page: Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    listing: Result<T, (u16, String)>,
    encode: impl FnOnce(
        T,
        Option<nano_falcon_protocol::collection_page::CollectionPageRequest>,
    ) -> Result<Value, (u16, String)>,
) -> ServerFrame {
    match listing.and_then(|items| encode(items, page)) {
        Ok(body) => ServerFrame::CommandResult {
            corr,
            status: 200,
            body: Some(body),
        },
        Err((status, message)) => ServerFrame::CommandResult {
            corr,
            status,
            body: Some(Value::String(message)),
        },
    }
}

#[cfg(test)]
mod collection_paging_tests {
    use nano_falcon_protocol::collection_page::{
        CollectionPage, CollectionPageRequest, collect_paged, collection_page_budget,
        request_page_budget,
    };
    use nano_server_raft::raft_net::{rpc_cap_from_config, ws_message_bytes_for_rpc_cap};

    use super::*;

    /// #3374: under the smallest `NANOBPMN_RAFT_MAX_RPC_BYTES`, an owner's
    /// whole answer overflows the peer WebSocket message limit, but every
    /// paged reply frame fits it and the gateway's walk collects every key
    /// exactly once.
    #[test]
    fn paged_replies_fit_the_peer_message_limit_under_a_small_rpc_cap() {
        let ws_cap = ws_message_bytes_for_rpc_cap(rpc_cap_from_config(Some(1)));
        let keys: Vec<u64> = (0..60_000u64)
            .map(|i| 2_251_799_813_685_248 + i * 3)
            .collect();
        let whole = serde_json::to_string(&key_listing_reply_within(
            1,
            None,
            Ok(keys.clone()),
            collection_page_budget(ws_cap),
        ))
        .unwrap();
        assert!(whole.len() > ws_cap, "the fixture must overflow the limit");

        let mut pages = 0usize;
        let got = {
            let mut walk = std::pin::pin!(collect_paged(ws_cap, |req: CollectionPageRequest| {
                pages += 1;
                let frame = key_listing_reply_within(
                    7,
                    Some(req),
                    Ok(keys.clone()),
                    collection_page_budget(ws_cap),
                );
                let wire = serde_json::to_string(&frame).unwrap();
                assert!(
                    wire.len() <= ws_cap,
                    "page frame {} > limit {ws_cap}",
                    wire.len()
                );
                let ServerFrame::CommandResult {
                    status: 200,
                    body: Some(body),
                    ..
                } = frame
                else {
                    panic!("a 200 page");
                };
                std::future::ready(serde_json::from_value::<CollectionPage>(body).map_err(|_| ()))
            }));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let std::task::Poll::Ready(got) = walk.as_mut().poll(&mut cx) else {
                panic!("ready fetches complete in one poll");
            };
            got
        };
        assert_eq!(got.unwrap(), keys);
        assert!(pages > 1, "the walk paged");
    }

    /// #3690 review: a committed forwarded-create reply from an owner on the
    /// default RPC cap to a gateway on the smallest is sliced against the
    /// gateway's advertised limit, so every frame fits the gateway; a frame
    /// from an older gateway (no advertised limit) falls back to the owner's.
    #[test]
    fn committed_replies_fit_a_gateway_with_a_smaller_cap_than_the_owner() {
        let owner_cap = ws_message_bytes_for_rpc_cap(rpc_cap_from_config(None));
        let gateway_cap = ws_message_bytes_for_rpc_cap(rpc_cap_from_config(Some(1)));
        assert!(gateway_cap < owner_cap, "the fixture needs unequal caps");
        let cap = reply_slice_cap(owner_cap, Some(gateway_cap as u64));
        assert_eq!(cap, gateway_cap);
        assert_eq!(reply_slice_cap(owner_cap, None), owner_cap);
        assert_eq!(
            reply_slice_cap(gateway_cap, Some(owner_cap as u64)),
            gateway_cap
        );
        // A reply between the two limits: unsliced under the owner's cap alone.
        // Sized from the gateway's cap, enough for a first, middle and last
        // slice. The owner's cap is about 512 MiB, and a body of that order
        // takes a debug build tens of seconds even when idle (#5148).
        let body = Value::String("x".repeat(4 * gateway_cap));
        let slice = |cap| {
            nano_falcon_protocol::reply_transfer::slice_reply(7, 200, Some(body.clone()), cap)
                .unwrap()
        };
        assert_eq!(slice(owner_cap).len(), 1, "the owner's cap alone fits it");
        let frames = slice(cap);
        assert!(frames.len() > 2, "the reply was sliced");
        for frame in &frames {
            let wire = serde_json::to_string(frame).unwrap();
            assert!(
                wire.len() <= gateway_cap,
                "frame {} > gateway limit {gateway_cap}",
                wire.len()
            );
        }
    }

    /// Both forwarded-create frames carry the gateway's receive limit, and
    /// decode without it from an older peer.
    #[test]
    fn forwarded_creates_carry_the_gateway_reply_limit_wire_compatibly() {
        let with = serde_json::json!({"type":"forwardCreate","corr":1,"maxReplyBytes":4096});
        let without = serde_json::json!({"type":"forwardCreate","corr":1});
        match serde_json::from_value::<ClientFrame>(with).unwrap() {
            ClientFrame::ForwardCreate {
                max_reply_bytes, ..
            } => {
                assert_eq!(max_reply_bytes, Some(4096))
            }
            other => panic!("unexpected {other:?}"),
        }
        match serde_json::from_value::<ClientFrame>(without).unwrap() {
            ClientFrame::ForwardCreate {
                max_reply_bytes, ..
            } => assert_eq!(max_reply_bytes, None),
            other => panic!("unexpected {other:?}"),
        }
    }

    /// A gateway with a SMALLER receive cap than the owner (owner on the
    /// default RPC cap, gateway on the smallest): every page frame the owner
    /// builds for the gateway's advertised limit fits the gateway's limit.
    #[test]
    fn pages_fit_a_gateway_with_a_smaller_cap_than_the_owner() {
        let owner_cap = ws_message_bytes_for_rpc_cap(rpc_cap_from_config(None));
        let gateway_cap = ws_message_bytes_for_rpc_cap(rpc_cap_from_config(Some(1)));
        assert!(gateway_cap < owner_cap, "the fixture needs unequal caps");
        let keys: Vec<u64> = (0..60_000u64)
            .map(|i| 2_251_799_813_685_248 + i * 3)
            .collect();
        let mut pages = 0usize;
        let got = {
            let mut walk =
                std::pin::pin!(collect_paged(gateway_cap, |req: CollectionPageRequest| {
                    pages += 1;
                    let frame = key_listing_reply_within(
                        7,
                        Some(req),
                        Ok(keys.clone()),
                        request_page_budget(owner_cap, &req),
                    );
                    let wire = serde_json::to_string(&frame).unwrap();
                    assert!(
                        wire.len() <= gateway_cap,
                        "page frame {} > gateway limit {gateway_cap}",
                        wire.len()
                    );
                    let ServerFrame::CommandResult {
                        body: Some(body), ..
                    } = frame
                    else {
                        panic!("a page");
                    };
                    std::future::ready(
                        serde_json::from_value::<CollectionPage>(body).map_err(|_| ()),
                    )
                }));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let std::task::Poll::Ready(got) = walk.as_mut().poll(&mut cx) else {
                panic!("ready fetches complete in one poll");
            };
            got
        };
        assert_eq!(got.unwrap(), keys);
        assert!(pages > 1);
    }

    /// Without a page request (an older gateway) the reply keeps the legacy
    /// bare-array shape; a listing error answers its non-200 either way.
    #[test]
    fn legacy_and_error_replies_are_unchanged() {
        let ServerFrame::CommandResult { body, .. } =
            key_listing_reply_within(1, None, Ok(vec![3, 1]), 64)
        else {
            panic!("a command result");
        };
        assert_eq!(body, Some(serde_json::json!([3, 1])));
        for page in [None, Some(CollectionPageRequest::default())] {
            let ServerFrame::CommandResult { status, body, .. } =
                key_listing_reply_within(1, page, Err((503, "lagging".into())), 64)
            else {
                panic!("a command result");
            };
            assert_eq!((status, body), (503, Some(serde_json::json!("lagging"))));
        }
    }

    /// #3411: an owner's whole `CollectInstanceFacts` answer overflows the
    /// peer WebSocket message limit under the smallest RPC cap, but every
    /// paged fact frame fits it and the walk collects every fact exactly once.
    /// Without a page request the reply keeps the legacy bare fact array.
    #[test]
    fn paged_fact_replies_fit_the_peer_message_limit() {
        use nano_falcon_protocol::collection_page::{FactPage, KeyedFact, collect_paged_facts};
        let ws_cap = ws_message_bytes_for_rpc_cap(rpc_cap_from_config(Some(1)));
        let facts: Vec<KeyedFact> = (0..20_000u64)
            .map(|i| {
                let key = 2_251_799_813_685_248 + i * 3;
                KeyedFact {
                    key,
                    fact: serde_json::json!({"key": key, "ancestorKeys": [], "activeIncidentKeys": []}),
                }
            })
            .collect();
        let budget = collection_page_budget(ws_cap);
        let whole = serde_json::to_string(&fact_listing_reply_within(
            1,
            None,
            Ok(facts.clone()),
            budget,
        ))
        .unwrap();
        assert!(whole.len() > ws_cap, "the fixture must overflow the limit");
        let ServerFrame::CommandResult { body, .. } =
            fact_listing_reply_within(1, None, Ok(facts[..2].to_vec()), budget)
        else {
            panic!("a command result");
        };
        assert_eq!(
            body,
            Some(serde_json::json!([facts[0].fact, facts[1].fact]))
        );

        let mut pages = 0usize;
        let got = {
            let mut walk =
                std::pin::pin!(collect_paged_facts(ws_cap, |req: CollectionPageRequest| {
                    pages += 1;
                    let frame = fact_listing_reply_within(
                        7,
                        Some(req),
                        Ok(facts.clone()),
                        request_page_budget(ws_cap, &req),
                    );
                    let wire = serde_json::to_string(&frame).unwrap();
                    assert!(
                        wire.len() <= ws_cap,
                        "page frame {} > limit {ws_cap}",
                        wire.len()
                    );
                    let ServerFrame::CommandResult {
                        status: 200,
                        body: Some(body),
                        ..
                    } = frame
                    else {
                        panic!("a 200 page");
                    };
                    std::future::ready(serde_json::from_value::<FactPage>(body).map_err(|_| ()))
                }));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let std::task::Poll::Ready(got) = walk.as_mut().poll(&mut cx) else {
                panic!("ready fetches complete in one poll");
            };
            got
        };
        assert_eq!(got.unwrap(), facts);
        assert!(pages > 1, "the walk paged");
        let ServerFrame::CommandResult { status, .. } = fact_listing_reply_within(
            1,
            Some(CollectionPageRequest::default()),
            Err((503, "lagging".into())),
            64,
        ) else {
            panic!("a command result");
        };
        assert_eq!(status, 503);
    }

    /// #3411 review: one fact larger than the page budget answers a bounded
    /// 413 — a small frame — instead of an oversized page that would
    /// disconnect the peer on every attempt.
    #[test]
    fn oversized_single_fact_answers_bounded_413() {
        let big = nano_falcon_protocol::collection_page::KeyedFact {
            key: 1,
            fact: serde_json::json!({"activeIncidentKeys": (0..5000u64).collect::<Vec<_>>()}),
        };
        let budget = 4096;
        let frame = fact_listing_reply_within(
            1,
            Some(CollectionPageRequest::default()),
            Ok(vec![big]),
            budget,
        );
        assert!(serde_json::to_string(&frame).unwrap().len() <= budget);
        let ServerFrame::CommandResult { status, .. } = frame else {
            panic!("a command result");
        };
        assert_eq!(status, 413);
    }
}
