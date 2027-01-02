//! Replicated batches, live-batch gauges, propose errors and responses.

use super::*;

/// Process-global net-live count of [`ReplicatedBatch`] instances. Every batch
/// carries a [`BatchLiveGuard`] that increments this on construction (leader
/// propose), deserialization (receive path — via serde's `default` for the
/// skipped field) and clone, and decrements it on drop. Published to
/// `nanobpm_raft_live_batches`.
///
/// This is the **replication-window occupancy** gauge. At idle it plateaus at
/// roughly `retained_log_streams × KEEP_LOGS` (openraft retains the recent,
/// non-purged tail of each replicated log in memory to catch up lagging
/// replicas without a fresh snapshot install). That retention lives *outside*
/// [`RaftLogStore`](crate::raft_logstore::RaftLogStore) (which demotes its own
/// copies to disk), so it is invisible to `nanobpm_raft_log_ram_bytes`. This
/// gauge (with [`LIVE_BATCH_BYTES`]) makes the retention legible: a bounded,
/// throughput-proportional plateau — **accounted replication state, not a
/// leak**.
pub static LIVE_BATCHES: AtomicI64 = AtomicI64::new(0);

/// Process-global net-live sum of the exact serialized byte size of every live
/// [`ReplicatedBatch`], published to `nanobpm_raft_live_batch_bytes`. Each
/// guard carries its batch's size (computed once, zero-alloc, via
/// [`serialized_len`]) and adds/subtracts it here on construct/clone/drop, so
/// this is the true resident byte footprint of the live batch population
/// regardless of *which* structure (ours or openraft's) retains them. This is
/// the byte magnitude of the replication-window retention counted by
/// [`LIVE_BATCHES`]; under fat coalesced payloads it dominates resident heap yet
/// stays bounded by the keep window.
pub static LIVE_BATCH_BYTES: AtomicI64 = AtomicI64::new(0);

/// The current net-live [`ReplicatedBatch`] count (see [`LIVE_BATCHES`]).
pub fn live_batches() -> i64 {
    LIVE_BATCHES.load(Ordering::Relaxed)
}

/// The current net-live [`ReplicatedBatch`] byte footprint (see
/// [`LIVE_BATCH_BYTES`]).
pub fn live_batch_bytes() -> i64 {
    LIVE_BATCH_BYTES.load(Ordering::Relaxed)
}

/// The exact JSON-serialized byte length of `value`, computed without
/// allocating an output buffer (a counting [`std::io::Write`] sink). Used to
/// size a batch's payload for [`LIVE_BATCH_BYTES`] once, at construction /
/// deserialization.
pub(super) fn serialized_len<T: Serialize>(value: &T) -> u64 {
    #[derive(Default)]
    struct Counter(u64);
    impl std::io::Write for Counter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len() as u64;
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut c = Counter::default();
    // Serialization of a well-formed value never fails against an infallible
    // writer; fall back to 0 rather than panic on the metrics path.
    match serde_json::to_writer(&mut c, value) {
        Ok(()) => c.0,
        Err(_) => 0,
    }
}

/// RAII guard that keeps [`LIVE_BATCHES`]/[`LIVE_BATCH_BYTES`] in step with the
/// count and byte footprint of live [`ReplicatedBatch`] values. `bytes` is this
/// batch's serialized size, so `Clone` re-adds it and `Drop` subtracts exactly
/// the same amount.
#[derive(Debug)]
pub struct BatchLiveGuard {
    bytes: u64,
}

impl BatchLiveGuard {
    fn with_bytes(bytes: u64) -> Self {
        LIVE_BATCHES.fetch_add(1, Ordering::Relaxed);
        LIVE_BATCH_BYTES.fetch_add(bytes as i64, Ordering::Relaxed);
        BatchLiveGuard { bytes }
    }
}

impl Default for BatchLiveGuard {
    // Constructs a zero-byte guard; real construction/deserialization paths size
    // the guard explicitly (`ReplicatedBatch::new`/its `Deserialize` impl).
    fn default() -> Self {
        Self::with_bytes(0)
    }
}

impl Clone for BatchLiveGuard {
    // A cloned batch is a distinct live value with the same footprint, so its
    // guard must re-register both count and bytes (the derived clone would copy
    // the fields without counting, driving the gauges negative on drop).
    fn clone(&self) -> Self {
        Self::with_bytes(self.bytes)
    }
}

impl Drop for BatchLiveGuard {
    fn drop(&mut self) {
        LIVE_BATCHES.fetch_sub(1, Ordering::Relaxed);
        LIVE_BATCH_BYTES.fetch_sub(self.bytes as i64, Ordering::Relaxed);
    }
}

/// A **batch** of commands replicated as a single Raft log entry. Coalescing
/// many concurrently-proposed commands into one entry amortizes openraft's
/// per-entry overhead (one append + one replication round-trip + one apply
/// round-trip + one engine-actor hop for the whole batch) across all of them —
/// the dominant write-path cost under load. A batch of one (the default for a
/// lone proposer, e.g. tests or deploy) is byte-for-byte the prior behavior.
#[derive(Clone, Debug, Serialize)]
pub struct ReplicatedBatch {
    pub items: Vec<ReplicatedCommand>,
    /// The proposing leader's chain digest (ADR 0066 slice 5, #1664), which
    /// followers compare with their own at the same index. Additive on the
    /// wire: absent (a pre-#1664 proposer, or a leader with no digest yet)
    /// decodes as `None` and is not compared, and a pre-#1664 follower ignores
    /// the unknown field — so mixed-version clusters keep replicating.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<DigestClaim>,
    /// Digest **cutover** marker (#1692): every replica re-bases its chain
    /// digest at THIS entry's index, so replicas whose chains started at
    /// different indices (upgraded in place during a rolling upgrade) share
    /// one comparable base from here on. The leader stamps it on its first
    /// proposal once the whole group advertises the digest capability.
    /// Additive on the wire: absent decodes as `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub digest_cutover: bool,
    /// Live-count/-bytes guard (see [`LIVE_BATCHES`]/[`LIVE_BATCH_BYTES`]).
    /// Skipped on the wire (reconstructed on deserialize), so the replicated
    /// bytes are unchanged.
    #[serde(skip)]
    _live: BatchLiveGuard,
    /// The log id this node's leader gave the batch, shared with its clones, so
    /// the proposer can tell what became of an entry openraft discarded. Never
    /// on the wire: only the proposing node needs it.
    #[serde(skip)]
    log_id: Arc<OnceLock<LogId>>,
}

// Manual `Deserialize` (rather than derive + `#[serde(skip)]`/`default`) so the
// receive / log-read-back path — where openraft's retained copies are born —
// sizes the guard from the just-deserialized `items`, keeping
// `LIVE_BATCH_BYTES` exact regardless of which structure retains the batch.
impl<'de> serde::Deserialize<'de> for ReplicatedBatch {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        struct Wire {
            items: Vec<ReplicatedCommand>,
            #[serde(default)]
            digest: Option<DigestClaim>,
            #[serde(default)]
            digest_cutover: bool,
        }
        let Wire {
            items,
            digest,
            digest_cutover,
        } = Wire::deserialize(deserializer)?;
        Ok(ReplicatedBatch::new(items)
            .with_digest(digest)
            .with_digest_cutover(digest_cutover))
    }
}

impl ReplicatedBatch {
    /// Build a batch from its commands, sizing the live-bytes guard once.
    pub fn new(items: Vec<ReplicatedCommand>) -> Self {
        let bytes = serialized_len(&items);
        Self {
            items,
            digest: None,
            digest_cutover: false,
            _live: BatchLiveGuard::with_bytes(bytes),
            log_id: Arc::default(),
        }
    }

    /// Where the batch entered this node's log, if it did.
    pub(super) fn log_id(&self) -> Option<LogId> {
        self.log_id.get().copied()
    }

    /// Called by the log stores for every entry they are about to append.
    pub(crate) fn note_log_id(entry: &Entry) {
        if let EntryPayload::Normal(batch) = &entry.payload {
            // Set once: a batch is proposed again only if it was never appended.
            let _ = batch.log_id.set(entry.log_id);
        }
    }

    /// Stamps the proposing leader's chain digest claim (#1664).
    pub fn with_digest(mut self, digest: Option<DigestClaim>) -> Self {
        self.digest = digest;
        self
    }

    /// Marks this entry as the digest cutover (#1692): every replica re-bases
    /// its chain at this entry's index.
    pub fn with_digest_cutover(mut self, cutover: bool) -> Self {
        self.digest_cutover = cutover;
        self
    }

    /// A single-command batch (the convenience path for `propose`).
    pub fn single(command: Command, now: u64) -> Self {
        Self::new(vec![ReplicatedCommand::new(command, now)])
    }
}

/// The per-command outcome within a committed batch: the events the command
/// produced (so the caller can drive read-model export, routing and completion
/// exactly as the direct engine path does), or — when the engine *rejected* the
/// command (e.g. a complete on a non-existent job) — the mapped `(http_status,
/// message)`. A rejected command is still consumed on every replica (as a no-op)
/// so replicas stay in lockstep; only the leader surfaces the rejection.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ReplicatedItem {
    /// Shared with the apply, never deep-copied: the copy of an oversized
    /// command's events took seconds of an async worker on EVERY replica, and
    /// a follower only discards it (#4789).
    pub events: Arc<Vec<Event>>,
    #[serde(default)]
    pub error: Option<(u16, String)>,
    /// The rejection class of `error` (its ProblemDetail title, e.g.
    /// `ALREADY_EXISTS`), so a caller never has to re-derive it from the
    /// status, which 409 shares between `ALREADY_EXISTS` and `INVALID_STATE`
    /// (#2702). `None` on success and from older nodes.
    #[serde(default)]
    pub error_title: Option<String>,
    /// For a successfully applied `DeployBundle`: the requested resources'
    /// metadata, resolved in the SAME engine turn as the apply (#2244), so a
    /// concurrent redeploy can never interleave between the apply and the
    /// read-back. `None` for every other command.
    #[serde(default)]
    pub deployment: Option<crate::deploy_resolution::DeploymentResolution>,
    /// For a successfully applied `ThrowJobError`: the job it settled, read in
    /// the SAME engine turn, just before the apply (#4136), so a migration
    /// committed after the proposal can never misattribute the error. `None`
    /// for every other command, and when the job was already settled.
    #[serde(default)]
    pub job_error: Option<crate::job_error::JobErrorMeta>,
}

/// Why a [`RaftPartition::propose_result`] failed before the command could be
/// replicated. The propose path runs an openraft `client_write`, whose typed
/// error distinguishes a *leadership* failure (this node is not — or is no
/// longer — the leader, so the write must be retried against the new leader)
/// from a genuine internal fault. The batcher used to stringify that error,
/// collapsing both into an opaque message the HTTP layer could only map to a
/// 500; preserving the distinction lets a transient election surface as the
/// retryable 503 the mutation funnels document. #1306.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProposeError {
    /// The propose was rejected because this node is not the partition's
    /// current leader (openraft `ForwardToLeader`), or leadership was lost
    /// while the batched `client_write` was in flight. Retryable: the caller
    /// should re-resolve the leader and retry.
    Leader,
    /// Any other propose failure (storage fault, batcher teardown, arity
    /// mismatch, a snapshot installed over the pending entry (#4797), …). Not
    /// a leadership race: the command may have been applied, so it is
    /// surfaced as an internal error.
    Other(String),
    /// Refused by bounded command admission (#4020): the proposing lane was
    /// saturated, or the command outlived its queue deadline before it was
    /// proposed. The command never entered the log, so it is safe to retry;
    /// surfaced as a retryable `503 RESOURCE_EXHAUSTED`.
    Overloaded,
}

impl std::fmt::Display for ProposeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProposeError::Leader => write!(f, "partition leader unavailable; retry"),
            ProposeError::Other(msg) => write!(f, "raft propose failed: {msg}"),
            ProposeError::Overloaded => {
                f.write_str(nano_server_runtime::command_admission::OVERLOADED_DETAIL)
            }
        }
    }
}

impl std::error::Error for ProposeError {}

/// Upper bound on same-node retries of a `client_write` rejected with
/// [`openraft::errors::ForwardReason::LeaseExpired`] (`LEASE_RETRY_STEP_MS`
/// apart, so ~2 s in total).
pub(super) const LEASE_RETRY_LIMIT: u32 = 200;
pub(super) const LEASE_RETRY_STEP_MS: u64 = 10;

/// How long a membership change waits for a fresh leader to get its lease and
/// commit its own blank log before giving up (see
/// [`retry_while_leader_log_uncommitted`]).
pub(super) const LEADER_LOG_COMMIT_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// `true` when `e` is openraft 0.10's `UncommittedLeaderLog`: the leader has
/// not yet committed the blank log of its own term, so it refuses any
/// membership change. This is transient right after an election, not a fault.
pub(super) fn is_uncommitted_leader_log<C: openraft::RaftTypeConfig>(
    e: &RaftError<C, ClientWriteError<C>>,
) -> bool {
    matches!(
        e,
        RaftError::APIError(ClientWriteError::ChangeMembershipError(
            openraft::error::ChangeMembershipError::UncommittedLeaderLog(_)
        ))
    )
}

/// Runs a membership change, retrying while the leader has not yet committed
/// its own blank log, or has no lease yet ([`is_lease_expired`], #5306): openraft
/// 0.10 rejects membership changes until then; 0.9 queued them. The rejected
/// phase appended nothing, so sending the change again is safe. Every membership
/// change in this crate goes through here, so callers that change membership
/// right after an election do not each have to know about the window. Bounded by
/// [`LEADER_LOG_COMMIT_WAIT`]; after that the last error is returned.
pub(crate) async fn retry_while_leader_log_uncommitted<C, T, F, Fut>(
    mut op: F,
) -> Result<T, RaftError<C, ClientWriteError<C>>>
where
    C: openraft::RaftTypeConfig,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, RaftError<C, ClientWriteError<C>>>>,
{
    let deadline = tokio::time::Instant::now() + LEADER_LOG_COMMIT_WAIT;
    loop {
        match op().await {
            Err(e)
                if (is_uncommitted_leader_log(&e) || is_lease_expired(&e))
                    && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            r => return r,
        }
    }
}

/// openraft 0.10 rejects a write on a node that IS the leader but whose lease
/// no quorum has acknowledged recently (every freshly elected leader, until
/// its first heartbeat round lands) with `ForwardToLeader { reason:
/// LeaseExpired }`. That is not a redirect: openraft's contract is to retry
/// on the same node after a short delay. 0.9 admitted these writes, so the
/// batcher retries them (bounded) instead of surfacing a spurious
/// "leader unavailable" to the client (#3399).
pub(super) fn is_lease_expired<C: openraft::RaftTypeConfig>(
    e: &RaftError<C, ClientWriteError<C>>,
) -> bool {
    rejected_before_append(e)
        .is_some_and(|f| f.reason == openraft::errors::ForwardReason::LeaseExpired)
}

/// The leader hint of a write that was refused before its entry was appended,
/// so that sending it again is safe. openraft's own `forward_to_leader()` also
/// returns the hint of a `LogEntryDiscarded` write, which another leader may
/// still commit: sending that one again could apply it twice (#4797).
fn rejected_before_append<C: openraft::RaftTypeConfig>(
    e: &RaftError<C, ClientWriteError<C>>,
) -> Option<&openraft::errors::ForwardToLeader<C>> {
    match e {
        RaftError::APIError(ClientWriteError::ForwardToLeader(forward)) => Some(forward),
        _ => None,
    }
}

/// Whether the entry of a write left this node's log before it was applied here.
pub(super) fn is_discarded(e: &RaftError<RaftConfig, ClientWriteError<RaftConfig>>) -> bool {
    matches!(
        e,
        RaftError::APIError(ClientWriteError::LogEntryDiscarded(_))
    )
}

impl ProposeError {
    /// The HTTP status a failed proposal answers with: `503` for the
    /// retryable leadership race and admission overload (#4020), `500` for
    /// anything else.
    pub fn status(&self) -> u16 {
        match self {
            ProposeError::Leader | ProposeError::Overloaded => 503,
            ProposeError::Other(_) => 500,
        }
    }

    /// Classifies an openraft `client_write` error, preserving the leadership
    /// distinction the batcher would otherwise stringify away.
    pub(super) fn from_client_write(
        e: RaftError<RaftConfig, ClientWriteError<RaftConfig>>,
    ) -> Self {
        if rejected_before_append(&e).is_some() {
            return ProposeError::Leader;
        }
        match e {
            RaftError::APIError(ClientWriteError::LogEntryDiscarded(_)) => {
                ProposeError::Other(format!("the write's outcome is unknown: {e}"))
            }
            e => ProposeError::Other(e.to_string()),
        }
    }
}

/// openraft 0.10 requires `AppData: Display` (it logs entries by `Display`):
/// a compact summary, never the command bodies.
impl std::fmt::Display for ReplicatedBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ReplicatedBatch({} commands)", self.items.len())
    }
}

/// The result handed back to the `client_write` caller on the leader: one
/// [`ReplicatedItem`] per command in the proposed batch, in submission order.
/// Only meaningful on the applying leader; followers discard it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ReplicatedResponse {
    pub items: Vec<ReplicatedItem>,
}

/// Maps an engine rejection to the `(http_status, message)` the client sees.
///
/// Delegates to the ONE shared mapping, [`EngineError::problem`]
/// (`engine-core/src/problem.rs`), which the wasm `TestEngine` also uses — so
/// the server and wasm cannot drift (#1937).
///
/// [`EngineError::problem`]: nanobpmn_engine_core::EngineError::problem
pub fn engine_error_status(e: &nanobpmn_engine_core::EngineError) -> (u16, String) {
    let p = e.problem();
    (p.status, p.detail)
}

/// Maps an engine rejection to the `(http_status, message)` the client sees,
/// applying any **command-specific** status contract on top of the shared
/// [`engine_error_status`] mapping.
///
/// A handful of engine errors are status-polymorphic across endpoints, so a
/// command-agnostic mapping cannot serve every caller. `AdHocUnknownElement` is
/// the canonical case: for `ActivateAdHocActivities` an unknown container or
/// element id is "not found" (404), but for `CompleteJob` (an agentic ad-hoc
/// completion whose `JobResult` referenced an unknown activation target) it is
/// invalid data (400). The non-Raft direct paths encode these per-endpoint (see
/// `complete_job_impl`), so the replicated path must key on the command kind
/// ([`Command::kind`]) too — otherwise the same rejection on a replicated
/// `CompleteJob` is mis-reported as `Status404_TheJobWithTheGivenKeyWasNotFound`,
/// falsely claiming the job is missing. #1308.
pub fn engine_error_status_for(kind: &str, e: &nanobpmn_engine_core::EngineError) -> (u16, String) {
    // The per-command overrides live in the shared engine-core mapping
    // (`EngineError::problem_for`, #1981), not here.
    let p = e.problem_for(kind);
    (p.status, p.detail)
}

/// The [`ReplicatedItem`] of a command the engine rejected: its mapped
/// status and message plus the rejection class, all from one
/// [`EngineError::problem_for`](nanobpmn_engine_core::EngineError::problem_for).
pub fn rejected_item(kind: &str, e: &nanobpmn_engine_core::EngineError) -> ReplicatedItem {
    let p = e.problem_for(kind);
    ReplicatedItem {
        events: Arc::default(),
        error: Some((p.status, p.detail)),
        error_title: Some(p.kind.title().to_string()),
        deployment: None,
        job_error: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Live-batch accounting invariant: the guard is private to this module,
    /// so every path that births a batch (construction, clone, wire decode)
    /// sizes it from the batch's own `items` — callers cannot forge or skew it.
    #[test]
    fn every_batch_birth_path_sizes_its_live_guard_from_its_items() {
        let cmd = |unit| {
            ReplicatedCommand::new(
                nanobpmn_engine_core::Command::InstallDeployment {
                    events: Vec::new(),
                    stage: nanobpmn_engine_core::InstallStage::Begin { unit },
                    fragment: None,
                },
                7,
            )
        };
        let items = vec![cmd(1), cmd(2)];
        // Measured independently of `serialized_len`: the items' real JSON bytes.
        let expected = serde_json::to_vec(&items).expect("encode items").len() as u64;
        let empty = serde_json::to_vec(&Vec::<ReplicatedCommand>::new()).expect("encode empty");
        assert!(
            expected > empty.len() as u64,
            "a nonempty batch outweighs an empty one"
        );
        let built = ReplicatedBatch::new(items);
        assert_eq!(built._live.bytes, expected, "constructed");
        assert_eq!(built.clone()._live.bytes, expected, "cloned");
        let wire = serde_json::to_vec(&built).expect("encode");
        let decoded: ReplicatedBatch = serde_json::from_slice(&wire).expect("decode");
        assert_eq!(decoded._live.bytes, expected, "decoded");
    }
}
