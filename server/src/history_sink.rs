//! Sends each partition's history stream to the configured target (#4595,
//! ADR 0075 section 4). The stream and its rules are in
//! [`nanobpmn_read_model::sink`]; this is who sends, and when.
//!
//! - The partition's leader sends. It first proves that its store holds every
//!   committed entry, which also keeps a voter that was just added from sending
//!   before its copy has no gap (S6).
//! - Every other voter writes the same outbox and only asks the target how far
//!   it is, so its outbox stays short and it can go on from there as leader.
//! - Nothing waits for the target: while it is away the outbox grows, and
//!   retention keeps what it does not have (S3).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nano_server_runtime::cluster::Topology;
use nano_server_storage::history_link::HistoryLink;
use nano_server_storage::readstore::{ReadModel, ReadStore};
use nano_server_storage::remote_sink::redact_endpoint;
use nanobpmn_read_model::sink::{
    BackfillSubmission, Cursor, PartitionState, Refusal, StreamResult, Submission, Writer,
};
use openraft::async_runtime::WatchReceiver as _;

use crate::{ReadExporterCfg, ServerImpl, refuse_to_start, voter_read};

pub(crate) const STORE_ENV: &str = "NANOBPMN_HISTORY_STORE";
pub(crate) const ENDPOINT_ENV: &str = "NANOBPMN_HISTORY_SINK_ENDPOINT";

/// How often a partition with nothing to send looks again.
const IDLE: Duration = Duration::from_millis(250);
/// The longest wait after an error.
const MAX_BACKOFF: Duration = Duration::from_secs(10);
/// Bound on the proof that a leader's store is current.
const PROOF: Duration = Duration::from_secs(5);
/// About how much one request holds. Far below nano-exporter's body limit.
const BATCH_BYTES: usize = 1 << 20;
/// Promotions of observers are this far apart (`fence::recovery_epoch`).
const GENERATION_SHIFT: u32 = 32;

/// Checks the store Nano searches. Only the embedded one is built in so far.
pub(crate) fn parse_store(value: Option<&str>) -> Result<(), String> {
    match value.map(str::trim).filter(|v| !v.is_empty()) {
        None | Some("sqlite") => Ok(()),
        Some("postgres") => Err(format!(
            "{STORE_ENV}=postgres: this release has no PostgreSQL history store; use sqlite"
        )),
        Some(other) => Err(format!(
            "{STORE_ENV}={other} is not a history store; use sqlite"
        )),
    }
}

/// The endpoint to send to, if any.
fn endpoint(value: Option<&str>) -> Result<Option<String>, String> {
    let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(None);
    };
    let base = value.trim_end_matches('/');
    if !(base.starts_with("http://") || base.starts_with("https://")) {
        return Err(format!("{ENDPOINT_ENV} must be an http:// or https:// URL"));
    }
    if base.ends_with("/ingest") || base.contains('?') {
        return Err(format!(
            "{ENDPOINT_ENV} is the base URL of nano-exporter, without a path such as /ingest"
        ));
    }
    Ok(Some(base.to_string()))
}

/// Whether this node is configured to send its history.
pub(crate) fn is_configured() -> Result<bool, String> {
    Ok(endpoint(std::env::var(ENDPOINT_ENV).ok().as_deref())?.is_some())
}

/// What this node knows of one partition's stream.
#[derive(Debug, Clone, Default)]
struct Status {
    leads: bool,
    /// Entries of the log between the target and the end of the stream.
    behind: u64,
    backfilled: bool,
    gaps: u64,
    orphan_patches: u64,
    error: Option<String>,
}

pub(crate) struct HistorySink {
    link: HistoryLink,
    status: Mutex<BTreeMap<u64, Status>>,
}

impl HistorySink {
    /// `None` unless [`ENDPOINT_ENV`] is set. Call before the engine starts:
    /// from then on everything projected is in the stream.
    pub(crate) fn from_env(owned: &ReadModel, topology: &Topology) -> Option<Arc<Self>> {
        Self::configure(owned, topology).unwrap_or_else(|e| refuse_to_start(&e))
    }

    fn configure(owned: &ReadModel, topology: &Topology) -> Result<Option<Arc<Self>>, String> {
        parse_store(std::env::var(STORE_ENV).ok().as_deref())?;
        let Some(endpoint) = endpoint(std::env::var(ENDPOINT_ENV).ok().as_deref())? else {
            return Ok(None);
        };
        let clustered = !topology.is_single_node();
        check(
            clustered && !topology.is_local_observer(),
            voter_read::replicas_from_env()?,
            matches!(ReadExporterCfg::from_env(), ReadExporterCfg::Sqlite),
            nano_server_storage::split_history::enabled(),
        )?;
        let secret = ReadExporterCfg::transport_secret(&endpoint, "history sink", ENDPOINT_ENV);
        let sink = Self {
            link: HistoryLink::new(&endpoint, secret).map_err(|e| e.to_string())?,
            status: Mutex::default(),
        };
        for (p, store) in owned.shards() {
            begin(&store, p, !clustered)
                .map_err(|e| format!("opening partition {p}'s history stream failed: {e}"))?;
        }
        tracing::info!(
            "history sink: sending history to {}",
            redact_endpoint(&endpoint)
        );
        Ok(Some(Arc::new(sink)))
    }

    /// The `/metrics` lines of this node's streams.
    fn metrics(&self) -> String {
        use std::fmt::Write as _;
        type Value = fn(&Status) -> u64;
        let gauges: [(&str, &str, Value); 6] = [
            (
                "leading",
                "Whether this node sends the partition's history.",
                |s| u64::from(s.leads),
            ),
            (
                "entries_behind",
                "Log entries between what the target has and the end of the stream.",
                |s| s.behind,
            ),
            (
                "backfill_complete",
                "Whether the target has the history from before the stream.",
                |s| u64::from(s.backfilled),
            ),
            (
                "gaps",
                "Ranges of the stream the target never got. Alert above 0.",
                |s| s.gaps,
            ),
            (
                "orphan_patches",
                "Changes of instances the target does not have. Alert above 0.",
                |s| s.orphan_patches,
            ),
            (
                "stalled",
                "Whether the last attempt failed. The reason is in the log.",
                |s| u64::from(s.error.is_some()),
            ),
        ];
        let status = self.lock();
        let mut out = String::new();
        for (name, help, value) in gauges {
            let _ = writeln!(
                out,
                "# HELP nanobpm_history_sink_{name} {help}\n\
                 # TYPE nanobpm_history_sink_{name} gauge"
            );
            for (p, s) in status.iter() {
                let _ = writeln!(
                    out,
                    "nanobpm_history_sink_{name}{{partition=\"{p}\"}} {}",
                    value(s)
                );
            }
        }
        out
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, Status>> {
        self.status.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn note(&self, p: u64, leads: bool, end: Cursor, state: &PartitionState) {
        let mut all = self.lock();
        let s = all.entry(p).or_default();
        s.leads = leads;
        s.behind = if end.epoch == state.accepted.epoch {
            end.position.saturating_sub(state.accepted.position)
        } else {
            end.position
        };
        s.backfilled = state.backfill_complete;
        s.gaps = state.gaps;
        s.orphan_patches = state.orphan_patches;
    }

    /// Logs an error once, and its end.
    fn settle(&self, p: u64, error: Option<String>) {
        let mut all = self.lock();
        let s = all.entry(p).or_default();
        if s.error == error {
            return;
        }
        match &error {
            Some(e) => tracing::warn!(partition = p, "history sink: {e}"),
            None => tracing::info!(partition = p, "history sink: sending again"),
        }
        s.error = error;
    }
}

/// A history stream needs every voter to have the whole of it.
fn check(
    clustered: bool,
    voters: bool,
    local_exporter: bool,
    split: bool,
) -> Result<(), String> {
    if clustered && !voters {
        return Err(format!(
            "{ENDPOINT_ENV} in a cluster needs {}=voters: otherwise a new leader has no history \
             to send",
            voter_read::REPLICAS_ENV
        ));
    }
    if !local_exporter {
        return Err(format!(
            "{ENDPOINT_ENV} needs the embedded read model: remove NANOBPMN_READ_EXPORTER"
        ));
    }
    if split {
        return Err(format!(
            "{ENDPOINT_ENV} cannot be used together with the split hot and history stores yet"
        ));
    }
    Ok(())
}

/// Opens `store`'s stream. `alone`: no other voter has the same one.
fn begin(store: &ReadStore, p: u64, alone: bool) -> Result<(), String> {
    let run = || -> StreamResult<bool> {
        store.open_history_stream(p, alone)?;
        store.history_log_ends_at(store.exported_position() as u64)
    };
    if run().map_err(|e| e.to_string())? {
        tracing::warn!(
            partition = p,
            "history sink: the log lost events the stream had; the stream starts a new epoch"
        );
    }
    Ok(())
}

/// What a store says of its own stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Local {
    end: Cursor,
    acked: Cursor,
    /// Whether a target ever confirmed a part of it.
    confirmed: bool,
    /// The promotion it began an epoch for.
    promotion: Option<u64>,
}

/// How a leader goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Start {
    /// After what the target has.
    Continue,
    /// In a new epoch, at least `lowest`: the streams do not fit together.
    Rejoin { lowest: u64, reason: &'static str },
    /// Not at all: a promoted observer took the partition over.
    Superseded,
}

/// `lineage` is the promotion the partition's log began with. `observer`: this
/// node is the promoted observer. An election changes neither, and keeps the
/// stream.
fn start(local: Local, target: &PartitionState, lineage: u64, observer: bool) -> Start {
    let top = target.writer.epoch.max(target.accepted.epoch);
    let rejoin = |lowest, reason| Start::Rejoin { lowest, reason };
    if top >> GENERATION_SHIFT > lineage >> GENERATION_SHIFT {
        return Start::Superseded;
    }
    if observer && local.promotion != Some(lineage) {
        return rejoin(lineage, "a promotion started a new log");
    }
    if top > local.end.epoch.max(1) {
        return rejoin(0, "the store of this node lost its stream");
    }
    if target.accepted > local.end {
        return rejoin(0, "the target is ahead of this node's log");
    }
    // A target that never had anything gets it all from the backfill.
    if target.accepted < local.acked && (target.accepted > Cursor::START || local.confirmed) {
        return rejoin(0, "the target lost records it had confirmed");
    }
    Start::Continue
}

/// Who this node is for a partition at this moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// It sends, in this Raft term.
    Leader { term: u64 },
    Follower,
}

/// The sender of one partition.
struct Sender {
    server: ServerImpl,
    sink: Arc<HistorySink>,
    p: u64,
    store: Option<Arc<ReadStore>>,
    /// Who the target lets send: this node, in this role.
    reserved: Option<(Writer, PartitionState)>,
}

impl Sender {
    async fn run(mut self) {
        let mut wait = IDLE;
        loop {
            match self.step().await {
                Ok(more) => {
                    self.sink.settle(self.p, None);
                    wait = IDLE;
                    if more {
                        continue;
                    }
                }
                Err(e) => {
                    self.reserved = None;
                    self.sink.settle(self.p, Some(e));
                    wait = wait.saturating_mul(2).min(MAX_BACKOFF);
                }
            }
            tokio::time::sleep(wait).await;
        }
    }

    /// One round. Returns whether there is more to do at once.
    async fn step(&mut self) -> Result<bool, String> {
        let Some(store) = self.open().await? else {
            return Ok(false);
        };
        match self.role() {
            Role::Leader { term } => self.lead(&store, term).await,
            Role::Follower => {
                self.reserved = None;
                self.follow(&store).await.map(|()| false)
            }
        }
    }

    /// This node's store of the partition, with its stream open.
    async fn open(&mut self) -> Result<Option<Arc<ReadStore>>, String> {
        let server = &self.server;
        let view = server
            .voter_reads
            .as_ref()
            .map_or(&server.store, |v| v.view());
        let Some(store) = view.shard_for_partition(self.p) else {
            return Ok(None);
        };
        // A copy of another voter's store replaced the one before.
        if !self.store.as_ref().is_some_and(|s| Arc::ptr_eq(s, &store)) {
            self.reserved = None;
            let (p, alone) = (self.p, server.engine.topology().is_single_node());
            on(&store, move |s| s.open_history_stream(p, alone)).await?;
            self.store = Some(Arc::clone(&store));
        }
        Ok(Some(store))
    }

    fn observer(&self) -> bool {
        self.server.engine.topology().is_local_observer()
    }

    fn role(&self) -> Role {
        let (server, p) = (&self.server, self.p);
        if server.engine.topology().is_single_node() {
            return Role::Leader { term: 0 };
        }
        let serves = server.i_lead_raft(p)
            && !server.promotion_adoption_pending(p)
            && !server.lineage_forming(p)
            && (!self.observer() || server.leads_published_manual_promotion(p));
        match server.raft.get(p) {
            Some(part) if serves => Role::Leader {
                term: part.raft.metrics().borrow_watched().current_term,
            },
            _ => Role::Follower,
        }
    }

    async fn lead(&mut self, store: &Arc<ReadStore>, term: u64) -> Result<bool, String> {
        let p = self.p;
        let local = local(store).await?;
        // The epoch rises by itself when a single node becomes a cluster.
        let writer = Writer {
            epoch: local.end.epoch.max(1),
            term,
        };
        let state = match self.reserved.take() {
            Some((by, state)) if by == writer => state,
            _ => {
                let Some(state) = self.take_over(store, local, writer).await? else {
                    return Ok(true);
                };
                state
            }
        };
        let accepted = state.accepted;
        let batch = on(store, move |s| s.history_outbox(accepted, BATCH_BYTES)).await?;
        let mut more = batch.is_some();
        let mut state = match batch {
            Some(b) => self
                .sink
                .link
                .submit(&Submission {
                    partition: p,
                    writer,
                    from: b.from,
                    through: b.through,
                    lines: b.lines,
                })
                .await
                .map_err(describe)?,
            None => state,
        };
        if !state.backfill_complete {
            let after = state.backfilled;
            let page = on(store, move |s| s.history_backfill(after, BATCH_BYTES)).await?;
            let page = BackfillSubmission {
                partition: p,
                writer,
                after,
                as_of: page.as_of,
                next: page.next,
                complete: page.complete,
                lines: page.lines,
            };
            state = self.sink.link.backfill(&page).await.map_err(describe)?;
            more = true;
        } else if !more && state.acked < state.accepted {
            // Waiting for the target's replicas.
            state = self.sink.link.state(p).await.map_err(describe)?;
        }
        confirm(store, local.end, &state).await?;
        self.sink.note(p, true, local.end, &state);
        self.reserved = Some((writer, state));
        Ok(more)
    }

    /// Makes this node the partition's only sender. `None`: the stream got a
    /// new epoch, so the caller starts again.
    async fn take_over(
        &self,
        store: &Arc<ReadStore>,
        local: Local,
        writer: Writer,
    ) -> Result<Option<PartitionState>, String> {
        let p = self.p;
        if self.server.voter_reads.is_some() {
            self.server
                .voter_read_is_current(p, PROOF)
                .await
                .map_err(|e| format!("this node does not send yet: {e}"))?;
        }
        let state = self.sink.link.state(p).await.map_err(describe)?;
        let observer = self.observer();
        let lineage = self.server.lineage_epoch(p).unwrap_or(0);
        if i64::try_from(lineage).is_err() {
            return Err("the recovery generation is too high for a history stream".to_string());
        }
        // The proof may have waited for entries, so the end is read again.
        let now = self::local(store).await?;
        if now.end.epoch != local.end.epoch {
            return Ok(None);
        }
        match start(now, &state, lineage, observer) {
            Start::Continue => {
                let state = self.sink.link.reserve(p, writer).await.map_err(describe)?;
                Ok(Some(state))
            }
            Start::Superseded => Err(
                "a promoted observer sends this partition's history now; this node does not"
                    .to_string(),
            ),
            Start::Rejoin { lowest, reason } => {
                tracing::error!(
                    partition = p,
                    "history sink: {reason}; the history in the target may be incomplete. It \
                     counts a gap and gets all history of this node again"
                );
                on(store, move |s| {
                    s.rejoin_history_stream(state.accepted, lowest, reason)?;
                    if observer {
                        s.set_history_promotion(lineage)?;
                    }
                    Ok(())
                })
                .await?;
                Ok(None)
            }
        }
    }

    async fn follow(&self, store: &Arc<ReadStore>) -> Result<(), String> {
        let p = self.p;
        // An observer's outbox is for its own promotion only.
        let state = self.sink.link.state(p).await.map_err(describe)?;
        let lineage = self.server.lineage_epoch(p).unwrap_or(0);
        let acked = state.acked;
        if acked.epoch >> GENERATION_SHIFT <= lineage >> GENERATION_SHIFT
            && !self.server.promotion_adoption_pending(p)
        {
            on(store, move |s| s.follow_history_epoch(acked)).await?;
        }
        let end = on(store, |s| s.history_stream_end()).await?;
        confirm(store, end, &state).await?;
        self.sink.note(p, false, end, &state);
        Ok(())
    }
}

/// Drops from the outbox what the target holds durably.
async fn confirm(
    store: &Arc<ReadStore>,
    end: Cursor,
    state: &PartitionState,
) -> Result<(), String> {
    if state.acked.epoch != end.epoch && state.acked > end {
        return Ok(());
    }
    let acked = state.acked.min(end);
    let (backfilled, complete) = (state.backfilled, state.backfill_complete);
    on(store, move |s| {
        if acked > s.history_stream_acked()? {
            s.acknowledge_history(acked)?;
        }
        s.acknowledge_backfill(backfilled, complete)
    })
    .await
}

async fn local(store: &Arc<ReadStore>) -> Result<Local, String> {
    on(store, |s| {
        Ok(Local {
            end: s.history_stream_end()?,
            acked: s.history_stream_acked()?,
            confirmed: s.history_was_confirmed()?,
            promotion: s.history_promotion()?,
        })
    })
    .await
}

async fn on<T: Send + 'static>(
    store: &Arc<ReadStore>,
    run: impl FnOnce(&ReadStore) -> StreamResult<T> + Send + 'static,
) -> Result<T, String> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || run(&store))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| format!("the outbox cannot be read: {e}"))
}

fn describe(refusal: Refusal) -> String {
    refusal.to_string()
}

impl ServerImpl {
    /// Starts sending. Called once, inside the runtime.
    pub(crate) fn start_history_sink(&self) {
        let Some(sink) = &self.history_sink else {
            return;
        };
        for p in 0..self.engine.topology().num_partitions {
            let sender = Sender {
                server: self.clone(),
                sink: Arc::clone(sink),
                p,
                store: None,
                reserved: None,
            };
            tokio::spawn(sender.run());
        }
    }

    pub(crate) fn history_sink_metrics(&self) -> String {
        self.history_sink
            .as_ref()
            .map(|s| s.metrics())
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const AT: Cursor = Cursor::new(1, 50, 1);

    fn local(end: Cursor, acked: Cursor) -> Local {
        Local {
            end,
            acked,
            confirmed: acked > Cursor::START,
            promotion: None,
        }
    }

    fn target(accepted: Cursor) -> PartitionState {
        PartitionState {
            writer: Writer {
                epoch: accepted.epoch,
                term: 3,
            },
            accepted,
            acked: accepted,
            ..PartitionState::default()
        }
    }

    fn rejoins(s: Start) -> bool {
        matches!(s, Start::Rejoin { .. })
    }

    #[test]
    fn only_a_known_store_starts() {
        for ok in [None, Some(""), Some(" sqlite ")] {
            assert_eq!(parse_store(ok), Ok(()));
        }
        for bad in ["postgres", "mysql", "SQLite"] {
            assert!(parse_store(Some(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_endpoint_is_a_base_url() {
        assert_eq!(endpoint(Some(" ")), Ok(None));
        assert_eq!(
            endpoint(Some("http://localhost:9700/")),
            Ok(Some("http://localhost:9700".to_string()))
        );
        for bad in ["localhost:9700", "http://localhost/ingest", "http://x/?a=b"] {
            assert!(endpoint(Some(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_cluster_sends_only_with_every_voter_projecting() {
        assert_eq!(check(true, true, true, false), Ok(()));
        assert_eq!(check(false, false, true, false), Ok(()));
        assert!(check(true, false, true, false).is_err());
        assert!(check(false, false, false, false).is_err());
        assert!(check(false, false, true, true).is_err());
    }

    /// S1: an election changes the term only. The new leader goes on after
    /// what the target has, also when it has more than this node knew.
    #[test]
    fn a_new_leader_of_the_same_log_continues() {
        let old = Cursor::new(1, 40, 1);
        for lineage in [0, 1, 7] {
            assert_eq!(
                start(local(AT, old), &target(AT), lineage, false),
                Start::Continue
            );
        }
        let fresh = local(AT, Cursor::START);
        assert_eq!(
            start(fresh, &target(Cursor::START), 0, false),
            Start::Continue
        );
    }

    #[test]
    fn history_from_before_the_stream_is_no_gap_for_a_new_target() {
        let opened = Local {
            confirmed: false,
            ..local(AT, AT)
        };
        assert_eq!(
            start(opened, &target(Cursor::START), 0, false),
            Start::Continue
        );
    }

    #[test]
    fn streams_that_do_not_fit_are_never_joined_silently() {
        // The target was restored from an old backup, or is a new one.
        for lost in [Cursor::new(1, 9, 1), Cursor::START] {
            assert!(rejoins(start(local(AT, AT), &target(lost), 0, false)));
        }
        // This node was.
        let ahead = Cursor::new(1, 90, 1);
        assert!(rejoins(start(local(AT, AT), &target(ahead), 0, false)));
        let later = Cursor::new(2, 3, 1);
        assert!(rejoins(start(local(AT, AT), &target(later), 0, false)));
    }

    /// A promotion starts a new log, whose positions say nothing about the one
    /// before, and the voters it replaced must not take the target back.
    #[test]
    fn a_promoted_observer_starts_an_epoch_once_and_keeps_the_old_voters_out() {
        let generation = 1_u64 << GENERATION_SHIFT;
        let observer = local(AT, Cursor::START);
        assert!(matches!(
            start(observer, &target(AT), generation, true),
            Start::Rejoin { lowest, .. } if lowest == generation
        ));
        let joined = Local {
            end: Cursor::new(generation, 5, 1),
            acked: AT,
            confirmed: true,
            promotion: Some(generation),
        };
        assert_eq!(
            start(joined, &target(AT), generation, true),
            Start::Continue
        );
        let taken = target(Cursor::new(generation, 3, 1));
        assert_eq!(
            start(local(AT, AT), &taken, 0, false),
            Start::Superseded
        );
    }
}
