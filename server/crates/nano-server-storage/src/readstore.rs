//! Server-side facade over the shared read model.
//!
//! The SQLite projection and read-query surface now live in the standalone
//! [`nanobpmn_read_model`] crate (package `nanobpmn-read-model`) so the exact
//! same schema, FNV-1a fingerprint, event projection and read queries can compile
//! both here (feature `native`, a real bundled C SQLite — what this gateway ships)
//! and, for the in-browser WASM test engine, against an in-memory SQLite. This
//! module is now a thin shim that:
//!
//! * re-exports the shared [`ReadStore`] and every `*Row` / `ExportOutcome` result
//!   type so existing `crate::readstore::*` paths keep resolving unchanged, and
//! * keeps the **server-only orchestration** that never belonged in the shared
//!   crate: the sharded [`ReadModel`] fan-out and the [`ProjectionSink`] exporter
//!   seam. The per-shard WAL/checkpoint and adaptive-pruning methods stay on
//!   [`ReadStore`] itself but are compiled only under the shared crate's `native`
//!   feature (which this crate always enables).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nanobpmn_engine_core::{AgentHistoryCommitStatus, Event, Key, ReadQuery, partition_of};
// Re-export the shared read-model surface so `crate::readstore::ProcessInstanceRow`
// (and friends) resolve exactly as before the extraction.
pub use nanobpmn_read_model::*;

/// Sibling shard db path for partition `pid`: `read-model.sqlite` becomes
/// `read-model.p<pid>.sqlite`. For the single-partition path (`single`) the base
/// path is used unchanged to preserve the existing on-disk file and its warm
/// restart. `None` (in-memory) stays `None`.
pub fn shard_db_path(db_path: Option<&Path>, pid: u64, single: bool) -> Option<PathBuf> {
    let base = db_path?;
    if single {
        return Some(base.to_path_buf());
    }
    let stem = base
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "read-model".into());
    let name = match base.extension() {
        Some(ext) => format!("{stem}.p{pid}.{}", ext.to_string_lossy()),
        None => format!("{stem}.p{pid}"),
    };
    Some(base.with_file_name(name))
}

/// Names the [`ReadStore`] query method each gateway REST read routes through.
///
/// This is the gateway-side anchor for the shared [`ReadQuery`] surface enum
/// (defined in `engine-core` alongside `Command`). It exists so the gateway
/// *references* every read it serves through the one shared enum: the match is
/// exhaustive and wildcard-free, so adding a `ReadQuery` variant — the gateway
/// beginning to serve a new read — forces this map to be extended here as well
/// as classified in the wasm parity gate (`engine-wasm/src/surface_parity.rs`).
/// It changes no observable REST behaviour; the concrete handlers still call the
/// named [`ReadStore`] methods directly.
///
/// A few reads are *derived* — they have no single backing method but compose
/// several. Their entry names the composed methods joined with `+` (documented
/// on the corresponding `ReadQuery` variant); the value is illustrative, the
/// anchoring purpose is the exhaustive match.
#[allow(dead_code)]
pub(crate) fn read_store_method(query: ReadQuery) -> &'static str {
    match query {
        ReadQuery::GetFormByKey => "form_by_key",
        ReadQuery::GetResourceByKey => "resource_by_key",
        ReadQuery::SearchResources => "resources_meta",
        ReadQuery::SearchProcessInstances => "process_instances",
        ReadQuery::GetProcessInstance => "process_instance",
        ReadQuery::SearchUserTasks => "user_tasks",
        ReadQuery::GetUserTask => "user_task",
        ReadQuery::SearchVariables => "variables",
        ReadQuery::GetVariable => "variable",
        ReadQuery::SearchJobs => "jobs",
        ReadQuery::SearchIncidents => "incidents",
        ReadQuery::GetIncident => "incident",
        ReadQuery::SearchElementInstances => "element_instances",
        ReadQuery::GetElementInstance => "element_instance",
        // Derived reads (composite; see `ReadQuery` docs).
        ReadQuery::SearchElementInstanceIncidents => "element_instances+incidents",
        ReadQuery::SearchElementInstanceWaitStates => {
            "element_instances+jobs+message_subscriptions"
        }
        ReadQuery::SearchMessageSubscriptions => "message_subscriptions",
        ReadQuery::SearchCorrelatedMessageSubscriptions => {
            "correlated_message_subscriptions+message_correlation_definitions+process_definitions"
        }
        ReadQuery::SearchProcessDefinitions => "process_definitions",
        ReadQuery::GetProcessDefinitionXml => "process_definition_xml",
        ReadQuery::SearchDecisionInstances => "decision_instances",
        ReadQuery::GetDecisionInstance => "decision_instance",
        ReadQuery::SearchDecisionDefinitions => "decision_definitions",
        ReadQuery::GetDecisionDefinitionXml => "decision_definition_xml",
        ReadQuery::SearchDecisionRequirements => "decision_requirements",
        ReadQuery::GetDecisionRequirementsXml => "decision_requirements_xml",
        ReadQuery::SearchAgentInstances => "agent_instances",
        ReadQuery::GetAgentInstance => "agent_instance",
        ReadQuery::SearchAgentHistory => "agent_history",
    }
}

/// The projection sink the per-shard exporter thread writes into. Abstracts the
/// read model behind the single `export` seam so the sink can be the built-in
/// local SQLite store (the default) or, in later milestones, a tee/remote sink
/// that streams the record log into an external system (data lake / warehouse)
/// and decouples read-model disk IOPS from the node (see issue #133).
///
/// The exporter thread is the one ordered point every projected event flows
/// through, in strict log (fsync) order, off the command-commit/ack hot path.
/// Any implementation MUST uphold the invariants the exporter relies on:
///
/// * **Idempotent** — projecting an overlapping prefix again (e.g. after a
///   restart replays from the last durable watermark) must be a no-op for the
///   already-applied events and yield an `inflight_delta`/`terminal_keys` that
///   count only *genuine* state transitions, never raw event occurrences.
/// * **Never lose a batch** — `export` must fully apply the batch or return an
///   error (so the exporter retries); it must not partially apply and report
///   success. `exported_position` (the compaction watermark) advances past
///   the batch on the exporter thread only after `export_at` succeeds, so a silently
///   dropped batch is unrecoverable read-model loss.
/// * **Per-shard order** — events within a shard arrive log-ordered; the sink
///   must preserve that order.
pub trait ProjectionSink: Send + Sync {
    /// Projects a batch of consecutive, log-ordered journal events, returning the
    /// exact in-flight delta and the keys of instances that genuinely reached a
    /// terminal state in this batch. See the trait-level invariants.
    ///
    /// `base` is the absolute partition journal position before `events[0]`
    /// (the batch occupies `base + 1 ..= base + events.len()`), or `None` when
    /// the caller does not know it and the batch continues the sink's cursor.
    /// A position-keeping sink skips the events at or below its cursor, so a
    /// re-shipped overlapping prefix is never re-projected at a position that
    /// is not its own (#3611).
    fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome>;

    /// Tells the sink whether more batches already wait, so catching up goes
    /// before the archiving that [`Self::export_at`] only queued (#4534). The
    /// sink archives in its own thread, never in the exporter's (#4495). A
    /// no-op for sinks without a local archive.
    fn set_projection_behind(&self, behind: bool) {
        let _ = behind;
    }

    /// Whether the sink's archiving thread has queued instances left to
    /// archive (#4495). Retention keeps those until they are archived.
    fn captures_pending(&self) -> bool {
        false
    }

    /// How often the sink's archiving thread has finished archiving something
    /// (#4495), to tell afterwards whether it did since an earlier look.
    fn captures_finished(&self) -> u64 {
        0
    }

    /// Where the last [`Self::export_at`] spent its time (#4571), for the
    /// per-stage projection metrics. `None` for sinks that do not measure it.
    fn last_export_stages(&self) -> Option<nanobpmn_read_model::ExportStages> {
        None
    }

    /// The sizes of the sink's write-ahead logs (#4571). `None` for sinks
    /// without local files.
    fn wal_bytes(&self) -> Option<nanobpmn_read_model::WalBytes> {
        None
    }

    /// Advances a sweep that caps retained terminal instances at `max_keep`
    /// (the oldest beyond the cap are deleted) by ONE small bounded step, and
    /// returns what the step evicted (count, key range, start-time span;
    /// #1781). The exporter thread calls it between batches until
    /// [`RetentionSweep::is_done`](nanobpmn_read_model::RetentionSweep::is_done),
    /// so a step must never run the whole sweep (#4618). `None` for sinks that
    /// retain nothing to prune.
    fn prune_terminal_step(
        &self,
        max_keep: usize,
        sweep: &mut nanobpmn_read_model::RetentionSweep,
    ) -> anyhow::Result<Option<nanobpmn_read_model::EvictionSummary>> {
        let _ = (max_keep, sweep);
        Ok(None)
    }

    /// Permanently disables this shard's archived-correlation GC (#2291
    /// review), e.g. after a runtime snapshot adoption left instances
    /// unprojected. A no-op for sinks that keep no correlation archive.
    fn disable_correlation_gc(&self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Reconciles this shard's projection with an engine `state` adopted from
    /// a leader's Raft snapshot at runtime (#2589), non-destructively and
    /// without moving the cursor (every event before the adoption is already
    /// projected). `skipped`: the adoption skipped entries the shard never
    /// gets (#4603). Returns the net change in Active instance rows, for the
    /// in-flight gauge. A sink that keeps only an in-flight index aligns that
    /// index and returns its net change (#4499); the default (`0`) is for sinks
    /// that track no instances at all.
    fn reseed_from_adopted_state(
        &self,
        state: &nanobpmn_engine_core::State,
        skipped: bool,
    ) -> anyhow::Result<i64> {
        let _ = (state, skipped);
        Ok(0)
    }

    /// The position the sink's target has acknowledged (#3430 review), or
    /// `None` when `export` projects synchronously (nothing exported is left
    /// unacknowledged). Gates clearing a durable adoption marker.
    fn acknowledged_watermark(&self) -> Option<u64> {
        None
    }

    /// Runs `then` once every event exported so far is durably projected: at
    /// once for a sink whose export projects synchronously, else when its
    /// target acknowledged them all (#5018 review). A callback must cover the
    /// earlier ones: a sink may drop one it has not run when a later one comes.
    fn once_acknowledged(&self, then: Box<dyn FnOnce() + Send>) {
        then();
    }

    /// Called once the boot-staged tail has been fully redelivered (#2634),
    /// before the first live batch. A no-op for sinks with no boot state.
    fn boot_redelivered(&self) {}

    /// Whether every export this sink accepted has reached its target
    /// (#3448 review): a sink that delivers asynchronously (a remote HTTP
    /// transport) reports `false` while batches are still queued, in flight
    /// or retrying, so a hard pause is acknowledged only once exporting has
    /// actually stopped. Synchronous sinks are always drained.
    fn export_drained(&self) -> bool {
        true
    }

    /// Called after the exporter added an export's outcome to the in-flight
    /// gauge (#2634 review). A no-op for sinks with no in-flight index.
    fn outcome_published(&self) {}

    /// The exporting phase and compaction hold this sink's watermark keeper
    /// last recorded (#3276), persisted so a restart resumes in that phase.
    /// `(Exporting, None)` for a sink that keeps no watermark.
    ///
    /// A read error is returned, never replaced by a guess: the caller (the
    /// exporting gate) retries until the real phase is known, so a transient
    /// failure can neither unpause a paused shard nor leave an exporting one
    /// stuck behind a synthetic pause that no phase event would ever lift.
    fn exporting_state(
        &self,
    ) -> anyhow::Result<(nanobpmn_engine_core::ExportingPhase, Option<u64>)> {
        Ok((nanobpmn_engine_core::ExportingPhase::Exporting, None))
    }

    /// Records that the exporter entered `phase`, set by request `revision`
    /// (#3276, #3971), setting or lifting the compaction hold per
    /// [`nanobpmn_engine_core::record_exporting_phase`]: a change older than
    /// the recorded one is ignored. A no-op for a sink that keeps no
    /// watermark.
    fn record_exporting_phase(
        &self,
        phase: nanobpmn_engine_core::ExportingPhase,
        revision: u64,
    ) -> anyhow::Result<()> {
        let _ = (phase, revision);
        Ok(())
    }
}

/// [`ProjectionSink::record_exporting_phase`] for a watermark-keeping
/// [`ReadStore`] (#3276): the single implementation every sink delegates to.
pub fn record_store_exporting_phase(
    store: &ReadStore,
    phase: nanobpmn_engine_core::ExportingPhase,
    revision: u64,
) -> anyhow::Result<()> {
    // One transaction under the store's write lock (#3430): the hold is
    // installed atomically with the cursor read it is computed from, so an ack
    // plus a compaction cannot slip between them.
    store.record_exporting_phase_at_cursor(phase, revision)?;
    Ok(())
}

impl ProjectionSink for ReadStore {
    fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        // #4495: the store's capture worker archives, not the exporter.
        Ok(ReadStore::export_at_deferring_capture(self, base, events)?)
    }

    fn set_projection_behind(&self, behind: bool) {
        ReadStore::set_projection_behind(self, behind);
    }

    fn captures_pending(&self) -> bool {
        ReadStore::captures_pending(self)
    }

    fn captures_finished(&self) -> u64 {
        ReadStore::captures_finished(self)
    }

    fn last_export_stages(&self) -> Option<nanobpmn_read_model::ExportStages> {
        Some(ReadStore::last_export_stages(self))
    }

    fn wal_bytes(&self) -> Option<nanobpmn_read_model::WalBytes> {
        Some(ReadStore::wal_bytes(self))
    }

    fn prune_terminal_step(
        &self,
        max_keep: usize,
        sweep: &mut nanobpmn_read_model::RetentionSweep,
    ) -> anyhow::Result<Option<nanobpmn_read_model::EvictionSummary>> {
        Ok(Some(ReadStore::prune_terminal_step(self, max_keep, sweep)?))
    }

    fn disable_correlation_gc(&self) -> anyhow::Result<()> {
        Ok(ReadStore::disable_correlation_gc(self)?)
    }

    fn reseed_from_adopted_state(
        &self,
        state: &nanobpmn_engine_core::State,
        skipped: bool,
    ) -> anyhow::Result<i64> {
        Ok(crate::seglog::reseed_from_adopted_state(
            self, state, skipped,
        )?)
    }

    fn exporting_state(
        &self,
    ) -> anyhow::Result<(nanobpmn_engine_core::ExportingPhase, Option<u64>)> {
        Ok(ReadStore::try_exporting_state(self)?)
    }

    fn record_exporting_phase(
        &self,
        phase: nanobpmn_engine_core::ExportingPhase,
        revision: u64,
    ) -> anyhow::Result<()> {
        record_store_exporting_phase(self, phase, revision)
    }

    fn boot_redelivered(&self) {
        // #3448: the whole boot tail (held suffix included) has replayed, so
        // a deletion reconcile boot catch-up deferred may run now. A transient
        // failure is retried with backoff before later exports proceed; only
        // a persistent one falls back to the persisted pending flag (the next
        // boot reconciles).
        if let Err(e) = retry_with_backoff(
            DEFERRED_RECONCILE_ATTEMPTS,
            DEFERRED_RECONCILE_BASE_DELAY,
            std::thread::sleep,
            || self.reconcile_deferred_engine_deletions(),
        ) {
            tracing::warn!(
                error = %e,
                "deferred read-model deletion reconcile failed; the next boot retries it"
            );
        }
        if let Err(e) = retry_with_backoff(
            DEFERRED_RECONCILE_ATTEMPTS,
            DEFERRED_RECONCILE_BASE_DELAY,
            std::thread::sleep,
            || self.end_deferred_split_replay(),
        ) {
            tracing::error!(
                error = %e,
                "the rebuild of the read model could not be ended; its history stays \
                 unreadable and the journal is kept until the next boot rebuilds it"
            );
        }
    }
}

/// How many times the deferred deletion reconcile is tried at boot (#3448).
/// Rows one chunk of a bounded matching read fetches (#4310).
const MATCHING_CHUNK: usize = 1024;
/// A bounded matching read scans at most this many times its cap per shard
/// (#4310): a residual that rejects most SQL-selected rows ends there.
const MATCHING_SCAN_FACTOR: usize = 4;
/// Ids per batched latest-version probe (#4310), under SQLite's bind cap.
const LATEST_PROBE_CHUNK: usize = 500;

/// What [`ReadModel::latest_matching`] probes: the definition resource, its
/// id column, and the search's SQL predicates (re-applied to newer rows).
struct LatestProbe<'a> {
    resource: &'a nanobpmn_read_model::query::ResourceDecl,
    id_field: &'a str,
    predicates: &'a [nanobpmn_read_model::query::Predicate],
}
const DEFERRED_RECONCILE_ATTEMPTS: u32 = 6;
/// The first retry delay; each further retry doubles it (~3 s total).
const DEFERRED_RECONCILE_BASE_DELAY: std::time::Duration = std::time::Duration::from_millis(100);

/// Runs `op` up to `attempts` times, sleeping `base`, `2*base`, … between
/// failures; returns the first success or the last error.
fn retry_with_backoff<T, E>(
    attempts: u32,
    base: std::time::Duration,
    mut sleep: impl FnMut(std::time::Duration),
    mut op: impl FnMut() -> Result<T, E>,
) -> Result<T, E> {
    let mut delay = base;
    let mut tried = 1;
    loop {
        match op() {
            Ok(v) => return Ok(v),
            Err(e) if tried >= attempts => return Err(e),
            Err(_) => {
                sleep(delay);
                delay = delay.saturating_mul(2);
                tried += 1;
            }
        }
    }
}

#[cfg(test)]
mod retry_with_backoff_tests {
    use std::time::Duration;

    use super::retry_with_backoff;

    #[test]
    fn transient_failure_is_retried_until_success() {
        let mut calls = 0;
        let mut sleeps = Vec::new();
        let r: Result<u32, &str> = retry_with_backoff(
            5,
            Duration::from_millis(10),
            |d| sleeps.push(d),
            || {
                calls += 1;
                if calls < 3 { Err("busy") } else { Ok(calls) }
            },
        );
        assert_eq!(r, Ok(3));
        assert_eq!(
            sleeps,
            vec![Duration::from_millis(10), Duration::from_millis(20)]
        );
    }

    #[test]
    fn persistent_failure_gives_up_after_the_bound() {
        let mut calls = 0;
        let r: Result<(), &str> = retry_with_backoff(
            4,
            Duration::from_millis(1),
            |_| {},
            || {
                calls += 1;
                Err("down")
            },
        );
        assert_eq!(r, Err("down"));
        assert_eq!(calls, 4);
    }
}

/// Why [`ReadModel::agent_search_cancellable`] produced no result.
#[derive(Debug)]
pub enum AgentSearchFailure {
    /// The permit semaphore was closed.
    Closed,
    /// The blocking task panicked or was aborted.
    Join,
    /// The search's read failed.
    Read(rusqlite::Error),
}

/// Correlations per store that wait for their consumption to be projected
/// (#4692), retried on every pass. A row beyond it is left to the sweep.
const WAITING_CORRELATIONS: usize = 4096;

/// The background attribution of correlation history (#4692): records, on the
/// rows that lack it, the definition each correlation was consumed under. A
/// row can be on another store than its instance, and the instance consumes
/// the message after the row is projected, so the definition cannot be known
/// at the insert. It is copied from the owning partition's consumption-time
/// snapshot, never from the instance's current definition, which a migration
/// may have changed since. A consumption from before snapshots existed has none:
/// its row is filled once the instance has ended, if the owner's rows prove that
/// it never migrated ([`unmigrated_definitions`]).
///
/// [`unmigrated_definitions`]: nanobpmn_read_model::query::resources::message_subscriptions::unmigrated_definitions
///
/// A row whose snapshot or definition is not known here (the owner lags or is
/// not hosted on this node) stays without one. However many such rows a store holds, they do
/// not delay new ones: each pass first reads the rows projected since the
/// last pass, then retries a bounded number of recent rows, and only then
/// continues its sweep over every row left. The sweep goes from the newest row
/// to the oldest, so rows that arrive meanwhile do not make it longer.
#[derive(Default)]
pub struct CorrelationAttribution {
    lanes: Vec<AttributionLane>,
}

/// The position of [`CorrelationAttribution`] in one store. Weak, so a
/// replaced store is released.
struct AttributionLane {
    store: std::sync::Weak<ReadStore>,
    /// Up to where new rows were read; `None` before the first pass, whose
    /// rows are the sweep's.
    fresh: Option<nanobpmn_read_model::FreshCorrelations>,
    waiting: std::collections::VecDeque<UnattributedCorrelation>,
    sweep: Option<(Key, Key)>,
    /// The sweep of the rows a split store moved to its history.
    history: Option<nanobpmn_read_model::HistorySweep>,
}

type AttributionResult<T> = Result<T, nanobpmn_read_model::query::ReadModelError>;

impl CorrelationAttribution {
    /// One pass over every store of `models`, each once however many models
    /// share it. An owning partition is looked up in all of them. New rows and
    /// the sweeps each read at most `max_pages` pages of `limit` rows per
    /// store. No lock is held across pages or stores. Returns the rows filled;
    /// an error is logged and that store is continued on the next pass.
    pub fn pass(&mut self, models: &[&ReadModel], limit: usize, max_pages: usize) -> usize {
        let mut stores: Vec<Arc<ReadStore>> = Vec::new();
        for (_, store) in models.iter().flat_map(|m| m.shards()) {
            if !stores.iter().any(|s| Arc::ptr_eq(s, &store)) {
                stores.push(store);
            }
        }
        self.lanes
            .retain(|l| stores.iter().any(|s| l.store.as_ptr() == Arc::as_ptr(s)));
        let mut filled = 0;
        for store in &stores {
            let known = |l: &AttributionLane| l.store.as_ptr() == Arc::as_ptr(store);
            if !self.lanes.iter().any(known) {
                self.lanes.push(AttributionLane {
                    store: Arc::downgrade(store),
                    fresh: None,
                    waiting: std::collections::VecDeque::new(),
                    sweep: None,
                    history: None,
                });
            }
            let Some(lane) = self.lanes.iter_mut().find(|l| known(l)) else {
                continue;
            };
            if let Err(e) = lane.pass(store, models, (limit, max_pages), &mut filled) {
                tracing::warn!(
                    error = %e,
                    "correlation attribution failed on a store (#4692); retrying next pass"
                );
            }
        }
        filled
    }
}

impl AttributionLane {
    fn pass(
        &mut self,
        store: &ReadStore,
        models: &[&ReadModel],
        (limit, max_pages): (usize, usize),
        filled: &mut usize,
    ) -> AttributionResult<()> {
        let mut retry: Vec<_> = self.waiting.iter().copied().collect();
        for _ in 0..max_pages {
            let mut next = self.fresh;
            let (page, more) = store.unattributed_correlations_since(&mut next, limit)?;
            let left = attribute_page(store, models, &page, filled)?;
            self.fresh = next;
            // A row can be read again while it waits.
            let read: std::collections::BTreeSet<_> =
                page.iter().map(UnattributedCorrelation::id).collect();
            self.waiting.retain(|row| !read.contains(&row.id()));
            // A partition no model hosts never answers.
            self.waiting.extend(left.into_iter().filter(|row| {
                let owner = partition_of(row.instance_key);
                models
                    .iter()
                    .any(|m| m.shard_for_partition(owner).is_some())
            }));
            let excess = self.waiting.len().saturating_sub(WAITING_CORRELATIONS);
            self.waiting.drain(..excess);
            if !more {
                break;
            }
        }
        if let Some(fresh) = &mut self.fresh {
            fresh.end_pass();
        }
        // Newest first: the older a row, the less likely its snapshot comes.
        retry.reverse();
        for page in retry.chunks(limit.max(1)) {
            let left: std::collections::BTreeSet<_> = attribute_page(store, models, page, filled)?
                .iter()
                .map(UnattributedCorrelation::id)
                .collect();
            let done: std::collections::BTreeSet<_> = page
                .iter()
                .map(UnattributedCorrelation::id)
                .filter(|id| !left.contains(id))
                .collect();
            self.waiting.retain(|row| !done.contains(&row.id()));
        }
        for _ in 0..max_pages {
            let page = store.unattributed_correlations(self.sweep, limit)?;
            attribute_page(store, models, &page, filled)?;
            self.sweep = if page.len() < limit {
                None
            } else {
                page.last().map(UnattributedCorrelation::id)
            };
            if self.sweep.is_none() {
                break;
            }
        }
        for _ in 0..max_pages {
            let page = store.unattributed_correlations_in_history(&mut self.history, limit)?;
            attribute_page(store, models, &page, filled)?;
            if self.history.is_none() {
                break;
            }
        }
        Ok(())
    }
}

/// Fills the rows of `page` whose definition is known in one of `models`, adds
/// them to `filled` and returns the others.
fn attribute_page(
    store: &ReadStore,
    models: &[&ReadModel],
    page: &[UnattributedCorrelation],
    filled: &mut usize,
) -> AttributionResult<Vec<UnattributedCorrelation>> {
    use nanobpmn_read_model::query::resources::message_subscriptions::{
        correlation_definitions, process_definitions_by_keys, unmigrated_definitions,
    };
    let mut by_owner: BTreeMap<u64, Vec<(Key, Key, Key)>> = BTreeMap::new();
    for row in page {
        by_owner
            .entry(partition_of(row.instance_key))
            .or_default()
            .push((row.instance_key, row.message_key, row.subscription_key));
    }
    let mut snapshots: BTreeMap<(Key, Key), Key> = BTreeMap::new();
    for (partition, ids) in by_owner {
        for owner in models
            .iter()
            .filter_map(|m| m.shard_for_partition(partition))
        {
            let whole = owner.history_incomplete().is_ok_and(|lost| !lost);
            let found = match owner.with_read_conn(|c| {
                let mut found = correlation_definitions(c, &ids)?;
                if !whole {
                    return Ok(found);
                }
                // Consumed before definitions were recorded: see the callee.
                let rest: Vec<_> = ids
                    .iter()
                    .filter(|(_, m, s)| !found.contains_key(&(*m, *s)))
                    .collect();
                let instances: Vec<Key> = rest.iter().map(|(i, _, _)| *i).collect();
                let ran = unmigrated_definitions(c, &instances)?;
                found.extend(
                    rest.iter()
                        .filter_map(|(i, m, s)| Some(((*m, *s), ran.get(i)?.clone()))),
                );
                Ok(found)
            }) {
                Ok(found) => found,
                // Its rows are left for later; the other owners' are filled.
                Err(e) => {
                    tracing::warn!(
                        partition,
                        error = %e,
                        "the definitions of consumed messages could not be read (#4692)"
                    );
                    continue;
                }
            };
            snapshots.extend(
                found
                    .into_iter()
                    .filter_map(|(id, key)| Some((id, key.parse().ok()?))),
            );
        }
    }
    let mut missing: std::collections::BTreeSet<Key> = snapshots.values().copied().collect();
    let mut definitions = BTreeMap::new();
    for shard in models.iter().flat_map(|m| m.definition_shards()) {
        if missing.is_empty() {
            break;
        }
        let keys: Vec<Key> = missing.iter().copied().collect();
        let found = match shard.with_read_conn(|c| process_definitions_by_keys(c, &keys)) {
            Ok(found) => found,
            // Another shard may hold them; else their rows are left for later.
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "the process definitions of a shard could not be read (#4692)"
                );
                continue;
            }
        };
        for d in found {
            missing.remove(&d.key);
            definitions.insert(
                d.key,
                CorrelationDefinition {
                    process_id: d.process_id,
                    key: d.key,
                    version: d.version,
                },
            );
        }
    }
    let mut attributed = Vec::new();
    let mut left = Vec::new();
    for row in page {
        match snapshots.get(&row.id()).and_then(|k| definitions.get(k)) {
            Some(definition) => attributed.push((*row, definition.clone())),
            None => left.push(*row),
        }
    }
    *filled += store.attribute_correlations(&attributed)?;
    Ok(left)
}

/// A sharded read model: one [`ReadStore`] per owned partition, presenting the
/// single-store query API by routing point lookups to the owning partition's
/// shard and merging scans/counts across shards. This is opening #1 — the read
/// model was the per-node throughput ceiling because ONE exporter thread +
/// `Mutex<Connection>` projected every partition's events on a single core;
/// sharding by partition lets projection (and the read store's SQLite writer)
/// scale with cores.
///
/// Invariants: each shard only ever sees its own partition's events (the shared
/// journal writer routes by partition and boot catch-up demuxes by partition),
/// so a shard's `exported_position` is exactly its partition's projected event
/// count. Process definitions are replicated to every owned partition under the
/// same (partition-0) key, so any shard answers a definition query.
pub struct ReadModel {
    /// The shard set (shards, partition slots, exporter signals). Fixed at
    /// boot on an owning node; a promoted observer (ADR 0072, #3732) adds a
    /// shard per partition it promotes, so it is swapped whole under a lock
    /// and every reader works on one consistent [`Self::topo`] snapshot.
    topo: std::sync::RwLock<Arc<ShardTopology>>,
    /// Per-partition unacknowledged journal tails staged by boot catch-up in
    /// `remote` exporter mode (#2634), shipped through the configured
    /// projection sink before its exporter thread starts.
    boot_redelivery: std::sync::Mutex<BTreeMap<u64, Vec<Event>>>,
    /// Partitions whose staged boot tail held Raft entries (#4603). Kept after
    /// the exporter takes the tail, because it may hold it behind a pause.
    boot_deferred_entries: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    /// Per-partition phase changes to apply inside the staged boot tail
    /// (#3430 review): `(offset into the tail, phase, revision)`, in offset order. See
    /// [`crate::seglog::restore_pending_reseeds_before_tail`].
    boot_phases: std::sync::Mutex<BTreeMap<u64, BootPhases>>,
    /// The definition projection of a shard-less node, an observer (ADR 0072,
    /// #3620) or a voter that owns no partition (ADR 0076, #4716), rebuilt from
    /// its replica engines' deployments ([`Self::replace_definition_mirror`]). Definition reads fall back to it
    /// when this model owns no shard; `None` on every owning node.
    definition_mirror: std::sync::RwLock<Option<Arc<ReadStore>>>,
}

/// One immutable snapshot of a [`ReadModel`]'s shard set.
#[derive(Default)]
struct ShardTopology {
    /// Shards indexed positionally; `slot_by_partition` maps a global partition
    /// id to its index here.
    shards: Vec<Arc<ReadStore>>,
    slot_by_partition: BTreeMap<u64, usize>,
    /// Per-partition exporter signals (#3448), one per shard, shared by the
    /// shard's exporting-phase gate (the single writer) and its readers.
    export_signals: BTreeMap<u64, Arc<ExportSignals>>,
}

/// The per-shard signals the exporting-phase gate owns (#3448).
///
/// - `held`: the shard has a *held suffix pending*: a hard pause is in
///   effect, or events it held (boot tail or live batches) have not all been
///   delivered yet. Every reconciler that judges read rows against engine
///   state (the boot and runtime orphan sweeps) skips a shard while it is
///   set, since the rows lag behind events the gate still holds.
/// - `paused_ack`: the highest hard-pause revision the exporter has
///   acknowledged as *in effect*: every export admitted before that pause
///   finished and nothing more is exported until resume. A pause request
///   waits on it, so its success means exporter quiescence, not just journal
///   durability.
#[derive(Debug, Default)]
pub struct ExportSignals {
    held: std::sync::atomic::AtomicBool,
    paused_ack: std::sync::atomic::AtomicU64,
    /// Held while the orphan sweep retires rows of the shard and counts them,
    /// so no pause is acknowledged in between (#4988 review).
    retiring: std::sync::Mutex<()>,
    /// Pause acknowledgements that found a retirement under way, so a test can
    /// wait for one.
    #[cfg(any(test, feature = "test-hooks"))]
    acks_blocked: std::sync::atomic::AtomicUsize,
}

impl ExportSignals {
    /// Whether the shard has a held suffix pending.
    pub fn held_suffix_pending(&self) -> bool {
        self.held.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Sets the held-suffix-pending signal (the exporting gate only, plus a
    /// conservative boot pre-mark before the gate starts).
    pub fn set_held_suffix_pending(&self, held: bool) {
        self.held.store(held, std::sync::atomic::Ordering::Release);
    }

    /// The highest hard-pause revision acknowledged as in effect.
    pub fn paused_ack(&self) -> u64 {
        self.paused_ack.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Admits the retirement of orphaned rows, unless a held suffix is
    /// pending. A pause that comes later is acknowledged only once the guard is
    /// dropped: the gate sets the held signal before it acknowledges.
    pub fn admit_retirement(&self) -> Option<std::sync::MutexGuard<'_, ()>> {
        let guard = self.retiring.lock().unwrap_or_else(|e| e.into_inner());
        (!self.held_suffix_pending()).then_some(guard)
    }

    /// Acknowledges hard-pause `revision` as in effect (monotonic), after a
    /// retirement already admitted has ended.
    pub fn ack_paused(&self, revision: u64) {
        use std::sync::TryLockError::{Poisoned, WouldBlock};
        let _none_retiring = match self.retiring.try_lock() {
            Ok(guard) => guard,
            Err(Poisoned(e)) => e.into_inner(),
            Err(WouldBlock) => {
                #[cfg(any(test, feature = "test-hooks"))]
                self.acks_blocked
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                self.retiring.lock().unwrap_or_else(|e| e.into_inner())
            }
        };
        self.paused_ack
            .fetch_max(revision, std::sync::atomic::Ordering::AcqRel);
    }

    /// How many pause acknowledgements found a retirement under way.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn acks_blocked(&self) -> usize {
        self.acks_blocked.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Whether a shard starting its exporter will hold a suffix (#3448): its
/// recorded phase is a hard pause, or its boot tail (events or staged phase
/// changes) enters one. Conservative: a pause later lifted inside the tail
/// still counts, which only defers a reconcile until the gate clears it.
pub fn boot_holds_suffix(
    recorded: nanobpmn_engine_core::ExportingPhase,
    tail: &[Event],
    phases: &[(usize, nanobpmn_engine_core::ExportingPhase, u64)],
) -> bool {
    use nanobpmn_engine_core::ExportingPhase::Paused;
    recorded == Paused
        || phases.iter().any(|(_, p, _)| *p == Paused)
        || tail
            .iter()
            .any(|e| matches!(e, Event::ExportingPhaseSet { phase: Paused, .. }))
}

/// Phase changes no boot-tail event carries, each applied just before the
/// tail event at its offset (#3430 review), in offset order, with the request
/// revision that set it (#3971).
pub type BootPhases = Vec<(usize, nanobpmn_engine_core::ExportingPhase, u64)>;

/// Fetches the rows for a page's keys on the connection that selected them.
pub type RowFetchFn<'a, T> = dyn Fn(&rusqlite::Connection, &[i64]) -> Result<Vec<T>, nanobpmn_read_model::query::ReadModelError>
    + 'a;

impl ReadModel {
    /// Builds a read model from `(global_partition_id, shard)` pairs. Empty
    /// only on a node that owns no partition, which is an observer (ADR 0072)
    /// or a voter that prefers none (ADR 0076): every
    /// lookup then routes to no shard (`None` / empty), and reads are served by
    /// the partitions' owners.
    pub fn from_shards(shards: Vec<(u64, Arc<ReadStore>)>) -> Self {
        let mut slot_by_partition = BTreeMap::new();
        let mut list = Vec::with_capacity(shards.len());
        for (pid, store) in shards {
            let prev = slot_by_partition.insert(pid, list.len());
            assert!(
                prev.is_none(),
                "read model got duplicate partition id {pid}; owned partition list must be unique"
            );
            list.push(store);
        }
        let export_signals = slot_by_partition
            .keys()
            .map(|&pid| (pid, Arc::new(ExportSignals::default())))
            .collect();
        Self {
            topo: std::sync::RwLock::new(Arc::new(ShardTopology {
                shards: list,
                slot_by_partition,
                export_signals,
            })),
            boot_redelivery: std::sync::Mutex::new(BTreeMap::new()),
            boot_deferred_entries: std::sync::Mutex::default(),
            boot_phases: std::sync::Mutex::new(BTreeMap::new()),
            definition_mirror: std::sync::RwLock::new(None),
        }
    }

    /// A single in-memory shard for partition 0 — the trivial (single-partition /
    /// test) case.
    // expect_used: opening an in-memory SQLite read store cannot fail in practice
    // (no file I/O); a failure here is a broken SQLite build, surfaced loudly.
    #[allow(
        clippy::expect_used,
        reason = "in-memory SQLite open is infallible in practice"
    )]
    pub fn single_in_memory() -> Self {
        Self::from_shards(vec![(
            0,
            Arc::new(ReadStore::open(None).expect("open in-memory read store")),
        )])
    }

    /// In-memory shards, one per partition in `owned`.
    // expect_used: opening an in-memory SQLite read store cannot fail in practice
    // (no file I/O); a failure here is a broken SQLite build, surfaced loudly.
    #[allow(
        clippy::expect_used,
        reason = "in-memory SQLite open is infallible in practice"
    )]
    pub fn in_memory_partitions(owned: &[u64]) -> Self {
        let shards = owned
            .iter()
            .map(|&p| {
                (
                    p,
                    Arc::new(ReadStore::open(None).expect("open in-memory read store")),
                )
            })
            .collect();
        Self::from_shards(shards)
    }

    /// The current shard set: one consistent snapshot, so positional slots
    /// never mix two shard sets.
    fn topo(&self) -> Arc<ShardTopology> {
        Arc::clone(&self.topo.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// A model for the reads of one request: the shards and the definition
    /// mirror held now, whichever are added, replaced or removed later. It has
    /// no staged boot state.
    pub fn fixed(&self) -> Self {
        let mirror = self
            .definition_mirror
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Self {
            topo: std::sync::RwLock::new(self.topo()),
            boot_redelivery: std::sync::Mutex::default(),
            boot_deferred_entries: std::sync::Mutex::default(),
            boot_phases: std::sync::Mutex::default(),
            definition_mirror: std::sync::RwLock::new(mirror),
        }
    }

    /// Adds a shard for partition `pid` at runtime (ADR 0072, #3732): a
    /// promoted observer starts projecting every partition it now leads.
    /// Returns `false` (and changes nothing) when the model already holds a
    /// shard for `pid`. Once a model holds a shard, definition reads come
    /// from its shards rather than the observer definition mirror.
    pub fn add_shard(&self, pid: u64, store: Arc<ReadStore>) -> bool {
        let mut guard = self.topo.write().unwrap_or_else(|e| e.into_inner());
        if guard.slot_by_partition.contains_key(&pid) {
            return false;
        }
        let mut shards = guard.shards.clone();
        let mut slot_by_partition = guard.slot_by_partition.clone();
        let mut export_signals = guard.export_signals.clone();
        slot_by_partition.insert(pid, shards.len());
        shards.push(store);
        export_signals.insert(pid, Arc::new(ExportSignals::default()));
        *guard = Arc::new(ShardTopology {
            shards,
            slot_by_partition,
            export_signals,
        });
        true
    }

    /// Swaps partition `pid`'s shard for `store` (#3732 review: a promoted
    /// projection rebound to a rebuilt engine actor), with fresh exporter
    /// signals for the new exporter thread. Returns the replaced shard, or
    /// `None` (and changes nothing) when the model holds no shard for `pid`.
    pub fn replace_shard(&self, pid: u64, store: Arc<ReadStore>) -> Option<Arc<ReadStore>> {
        let mut guard = self.topo.write().unwrap_or_else(|e| e.into_inner());
        let idx = *guard.slot_by_partition.get(&pid)?;
        let mut shards = guard.shards.clone();
        let old = std::mem::replace(shards.get_mut(idx)?, store);
        let mut export_signals = guard.export_signals.clone();
        export_signals.insert(pid, Arc::new(ExportSignals::default()));
        *guard = Arc::new(ShardTopology {
            shards,
            slot_by_partition: guard.slot_by_partition.clone(),
            export_signals,
        });
        Some(old)
    }

    /// Removes partition `pid`'s shard (#3732 review: a promoted projection
    /// whose partition this node no longer leads, so no exporter feeds it and
    /// its rows must stop answering reads and searches). Returns the removed
    /// shard, or `None` (and changes nothing) when the model holds none.
    pub fn remove_shard(&self, pid: u64) -> Option<Arc<ReadStore>> {
        let mut guard = self.topo.write().unwrap_or_else(|e| e.into_inner());
        let idx = *guard.slot_by_partition.get(&pid)?;
        let mut shards = guard.shards.clone();
        let old = Arc::clone(shards.get(idx)?);
        // A shard serving other partitions too stays in place.
        let shared = guard
            .slot_by_partition
            .iter()
            .any(|(&p, &i)| p != pid && i == idx);
        if !shared {
            shards.remove(idx);
        }
        let slot_by_partition = guard
            .slot_by_partition
            .iter()
            .filter(|&(&p, _)| p != pid)
            .map(|(&p, &i)| (p, if !shared && i > idx { i - 1 } else { i }))
            .collect();
        let mut export_signals = guard.export_signals.clone();
        export_signals.remove(&pid);
        *guard = Arc::new(ShardTopology {
            shards,
            slot_by_partition,
            export_signals,
        });
        Some(old)
    }

    /// The shards paired with their global partition ids, for wiring exporter
    /// threads and gathering per-partition compaction watermarks.
    pub fn shards(&self) -> Vec<(u64, Arc<ReadStore>)> {
        let topo = self.topo();
        let mut out = vec![None; topo.shards.len()];
        for (&pid, &idx) in &topo.slot_by_partition {
            out[idx] = Some((pid, Arc::clone(&topo.shards[idx])));
        }
        out.into_iter().flatten().collect()
    }

    /// Partition `pid`'s exporter signals (#3448); `None` for a partition this
    /// model holds no shard for.
    pub fn export_signals(&self, pid: u64) -> Option<Arc<ExportSignals>> {
        self.topo().export_signals.get(&pid).cloned()
    }

    /// Removes from `collected` every partition whose shard has a held suffix
    /// pending (#3448), so an orphan sweep never judges rows that lag behind
    /// events the exporting gate still holds.
    pub fn exclude_held_suffix(&self, collected: &mut std::collections::BTreeSet<u64>) {
        let topo = self.topo();
        collected.retain(|pid| {
            !topo
                .export_signals
                .get(pid)
                .is_some_and(|s| s.held_suffix_pending())
        });
    }

    /// Stages `tail` for redelivery through partition `pid`'s projection sink
    /// (#2634). Empty tails are ignored.
    pub fn stage_boot_redelivery(&self, pid: u64, tail: Vec<Event>) {
        if tail.is_empty() {
            return;
        }
        if tail
            .iter()
            .any(|e| matches!(e, Event::RaftEntryApplied { .. }))
        {
            self.boot_deferred_entries
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(pid);
        }
        self.boot_redelivery
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(pid)
            .or_default()
            .extend(tail);
    }

    /// The partitions whose boot left Raft entries to the exporter: their
    /// stores were behind the engine when the server started (#4603).
    pub fn partitions_with_deferred_entries(&self) -> std::collections::BTreeSet<u64> {
        self.boot_deferred_entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Takes (and clears) partition `pid`'s staged boot-redelivery tail.
    pub fn take_boot_redelivery(&self, pid: u64) -> Vec<Event> {
        self.boot_redelivery
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&pid)
            .unwrap_or_default()
    }

    /// Stages phase changes to apply inside partition `pid`'s boot tail
    /// (#3430 review). Call before [`Self::stage_boot_redelivery`] stages the
    /// tail they index into; empty lists are ignored.
    pub fn stage_boot_phases(&self, pid: u64, phases: BootPhases) {
        if phases.is_empty() {
            return;
        }
        self.boot_phases
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(pid)
            .or_default()
            .extend(phases);
    }

    /// Takes (and clears) partition `pid`'s staged boot-tail phase changes.
    pub fn take_boot_phases(&self, pid: u64) -> BootPhases {
        self.boot_phases
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&pid)
            .unwrap_or_default()
    }

    /// Number of shards (owned partitions).
    pub fn shard_count(&self) -> usize {
        self.topo().shards.len()
    }

    /// One bounded pass of the archived-correlation orphan GC (#2291) over
    /// every local shard: each shard scans at most `limit` archived instance
    /// keys from its entry in `cursors` (indexed like [`Self::shards`], resized
    /// as needed) and deletes the archived rows whose instance its OWNING shard
    /// reports provably absent ([`ReadStore::instances_provably_absent`]). A key
    /// owned by a partition this node does not host is never provable here, so
    /// its row is kept. Each shard reads up to `max_pages` pages per pass and
    /// stops early once its sweep wraps (cursor back to the start), so a pass
    /// keeps pace with archive growth of up to `limit * max_pages` instances
    /// per interval and older rows are revisited every sweep (#2291 review).
    /// Locks are taken per page, never across pages. Returns the rows
    /// deleted; a shard error is logged and that shard is retried from its
    /// cursor on the next pass.
    pub fn gc_orphaned_archived_correlations(
        &self,
        cursors: &mut Vec<Option<CorrelationGcCursor>>,
        limit: usize,
        max_pages: usize,
    ) -> usize {
        cursors.resize(self.topo().shards.len(), None);
        let mut deleted = 0;
        for (shard, cursor) in self.topo().shards.iter().zip(cursors.iter_mut()) {
            for _ in 0..max_pages {
                let page = self.gc_shard_page(shard, *cursor, limit);
                match page {
                    Ok(page) => {
                        deleted += page.deleted;
                        *cursor = page.next;
                        if cursor.is_none() {
                            break;
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            "archived-correlation orphan GC failed on a shard (#2291); retrying next pass"
                        );
                        break;
                    }
                }
            }
        }
        deleted
    }

    fn gc_shard_page(
        &self,
        shard: &ReadStore,
        cursor: Option<CorrelationGcCursor>,
        limit: usize,
    ) -> rusqlite::Result<CorrelationGcPage> {
        shard.gc_orphaned_archived_correlations(cursor, limit, |keys| {
            // One batched query per owning shard (not per key), with verdicts
            // written back in the page's original order. Unrouted keys and a
            // short owner answer stay `false` (fail closed: keep the row).
            let mut out = vec![false; keys.len()];
            let topo = self.topo();
            let mut groups: BTreeMap<usize, (Vec<usize>, Vec<Key>)> = BTreeMap::new();
            for (i, &k) in keys.iter().enumerate() {
                if let Some(&slot) = topo.slot_by_partition.get(&partition_of(k)) {
                    let g = groups.entry(slot).or_default();
                    g.0.push(i);
                    g.1.push(k);
                }
            }
            for (slot, (idx, ks)) in groups {
                let verdicts = topo.shards[slot].instances_provably_absent(&ks)?;
                for (i, v) in idx.into_iter().zip(verdicts) {
                    out[i] = v;
                }
            }
            Ok(out)
        })
    }

    /// Moves every shard's completed / canceled jobs that ended at or before
    /// `cutoff_ms` to its cold jobs table (#3979), in batches of at most
    /// `batch` (one short write transaction each) and at most `max_batches`
    /// per shard per call, pausing between batches as
    /// [`ColdJobPacing::pause_after`] says (#4322) so reads queued on the
    /// shard's connection get it between two batches. Returns the jobs moved;
    /// a shard error is logged and that shard is retried on the next call.
    pub fn archive_cold_jobs(&self, cutoff_ms: u64, batch: usize, max_batches: usize) -> usize {
        self.archive_cold_jobs_paced(cutoff_ms, batch, max_batches, |d| {
            std::thread::sleep(d);
        })
        .moved
    }

    /// [`Self::archive_cold_jobs`] with the between-batch pause injected
    /// (#4322): `pause` runs after every full batch that another batch on the
    /// same shard follows, with no shard lock held, and receives the pause
    /// [`ColdJobPacing::pause_after`] computed from the batch's duration.
    /// `backlog` in the result is true when a shard still had full batches
    /// when it hit `max_batches`, i.e. a later pass has more to move;
    /// `failed` is true when a shard's archival errored, so its remaining
    /// work is unknown.
    pub fn archive_cold_jobs_paced(
        &self,
        cutoff_ms: u64,
        batch: usize,
        max_batches: usize,
        mut pause: impl FnMut(std::time::Duration),
    ) -> ColdJobPass {
        let mut pass = ColdJobPass::default();
        for shard in &self.topo().shards {
            let mut full = false;
            for i in 0..max_batches {
                if i > 0 {
                    pause(ColdJobPacing::DEFAULT.pause_after(pass.last_batch));
                }
                let started = std::time::Instant::now();
                match shard.archive_cold_jobs(cutoff_ms, batch) {
                    Ok(n) => {
                        pass.last_batch = started.elapsed();
                        pass.moved = pass.moved.saturating_add(n);
                        full = n >= batch && batch > 0;
                        if !full {
                            break;
                        }
                    }
                    Err(e) => {
                        full = false;
                        pass.failed = true;
                        tracing::warn!(error = %e, "cold-job archival failed (#3979); retried next pass");
                        break;
                    }
                }
            }
            if full {
                pass.backlog = true;
            }
        }
        pass
    }

    /// Fixes every shard's archived-correlation GC floor (#2291) — the durable
    /// upgrade boundary. Call only after boot catch-up, so pre-upgrade rows a
    /// lagging catch-up archived are protected. A failure is logged and leaves
    /// that shard's GC fail-closed until the next boot.
    pub fn establish_correlation_gc_floors(&self) {
        for shard in &self.topo().shards {
            if let Err(e) = shard.establish_correlation_gc_floor() {
                tracing::warn!(
                    error = %e,
                    "failed to establish the archived-correlation GC floor (#2291); \
                     the GC deletes nothing on this shard until it is established"
                );
            }
        }
    }

    /// The shard owning `key`'s partition, when this node holds it: where
    /// `key`'s instance (and its correlation snapshots, #2045) project.
    pub fn shard_for(&self, key: Key) -> Option<Arc<ReadStore>> {
        let topo = self.topo();
        topo.slot_by_partition
            .get(&partition_of(key))
            .and_then(|&i| topo.shards.get(i).cloned())
    }

    // --- point lookups: route to the key's owning partition shard ---

    /// Routes [`ReadStore::try_parent_process_instance_key_any`] (live +
    /// archive ancestry, #1948) to the key's owning shard.
    pub fn try_parent_process_instance_key_any(&self, key: Key) -> rusqlite::Result<Option<Key>> {
        match self.shard_for(key) {
            Some(shard) => shard.try_parent_process_instance_key_any(key),
            None => Ok(None),
        }
    }

    /// Routes [`ReadStore::try_process_instance_any`] (live + terminal
    /// archive, #1948) to the key's owning shard.
    pub fn try_process_instance_any(
        &self,
        key: Key,
    ) -> rusqlite::Result<Option<ProcessInstanceRow>> {
        match self.shard_for(key) {
            Some(shard) => shard.try_process_instance_any(key),
            None => Ok(None),
        }
    }

    pub fn process_instance(&self, key: Key) -> Option<ProcessInstanceRow> {
        self.shard_for(key)?.process_instance(key)
    }

    /// Routes [`ReadStore::try_is_instance_history_deleted`] (#1783) to the
    /// key's owning shard. `None` when no local shard owns the key: its
    /// deletion state lives on the owning node and is *unknown* here, never
    /// "not deleted" (#2717).
    pub fn try_is_instance_history_deleted(&self, key: Key) -> rusqlite::Result<Option<bool>> {
        match self.shard_for(key) {
            Some(shard) => shard.try_is_instance_history_deleted(key).map(Some),
            None => Ok(None),
        }
    }

    /// Whether this node holds partition `pid`'s read-model shard, and with it
    /// that partition's deletion tombstones (#2717).
    pub fn owns_partition(&self, pid: u64) -> bool {
        self.topo().slot_by_partition.contains_key(&pid)
    }

    /// Routes [`ReadStore::try_instance_history_deletion_covers`] (#2715,
    /// #3046) to `key`'s owning shard: whether that shard's tombstones cover
    /// the history archive record of `key` at manifest entry `archived_seq`. A key no local shard owns has no
    /// tombstones here to be incomplete.
    pub fn try_instance_history_deletion_covers(
        &self,
        key: Key,
        archived_seq: u64,
    ) -> rusqlite::Result<bool> {
        match self.shard_for(key) {
            Some(shard) => shard.try_instance_history_deletion_covers(archived_seq),
            None => Ok(true),
        }
    }

    /// Records each owned shard's pending deletion-coverage boundary (#3046)
    /// from the archive manifest entry counts a cold read observed in full
    /// (partition -> entries). A shard whose boundary is already known, or
    /// was started by an older build, is left as is. Best effort: a failed
    /// write leaves the boundary pending (fail closed) and is logged.
    pub fn record_instance_history_deletion_boundaries(
        &self,
        manifest_entries: &BTreeMap<u64, u64>,
    ) {
        for (pid, entries) in manifest_entries {
            let Some(shard) = self.shard_for_partition(*pid) else {
                continue;
            };
            match shard.record_instance_history_deletion_boundary(*entries) {
                Ok(true) => tracing::info!(
                    partition = pid,
                    entries,
                    "history deletion coverage: append-order boundary recorded"
                ),
                Ok(false) => {}
                Err(e) => tracing::warn!(
                    partition = pid,
                    "history deletion coverage: recording the boundary failed: {e}"
                ),
            }
        }
    }

    /// Fallible twin of [`Self::process_instance`]: routes to the key's owning
    /// shard and propagates a query error (e.g. a runtime `SQLITE_IOERR` on a
    /// file-backed read) instead of taking the infallible wrapper's fail-fast
    /// panic. Request handlers that can surface a 500 use this (#1357).
    pub fn try_process_instance(&self, key: Key) -> rusqlite::Result<Option<ProcessInstanceRow>> {
        match self.shard_for(key) {
            Some(shard) => shard.try_process_instance(key),
            None => Ok(None),
        }
    }

    /// Resolves the `rootProcessInstanceKey` for `key` by walking the
    /// `parentProcessInstanceKey` chain to the top-level ancestor (C8 parity,
    /// issue #977).
    ///
    /// A top-level instance (no parent) roots to its own key. A call-activity
    /// child — however deeply nested — roots to the top-level process instance
    /// that started the whole tree. This node's point lookups route per key, so
    /// the walk would cross partitions transparently were an ancestor on another
    /// local shard; in practice a call-activity hierarchy is partition-co-located
    /// (the engine mints a child on its parent's partition), so the whole chain
    /// resolves within one shard.
    ///
    /// Delegates to the shared [`resolve_root_process_instance_key`] so the
    /// gateway, the single-partition [`ReadStore`] and the `engine-wasm`
    /// `TestEngine` all resolve roots with the identical algorithm (no drift);
    /// best-effort boundaries and the cycle-guarding visited set are documented
    /// there.
    pub fn root_process_instance_key(&self, key: Key) -> Key {
        resolve_root_process_instance_key(key, |k| self.process_instance(k))
    }

    pub fn incident(&self, key: Key) -> Option<IncidentRow> {
        self.shard_for(key)?.incident(key)
    }

    pub fn element_instance(&self, key: Key) -> Option<ElementInstanceRow> {
        self.shard_for(key)?.element_instance(key)
    }

    pub fn variable(&self, key: Key) -> Option<VariableRow> {
        self.shard_for(key)?.variable(key)
    }

    pub fn instance_variables(&self, instance_key: Key) -> Vec<VariableRow> {
        self.shard_for(instance_key)
            .map(|s| s.instance_variables(instance_key))
            .unwrap_or_default()
    }

    /// The BPMN ids of the sequence flows one process instance took (#3241),
    /// each with the process it was taken under (#2704), routed to its
    /// owning shard.
    pub fn sequence_flow_ids_taken(&self, instance_key: Key) -> Vec<TakenFlow<String>> {
        self.shard_for(instance_key)
            .map(|s| s.sequence_flow_ids_taken(instance_key))
            .unwrap_or_default()
    }

    /// The distinct `(source, target)` element-id pairs of the sequence flows
    /// one process instance took by a legacy event without a flow id (#3206),
    /// routed to its owning shard.
    pub fn sequence_flows_taken(&self, instance_key: Key) -> Vec<TakenFlow<(String, String)>> {
        self.shard_for(instance_key)
            .map(|s| s.sequence_flows_taken(instance_key))
            .unwrap_or_default()
    }

    /// The `Active` element instances for one process instance, routed to the
    /// instance's owning shard and selected by the `instance_key` index.
    pub fn active_element_instances(&self, instance_key: Key) -> Vec<ElementInstanceRow> {
        self.shard_for(instance_key)
            .map(|s| s.active_element_instances(instance_key))
            .unwrap_or_default()
    }

    // --- definitions: replicated to every owned partition under the same key ---
    //
    // Every partition's log delivers every deployment (#2284), so each owned
    // shard projects the same definition rows under the same key. A listing
    // is the key-deduplicated UNION across shards: concatenating repeats each
    // row once per owned partition (inflated totals), and reading only the
    // first non-empty shard misses a definition a lagging shard has not
    // applied yet.

    /// Replaces the observer definition mirror (ADR 0072, #3620) with a
    /// store holding exactly `events` (deployment events). Rebuilt whole, so a
    /// deleted definition disappears with the next rebuild. A no-op on a node
    /// that owns shards: its shards already project every definition.
    pub fn replace_definition_mirror(&self, events: &[Event]) -> rusqlite::Result<()> {
        if !self.topo().shards.is_empty() {
            return Ok(());
        }
        let store = ReadStore::open(None)?;
        let refs: Vec<&Event> = events.iter().collect();
        store.export(&refs)?;
        *self
            .definition_mirror
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(store));
        Ok(())
    }

    /// The stores definition reads consult: every owned shard, or — on a
    /// shard-less observer — its definition mirror.
    fn definition_shards(&self) -> Vec<Arc<ReadStore>> {
        if !self.topo().shards.is_empty() {
            return self.topo().shards.clone();
        }
        self.definition_mirror
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn process_definitions(&self) -> Vec<ProcessDefinitionRow> {
        let mut rows = union_by_key(
            &self.definition_shards(),
            |s| s.process_definitions(),
            |r| r.key,
        );
        recompute_process_latest(&mut rows);
        rows
    }

    /// The deployed definitions among `keys`, read in bounded keyed batches on
    /// the definition shards' read connections (no writer lock, no full
    /// definition load). Every shard holds every definition, so a later shard
    /// is asked only for the keys the earlier ones did not know. `is_latest`
    /// is per-shard (the read-connection snapshot of that shard). Absent keys
    /// are missing from the result.
    pub fn process_definitions_by_keys(
        &self,
        keys: &[Key],
    ) -> Result<Vec<ProcessDefinitionRow>, nanobpmn_read_model::query::ReadModelError> {
        let mut missing: std::collections::BTreeSet<Key> = keys.iter().copied().collect();
        let mut out = Vec::with_capacity(missing.len());
        for shard in self.definition_shards() {
            if missing.is_empty() {
                break;
            }
            let ask: Vec<Key> = missing.iter().copied().collect();
            let rows = shard.with_read_conn(|c| {
                nanobpmn_read_model::query::resources::message_subscriptions::process_definitions_by_keys(c, &ask)
            })?;
            for row in rows {
                if missing.remove(&row.key) {
                    out.push(row);
                }
            }
        }
        Ok(out)
    }

    /// Every deployed version of the process ids in `process_ids`, read keyed
    /// by `process_id` on each definition shard's read connection (one
    /// transaction per shard, no full definition load). Rows are the
    /// key-deduplicated union across shards, and `is_latest` is re-derived
    /// over that union: it holds every version of each requested id, so the
    /// per-id maximum is the cross-shard one.
    pub fn process_definitions_by_process_ids(
        &self,
        process_ids: &[String],
    ) -> Result<Vec<ProcessDefinitionRow>, nanobpmn_read_model::query::ReadModelError> {
        if process_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut out = Vec::new();
        for shard in self.definition_shards() {
            let rows = shard.with_read_conn(|c| {
                nanobpmn_read_model::query::resources::process::process_definitions_by_process_ids(
                    c,
                    process_ids,
                )
            })?;
            for row in rows {
                if seen.insert(row.key) {
                    out.push(row);
                }
            }
        }
        recompute_process_latest(&mut out);
        Ok(out)
    }

    /// Every deployed definition when there are at most `cap` of them, or
    /// `None` when the definitions exceed `cap`. Each definition shard is read
    /// on its read connection with a `LIMIT cap + 1` statement, so the read is
    /// bounded by the window, never by the table (#4325). Rows are the
    /// key-deduplicated union with `is_latest` re-derived over it; within the
    /// window that union holds every version, so the per-id maximum is exact.
    pub fn process_definitions_within(
        &self,
        cap: usize,
    ) -> Result<Option<Vec<ProcessDefinitionRow>>, nanobpmn_read_model::query::ReadModelError> {
        let probe = cap.saturating_add(1);
        let mut seen = std::collections::BTreeSet::new();
        let mut out = Vec::new();
        for shard in self.definition_shards() {
            let rows = shard.with_read_conn(|c| {
                nanobpmn_read_model::query::resources::process::process_definitions_window(c, probe)
            })?;
            if rows.len() > cap {
                return Ok(None);
            }
            for row in rows {
                if seen.insert(row.key) {
                    out.push(row);
                }
            }
            if out.len() > cap {
                return Ok(None);
            }
        }
        recompute_process_latest(&mut out);
        Ok(Some(out))
    }

    /// One summary per deployed process id (latest version's key, version and
    /// name, and the version count), aggregated in SQL on each definition
    /// shard and merged by `process_id`, ordered by `process_id`. The merge
    /// keeps the highest latest version; the version count is the distinct
    /// definition keys across shards.
    pub fn process_definition_groups(
        &self,
    ) -> Result<
        Vec<nanobpmn_read_model::query::resources::process::ProcessDefinitionGroupRow>,
        nanobpmn_read_model::query::ReadModelError,
    > {
        use nanobpmn_read_model::query::resources::process::{
            ProcessDefinitionGroupRow, process_definition_groups, process_definition_id_keys,
        };
        let shards = self.definition_shards();
        let multi = shards.len() > 1;
        let mut merged: BTreeMap<String, ProcessDefinitionGroupRow> = BTreeMap::new();
        let mut keys: BTreeMap<String, std::collections::BTreeSet<Key>> = BTreeMap::new();
        for shard in &shards {
            // Summaries and the distinct keys come from ONE read transaction per
            // shard, so a delete or deploy between them cannot pair stale
            // latest metadata with a count from a different snapshot.
            let (groups, id_keys) = shard.with_read_conn(|c| {
                let groups = process_definition_groups(c)?;
                let id_keys = if multi {
                    process_definition_id_keys(c)?
                } else {
                    Vec::new()
                };
                Ok((groups, id_keys))
            })?;
            for (id, key) in id_keys {
                keys.entry(id).or_default().insert(key);
            }
            for row in groups {
                match merged.get_mut(&row.process_id) {
                    None => {
                        merged.insert(row.process_id.clone(), row);
                    }
                    Some(g) => {
                        if row.latest_version > g.latest_version {
                            g.latest_version = row.latest_version;
                            g.latest_key = row.latest_key;
                            g.latest_name = row.latest_name;
                        }
                    }
                }
            }
        }
        // Shard version sets are not nested once a version is deleted while
        // another shard lags ({v1,v2} vs {v2,v3}), so with several shards the
        // count is the distinct keys across all of them, as the key-deduplicated
        // versions listing reports.
        if multi {
            for (id, g) in merged.iter_mut() {
                g.version_count = keys.get(id).map_or(0, |k| k.len() as u64);
            }
        }
        Ok(merged.into_values().collect())
    }

    /// Fetches a single process definition by key across shards (every shard
    /// holds every definition, so the first shard that knows the key answers).
    pub fn process_definition_by_key(&self, key: Key) -> Option<ProcessDefinitionRow> {
        for s in &self.definition_shards() {
            if let Some(row) = s.process_definition_by_key(key) {
                return Some(row);
            }
        }
        None
    }

    pub fn process_definition_xml(&self, key: Key) -> Option<String> {
        for s in &self.definition_shards() {
            if let Some(xml) = s.process_definition_xml(key) {
                return Some(xml);
            }
        }
        None
    }

    /// The XML of definition `key` for resolving retained instance history:
    /// live, else retained at its deletion (#3206 review). Fans out like
    /// [`Self::process_definition_xml`].
    pub fn history_definition_xml(&self, key: Key) -> Option<String> {
        self.definition_shards()
            .iter()
            .find_map(|s| s.history_definition_xml(key))
    }

    pub fn process_definition_start_form_id(&self, key: Key) -> Option<Option<String>> {
        for s in &self.definition_shards() {
            if let Some(row) = s.process_definition_start_form_id(key) {
                return Some(row);
            }
        }
        None
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn decision_requirements(&self) -> Vec<DecisionRequirementsRow> {
        latest_per_id(
            &self.definition_shards(),
            |s| s.decision_requirements(),
            |r| r.drg_id.clone(),
            |r| r.version,
        )
    }

    pub fn decision_requirements_by_key(&self, key: Key) -> Option<DecisionRequirementsRow> {
        for s in &self.definition_shards() {
            if let Some(row) = s.decision_requirements_by_key(key) {
                return Some(row);
            }
        }
        None
    }

    pub fn decision_requirements_xml(&self, key: Key) -> Option<String> {
        for s in &self.definition_shards() {
            if let Some(xml) = s.decision_requirements_xml(key) {
                return Some(xml);
            }
        }
        None
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn decision_definitions(&self) -> Vec<DecisionDefinitionRow> {
        latest_per_id(
            &self.definition_shards(),
            |s| s.decision_definitions(),
            |r| r.decision_id.clone(),
            |r| r.version,
        )
    }

    pub fn decision_definition_by_key(&self, key: Key) -> Option<DecisionDefinitionRow> {
        for s in &self.definition_shards() {
            if let Some(row) = s.decision_definition_by_key(key) {
                return Some(row);
            }
        }
        None
    }

    pub fn decision_definition_xml(&self, key: Key) -> Option<String> {
        for s in &self.definition_shards() {
            if let Some(xml) = s.decision_definition_xml(key) {
                return Some(xml);
            }
        }
        None
    }

    pub fn form_by_key(&self, key: Key) -> Option<FormRow> {
        for s in &self.definition_shards() {
            if let Some(row) = s.form_by_key(key) {
                return Some(row);
            }
        }
        None
    }

    pub fn form_by_id(&self, form_id: &str) -> Option<FormRow> {
        for s in &self.definition_shards() {
            if let Some(row) = s.form_by_id(form_id) {
                return Some(row);
            }
        }
        None
    }

    pub fn resource_by_key(&self, key: Key) -> Option<ResourceRow> {
        for s in &self.definition_shards() {
            if let Some(row) = s.resource_by_key(key) {
                return Some(row);
            }
        }
        None
    }

    pub fn resource_by_key_meta(&self, key: Key) -> Option<ResourceMetaRow> {
        for s in &self.definition_shards() {
            if let Some(row) = s.resource_by_key_meta(key) {
                return Some(row);
            }
        }
        None
    }

    /// Metadata of the generic resources `keys` (#4139), read from every
    /// shard holding definitions (a replicated row is kept once); a key
    /// without a row is skipped.
    pub fn resources_meta_by_keys(&self, keys: &[Key]) -> Vec<ResourceMetaRow> {
        union_by_key(
            &self.definition_shards(),
            |s| s.resources_meta_by_keys(keys),
            |r| r.resource_key,
        )
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn resources_meta(&self) -> Vec<ResourceMetaRow> {
        union_by_key(
            &self.definition_shards(),
            |s| s.resources_meta(),
            |r| r.resource_key,
        )
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn process_instances(&self) -> Vec<ProcessInstanceRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.process_instances())
            .collect()
    }

    /// Routes [`ReadStore::try_process_instances_any`] (live + terminal
    /// archive, #1948) over every shard.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn try_process_instances_any(&self) -> rusqlite::Result<Vec<ProcessInstanceRow>> {
        let mut out = Vec::new();
        for shard in &self.topo().shards {
            out.extend(shard.try_process_instances_any()?);
        }
        Ok(out)
    }

    /// Routes [`ReadStore::try_process_instances_any_matching`] (live +
    /// terminal archive, narrowed by `pushdown`, #4308) over every shard.
    pub fn try_process_instances_any_matching(
        &self,
        pushdown: &RowPushdown,
    ) -> rusqlite::Result<Vec<ProcessInstanceRow>> {
        let mut out = Vec::new();
        for shard in &self.topo().shards {
            out.extend(shard.try_process_instances_any_matching(pushdown)?);
        }
        Ok(out)
    }

    /// Routes [`ReadStore::suspended_among`] over every shard.
    pub fn suspended_among(&self, keys: &[Key]) -> Vec<Key> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.suspended_among(keys))
            .collect()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn jobs(&self) -> Vec<JobRow> {
        self.topo().shards.iter().flat_map(|s| s.jobs()).collect()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn user_tasks(&self) -> Vec<UserTaskRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.user_tasks())
            .collect()
    }

    pub fn user_task(&self, key: Key) -> Option<UserTaskRow> {
        self.topo().shards.iter().find_map(|s| s.user_task(key))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn incidents(&self) -> Vec<IncidentRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.incidents())
            .collect()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn element_instances(&self) -> Vec<ElementInstanceRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.element_instances())
            .collect()
    }

    /// Every projected agent instance across all shards. Filtering, sorting and
    /// pagination are applied by the REST handler (mirroring `element_instances`)
    /// so cross-shard ordering has a single home; the shared read store is the
    /// source of the rows.
    /// Panics on query failure; request handlers use [`Self::try_agent_instances`].
    // expect_used: documented panic-on-query-failure convenience wrapper over the
    // typed `try_agent_instances`; request handlers use the typed variant.
    #[allow(
        clippy::expect_used,
        reason = "documented panicking wrapper over try_agent_instances"
    )]
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn agent_instances(&self) -> Vec<AgentInstanceRow> {
        self.try_agent_instances().expect("query agent_instances")
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn try_agent_instances(&self) -> rusqlite::Result<Vec<AgentInstanceRow>> {
        let mut rows = Vec::new();
        for shard in &self.topo().shards {
            rows.extend(shard.try_agent_instances()?);
        }
        Ok(rows)
    }

    /// Runs `read` over an [`AgentSearchSnapshot`] of every shard (#3398):
    /// each shard's search connection is locked and inside one read
    /// transaction for the whole call, so a search's candidate scan and its
    /// page load read the same commit of each shard.
    pub fn with_agent_search_snapshot<T>(
        &self,
        read: impl FnOnce(&AgentSearchSnapshot<'_, '_>) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let topo = self.topo();
        let guards = topo
            .shards
            .iter()
            .map(|shard| shard.agent_search_guard())
            .collect::<rusqlite::Result<Vec<_>>>()?;
        AgentSearchSnapshot::read(&guards, read)
    }

    /// [`Self::with_agent_search_snapshot`] on a blocking worker, bounded by
    /// `permits`, and cancelled with its caller (#3398): dropping the returned
    /// future (a client disconnect drops its request handler) marks the search
    /// cancelled, so a search still queued for a permit, a blocking worker or
    /// a shard's search connection never runs `read`. A search whose `read`
    /// already started runs to completion. `Ok(None)` means the search was
    /// cancelled; `Err` carries a read failure or a failed blocking task.
    ///
    /// `finish` runs on the same blocking worker AFTER every shard's read
    /// snapshot is released, so CPU-only work on the owned rows `read`
    /// returned (decoding, building the REST result) never keeps a shard's
    /// WAL snapshot pinned (#3657).
    pub async fn agent_search_cancellable<T, U, F, G>(
        self: Arc<Self>,
        permits: &'static tokio::sync::Semaphore,
        read: F,
        finish: G,
    ) -> Result<Option<U>, AgentSearchFailure>
    where
        T: Send + 'static,
        U: Send + 'static,
        F: FnOnce(&AgentSearchSnapshot<'_, '_>) -> rusqlite::Result<T> + Send + 'static,
        G: FnOnce(T) -> U + Send + 'static,
    {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct CancelOnDrop(Arc<AtomicBool>);
        impl Drop for CancelOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        let _cancel = CancelOnDrop(Arc::clone(&cancelled));
        let permit = nanobpmn_read_model::hold::waiting_for("a search permit", permits.acquire())
            .await
            .map_err(|_| AgentSearchFailure::Closed)?;
        // The permit moves into the blocking task, so a cancelled caller still
        // holds it until the blocking work really ends.
        tokio::task::spawn_blocking(nanobpmn_read_model::hold::propagate(move || {
            let _permit = permit;
            if cancelled.load(Ordering::SeqCst) {
                return Ok(None);
            }
            #[cfg(test)]
            tests::signal_past_first_cancel_check(&self);
            self.with_agent_search_snapshot(|snapshot| {
                // Re-checked once every shard's search connection is held:
                // the wait for them is where a queued search spends its time.
                if cancelled.load(Ordering::SeqCst) {
                    return Ok(None);
                }
                read(snapshot).map(Some)
            })
            .map(|read| read.map(finish))
            .map_err(AgentSearchFailure::Read)
        }))
        .await
        .map_err(|_| AgentSearchFailure::Join)?
    }

    /// A single agent instance by its dedicated key, returning the first shard's
    /// match (keys are unique across shards, so at most one shard answers).
    /// Panics on query failure; request handlers use [`Self::try_agent_instance`].
    // expect_used: documented panic-on-query-failure convenience wrapper over the
    // typed `try_agent_instance`; request handlers use the typed variant.
    #[allow(
        clippy::expect_used,
        reason = "documented panicking wrapper over try_agent_instance"
    )]
    pub fn agent_instance(&self, key: Key) -> Option<AgentInstanceRow> {
        self.try_agent_instance(key).expect("query agent_instance")
    }

    pub fn try_agent_instance(&self, key: Key) -> rusqlite::Result<Option<AgentInstanceRow>> {
        for shard in &self.topo().shards {
            if let Some(row) = shard.try_agent_instance(key)? {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }

    /// One agent's history turns whose commit status is in `commit_statuses`,
    /// across all shards. The COMMITTED-only default, every other filter
    /// property, the sort and the paging live in the shared search layer
    /// (`nanobpmn_search::agent`, #2169).
    /// Panics on query failure; request handlers use [`Self::try_agent_history_of`].
    // expect_used: documented panic-on-query-failure convenience wrapper over the
    // typed `try_agent_history_of`; request handlers use the typed variant.
    #[allow(
        clippy::expect_used,
        reason = "documented panicking wrapper over try_agent_history_of"
    )]
    pub fn agent_history_of(
        &self,
        agent_instance_key: Key,
        commit_statuses: &[AgentHistoryCommitStatus],
    ) -> Vec<AgentHistoryRow> {
        self.try_agent_history_of(agent_instance_key, commit_statuses)
            .expect("query agent_history")
    }

    pub fn try_agent_history_of(
        &self,
        agent_instance_key: Key,
        commit_statuses: &[AgentHistoryCommitStatus],
    ) -> rusqlite::Result<Vec<AgentHistoryRow>> {
        let mut rows = Vec::new();
        for shard in &self.topo().shards {
            rows.extend(shard.try_agent_history_of(agent_instance_key, commit_statuses)?);
        }
        Ok(rows)
    }

    /// Every open message subscription across all shards (MESSAGE wait states).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn message_subscriptions(&self) -> Vec<MessageSubscriptionRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.message_subscriptions())
            .collect()
    }

    /// Every message **start event** subscription across all shards (the
    /// definition-scoped `START_EVENT` subscriptions carrying MCP tool metadata,
    /// #1499).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn message_start_subscriptions(&self) -> Vec<MessageStartSubscriptionRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.message_start_subscriptions())
            .collect()
    }

    /// Every open timer / signal / conditional wait across all shards
    /// (TIMER / SIGNAL / CONDITION wait states).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn event_waits(&self) -> Vec<EventWaitRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.event_waits())
            .collect()
    }

    /// The JOB / USER_TASK / MESSAGE / event wait sources and element
    /// instances of ONE process instance (#3206 review), each selected by its
    /// `instance_key` index on every shard — so per-instance wait polling
    /// costs O(that instance's rows), not O(all retained history).
    pub fn jobs_of_instance(&self, key: Key) -> Vec<JobRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.jobs_of_instance(key))
            .collect()
    }

    /// The call-activity children of `parent` on every shard (#3643): a
    /// child can be projected on a different shard than its parent, so the
    /// one-step walk fans out like the other instance-scoped readers.
    pub fn child_process_instance_keys(&self, parent: Key) -> Vec<Key> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.child_process_instance_keys(parent))
            .collect()
    }

    pub fn user_tasks_of_instance(&self, key: Key) -> Vec<UserTaskRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.user_tasks_of_instance(key))
            .collect()
    }

    pub fn element_instances_of_instance(&self, key: Key) -> Vec<ElementInstanceRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.element_instances_of_instance(key))
            .collect()
    }

    pub fn message_subscriptions_of_instance(&self, key: Key) -> Vec<MessageSubscriptionRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.message_subscriptions_of_instance(key))
            .collect()
    }

    pub fn event_waits_of_instance(&self, key: Key) -> Vec<EventWaitRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.event_waits_of_instance(key))
            .collect()
    }

    /// The first `q.limit` open wait states after `q.after` across every
    /// shard (#3756): each shard's keyset page (O(page) index entries, on its
    /// pooled read connection), merged in the shared page order, plus the
    /// source rows read across every shard, summed **before** the pages are
    /// merged and truncated (#3830), so the count is the real read
    /// amplification.
    pub fn open_waits_page_counted(
        &self,
        q: &OpenWaitQuery<'_>,
    ) -> Result<(Vec<OpenWait>, usize), nanobpmn_read_model::query::ReadModelError> {
        let mut pages = Vec::with_capacity(self.topo().shards.len());
        let mut foreign = std::collections::BTreeSet::new();
        let mut read = 0usize;
        for shard in &self.topo().shards {
            // The row budget is shared across the shards (#3835): each shard
            // reads only what the earlier shards left of it.
            let shard_q = OpenWaitQuery {
                max_read: q.max_read.saturating_sub(read),
                ..*q
            };
            let (page, n) = shard
                .open_waits_page_counted(&shard_q)
                .map_err(|e| match e {
                    nanobpmn_read_model::query::ReadModelError::RowBudgetExceeded { .. } => {
                        nanobpmn_read_model::query::ReadModelError::RowBudgetExceeded {
                            budget: q.max_read,
                        }
                    }
                    e => e,
                })?;
            read = read.saturating_add(n);
            foreign.extend(self.foreign_waits(shard, &page));
            pages.push(page);
        }
        let waits = merge_open_wait_pages(pages, q.limit);
        Ok((self.identify_foreign_waits(waits, &foreign)?, read))
    }

    /// The order keys of the waits in `page`, read on `shard`, whose instance
    /// another shard of this node owns: a MESSAGE wait is held on the message
    /// partition. An instance `shard` itself owns but did not project is not
    /// one: re-reading it would pair the row with a later snapshot.
    fn foreign_waits(&self, shard: &Arc<ReadStore>, page: &[OpenWait]) -> Vec<(Key, Key)> {
        page.iter()
            .filter(|w| w.process_id.is_none())
            .filter(|w| {
                self.shard_for(w.instance_key())
                    .is_some_and(|owner| !Arc::ptr_eq(&owner, shard))
            })
            .map(OpenWait::order_key)
            .collect()
    }

    /// `waits` with the process and element of the `foreign` ones (#4136
    /// review), both read in one snapshot of the instance's owning shard, so
    /// a migration cannot pair the ids of two processes. A foreign wait whose
    /// element that shard does not hold reports its own element id, which no
    /// snapshot ties to the instance's process: it stays unattributed, so
    /// only a caller who may read every process sees it (ruling R9358).
    fn identify_foreign_waits(
        &self,
        waits: Vec<OpenWait>,
        foreign: &std::collections::BTreeSet<(Key, Key)>,
    ) -> Result<Vec<OpenWait>, nanobpmn_read_model::query::ReadModelError> {
        if foreign.is_empty() {
            return Ok(waits);
        }
        let mut out = Vec::with_capacity(waits.len());
        let mut by_partition: BTreeMap<u64, Vec<OpenWait>> = BTreeMap::new();
        for w in waits {
            if foreign.contains(&w.order_key()) {
                by_partition
                    .entry(partition_of(w.instance_key()))
                    .or_default()
                    .push(w);
            } else {
                out.push(w);
            }
        }
        for (partition, mut waits) in by_partition {
            if let Some(owner) = self.shard_for_partition(partition) {
                owner.identify_open_waits(&mut waits)?;
                for w in &mut waits {
                    w.unattributed = w.element.is_none();
                }
            }
            out.extend(waits);
        }
        out.sort_by_key(OpenWait::order_key);
        Ok(out)
    }

    /// Every open wait state of `kinds` (of one `instance`, or all) across
    /// every shard, plus the source rows read.
    pub fn all_open_waits_counted(
        &self,
        kinds: OpenWaitKinds,
        instance: Option<Key>,
    ) -> Result<(Vec<OpenWait>, usize), nanobpmn_read_model::query::ReadModelError> {
        let mut pages = Vec::new();
        let mut foreign = std::collections::BTreeSet::new();
        let mut read = 0usize;
        for shard in &self.topo().shards {
            let (page, n) = shard.all_open_waits_counted(kinds, instance)?;
            read = read.saturating_add(n);
            foreign.extend(self.foreign_waits(shard, &page));
            pages.push(page);
        }
        let waits = merge_open_wait_pages(pages, usize::MAX);
        Ok((self.identify_foreign_waits(waits, &foreign)?, read))
    }

    /// How many per-source reads one page of `q` fans out to across every
    /// shard (#3835 review): [`OpenWaitQuery::fan_out`] per shard.
    pub fn open_waits_fan_out(&self, q: &OpenWaitQuery<'_>) -> usize {
        q.fan_out().saturating_mul(self.topo().shards.len())
    }

    /// How many open wait-state rows `instances` / `kinds` select across
    /// every shard (#3756), bounded by `cap` (#3835): the exact total when it
    /// is at most `cap`, otherwise `(cap, true)`. Each shard counts at most
    /// the entries the cap still leaves.
    pub fn count_open_waits(
        &self,
        instances: Option<&[Key]>,
        kinds: OpenWaitKinds,
        cap: u64,
    ) -> Result<(u64, bool), nanobpmn_read_model::query::ReadModelError> {
        let mut total = 0u64;
        for shard in &self.topo().shards {
            let (n, more) = shard.count_open_waits(instances, kinds, cap.saturating_sub(total))?;
            total = total.saturating_add(n);
            if more {
                return Ok((cap, true));
            }
        }
        Ok((total, false))
    }

    /// Every correlated (historical) message subscription across all shards.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn correlated_message_subscriptions(&self) -> Vec<CorrelatedMessageSubscriptionRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.correlated_message_subscriptions())
            .collect()
    }

    /// Every consumption-time correlation definition snapshot across all
    /// shards (#2045): `(message_key, subscription_key, process_definition_key)`.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn message_correlation_definitions(&self) -> Vec<(Key, Key, String)> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.message_correlation_definitions())
            .collect()
    }

    /// The read-model shard of partition `pid`, if this node holds it.
    pub fn shard_for_partition(&self, pid: u64) -> Option<Arc<ReadStore>> {
        let topo = self.topo();
        topo.slot_by_partition
            .get(&pid)
            .and_then(|&slot| topo.shards.get(slot).cloned())
    }

    /// Every audit-log entry (#2705) across all shards, keyed globally: a
    /// shard-local key is composed with the shard's partition, so keys never
    /// collide across shards and [`audit_log`](Self::audit_log) can route.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn audit_logs(&self) -> Vec<nanobpmn_read_model::AuditLogRow> {
        self.shards()
            .into_iter()
            .flat_map(|(pid, s)| globalise(pid, s.audit_logs()))
            .collect()
    }

    /// Records the `FAIL` audit entry (#2815) of a `command_kind` command the
    /// gateway refused before any engine saw it (a deployment whose resources
    /// do not parse, or that is too large to replicate). Such a refusal has no
    /// owning partition, so it lands in the deployment partition's shard when
    /// this node holds it, else in this node's first shard: like every `FAIL`
    /// entry, it is kept by the node that refused the command. Returns whether
    /// an entry was written.
    pub fn record_gateway_audit_rejection(
        &self,
        command_kind: &str,
        caller: &nanobpmn_engine_core::CallerClaims,
        now_ms: u64,
    ) -> bool {
        let shard = self
            .shard_for_partition(0)
            .or_else(|| self.topo().shards.first().map(Arc::clone));
        shard.is_some_and(|s| {
            s.record_audit_failure(
                command_kind,
                nanobpmn_read_model::audit_log::AuditFacts::default(),
                caller,
                None,
                now_ms,
            )
        })
    }

    /// The audit entries of one user task, across all shards.
    pub fn audit_logs_for_user_task(
        &self,
        user_task_key: Key,
    ) -> Vec<nanobpmn_read_model::AuditLogRow> {
        self.shards()
            .into_iter()
            .flat_map(|(pid, s)| globalise(pid, s.audit_logs_for_user_task(user_task_key)))
            .collect()
    }

    /// The audit entries of `keys` (global keys, #4138), each read from its
    /// partition's shard; a key without an entry is skipped.
    pub fn audit_logs_by_keys(&self, keys: &[Key]) -> Vec<nanobpmn_read_model::AuditLogRow> {
        let mut by_partition: std::collections::BTreeMap<u64, Vec<u64>> =
            std::collections::BTreeMap::new();
        for k in keys {
            by_partition
                .entry(nanobpmn_engine_core::partition_of(*k))
                .or_default()
                .push(nanobpmn_engine_core::local_of(*k));
        }
        let mut out = Vec::with_capacity(keys.len());
        for (pid, local) in by_partition {
            if let Some(shard) = self.shard_for_partition(pid) {
                out.extend(globalise(pid, shard.audit_logs_by_keys(&local)));
            }
        }
        out
    }

    /// One audit entry by its global key.
    pub fn audit_log(&self, key: Key) -> Option<nanobpmn_read_model::AuditLogRow> {
        let pid = nanobpmn_engine_core::partition_of(key);
        let shard = self.shard_for_partition(pid)?;
        let row = shard.audit_log(nanobpmn_engine_core::local_of(key))?;
        globalise(pid, vec![row]).into_iter().next()
    }

    /// Every decision-instance row across all shards. Decision instances live in
    /// the shard of their owning process instance (routed by `max_key`), so a
    /// full listing must concatenate across shards.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn decision_instances(&self) -> Vec<DecisionInstanceRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.decision_instances())
            .collect()
    }

    /// A single decision-instance by its store-minted `decision_instance_key`
    /// (#3871). The key is unique only within one shard's store, so the query
    /// layer pages by it only on a single-shard node; this answers the first
    /// shard holding it.
    pub fn decision_instance_by_instance_key(&self, key: i64) -> Option<DecisionInstanceRow> {
        self.topo()
            .shards
            .iter()
            .find_map(|s| s.decision_instance_by_instance_key(key))
    }

    /// A single decision-instance by its composite `<key>-<idx>` id. The row is
    /// keyed by a string (not a partition-encoding numeric key), so its shard is
    /// unknown — scan every shard for the first match.
    pub fn decision_instance(&self, eval_instance_key: &str) -> Option<DecisionInstanceRow> {
        for s in &self.topo().shards {
            if let Some(row) = s.decision_instance(eval_instance_key) {
                return Some(row);
            }
        }
        None
    }

    /// Every decision-instance row for a `decision_evaluation_key`, concatenated
    /// across shards (the evaluation's rows live in a single shard, but which one
    /// is unknown from the key alone).
    pub fn decision_instances_by_evaluation_key(
        &self,
        decision_evaluation_key: Key,
    ) -> Vec<DecisionInstanceRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.decision_instances_by_evaluation_key(decision_evaluation_key))
            .collect()
    }

    /// The distinct decision evaluation keys evaluated from
    /// `decision_requirements_key` across shards, ascending (#2478): each
    /// shard answers through its index, never a decision-table scan.
    pub fn decision_evaluation_keys_by_requirements(
        &self,
        decision_requirements_key: Key,
    ) -> Vec<Key> {
        let keys: std::collections::BTreeSet<Key> = self
            .topo()
            .shards
            .iter()
            .flat_map(|s| s.decision_evaluation_keys_by_requirements(decision_requirements_key))
            .collect();
        keys.into_iter().collect()
    }

    /// Archive-aware [`Self::decision_instances_by_evaluation_key`] across
    /// shards (#2478 review); any shard's archive-read failure fails the call.
    pub fn try_decision_instances_by_evaluation_key(
        &self,
        decision_evaluation_key: Key,
    ) -> rusqlite::Result<Vec<DecisionInstanceRow>> {
        let mut out = Vec::new();
        for s in &self.topo().shards {
            out.extend(s.try_decision_instances_by_evaluation_key(decision_evaluation_key)?);
        }
        Ok(out)
    }

    /// Visits every decision instance, live and archived, across shards
    /// (#4310): each row is handed to `visit` as it is read, never
    /// collected, so a reduction over the decision history holds only its
    /// own state. Any shard's read failure fails the call.
    pub fn try_visit_decision_instances_with_archive(
        &self,
        visit: &mut dyn FnMut(DecisionInstanceRow),
    ) -> rusqlite::Result<()> {
        for s in &self.topo().shards {
            s.try_visit_decision_instances_with_archive(visit)?;
        }
        Ok(())
    }

    /// The rows of `resource` matching `predicates` and `keep` (#4310): a
    /// query-layer read (ADR 0073) of each shard — or, with `definitions`,
    /// of each definition shard, which on a shard-less observer is its
    /// definition mirror — in key order and in chunks, phase 2 `fetch`ing
    /// only the matched keys. `keep` is the caller's residual (its full
    /// matcher and read scope): only rows it keeps count toward `cap`, so a
    /// filter form SQL does not express, or a restricted caller, never
    /// exhausts the cap on rows it then discards. Each shard keeps at most
    /// `cap` rows and scans at most [`MATCHING_SCAN_FACTOR`]` × cap`; the
    /// flag reports that more match (or the scan bound was hit). The kept
    /// rows of all shards are returned: the caller reconciles and counts
    /// them. It backs the in-memory search fallbacks (a sort the layer does
    /// not page, an offset, a restricted caller), so they read what the
    /// filter selects, bounded, never a whole table.
    fn select_matching_rows<T>(
        &self,
        definitions: bool,
        resource: &nanobpmn_read_model::query::ResourceDecl,
        predicates: &[nanobpmn_read_model::query::Predicate],
        cap: usize,
        keep: &dyn Fn(&T) -> bool,
        fetch: impl Fn(&rusqlite::Connection, &[i64]) -> rusqlite::Result<Vec<T>>,
    ) -> Result<(Vec<T>, bool), nanobpmn_read_model::query::ReadModelError> {
        let shards = if definitions {
            self.definition_shards()
        } else {
            self.topo().shards.clone()
        };
        Self::select_matching_rows_of(&shards, resource, predicates, cap, keep, fetch)
    }

    /// [`Self::select_matching_rows`] over the given `shards`.
    fn select_matching_rows_of<T>(
        shards: &[Arc<ReadStore>],
        resource: &nanobpmn_read_model::query::ResourceDecl,
        predicates: &[nanobpmn_read_model::query::Predicate],
        cap: usize,
        keep: &dyn Fn(&T) -> bool,
        fetch: impl Fn(&rusqlite::Connection, &[i64]) -> rusqlite::Result<Vec<T>>,
    ) -> Result<(Vec<T>, bool), nanobpmn_read_model::query::ReadModelError> {
        use nanobpmn_read_model::query::{
            Allowance, PageDirection, QuerySpec, ReadModelError, ReadOptions, RowBudget,
            select_page,
        };
        let chunk = MATCHING_CHUNK.min(cap.saturating_add(1)).max(1);
        // Every predicate is SQL (no residual), so a chunk scans at most
        // `chunk + 1` rows; the budget is a guard.
        let opts = ReadOptions {
            budget: RowBudget(chunk.saturating_add(1).saturating_mul(2)),
            explain: false,
            split: None,
        };
        let max_scan = cap.saturating_mul(MATCHING_SCAN_FACTOR).max(chunk);
        // Over the files of split shards: one bound for all of them.
        let mut left = Allowance::for_files(max_scan);
        let mut rows: Vec<T> = Vec::new();
        let mut more = false;
        for shard in shards {
            // One read connection — one snapshot — for the whole per-shard
            // chunk loop: a redeploy landing between chunks must not let a
            // later chunk see a newer version of an id an earlier chunk read.
            let shard_more = shard.with_read_conn(|conn| {
                let mut kept = 0usize;
                let mut scanned = 0usize;
                let mut cursor = None;
                loop {
                    let spec = QuerySpec {
                        predicates: predicates.to_vec(),
                        sort: Vec::new(),
                        cursor: cursor.take(),
                        direction: PageDirection::After,
                        limit: chunk,
                    };
                    let read = select_page(
                        conn,
                        resource,
                        &spec,
                        ReadOptions {
                            split: Some(left),
                            ..opts
                        },
                        |_, _, _| Ok(true),
                        |c, keys| fetch(c, keys).map_err(Into::into),
                    );
                    let (page, cost) = match read {
                        // The scan bound of the files.
                        Err(ReadModelError::RowBudgetExceeded { .. }) if shard.is_split() => {
                            return Ok(true);
                        }
                        read => read?,
                    };
                    left.charge(&cost);
                    scanned = scanned.saturating_add(page.items.len());
                    for row in page.items {
                        if keep(&row) {
                            kept = kept.saturating_add(1);
                            rows.push(row);
                        }
                    }
                    if kept > cap {
                        return Ok(true);
                    }
                    if !page.has_more {
                        return Ok(false);
                    }
                    if scanned >= max_scan {
                        return Ok(true);
                    }
                    cursor = page.last;
                }
            })?;
            more = more || shard_more;
        }
        Ok((rows, more))
    }

    /// The decision-instance rows matching `predicates` and `keep` over
    /// every shard, at most `cap`, plus whether more match (#4310). See
    /// [`Self::select_matching_rows`].
    pub fn decision_instances_matching(
        &self,
        predicates: &[nanobpmn_read_model::query::Predicate],
        cap: usize,
        keep: &dyn Fn(&DecisionInstanceRow) -> bool,
    ) -> Result<(Vec<DecisionInstanceRow>, bool), nanobpmn_read_model::query::ReadModelError> {
        let (rows, more) = self.select_matching_rows(
            false,
            &nanobpmn_read_model::query::resources::decisions::DECISION_INSTANCES,
            predicates,
            cap,
            keep,
            nanobpmn_read_model::fetch_decision_instances,
        )?;
        let more = more || rows.len() > cap;
        Ok((rows, more))
    }

    /// The audit entries matching `predicates` and `keep` over every shard,
    /// at most `cap`, plus whether more match (#4311). Rows carry their global
    /// key (as `keep` sees them), but `predicates` run on each shard as given:
    /// do not push `auditLogKey`, whose stored value is shard-local. See
    /// [`Self::select_matching_rows`].
    pub fn audit_logs_matching(
        &self,
        predicates: &[nanobpmn_read_model::query::Predicate],
        cap: usize,
        keep: &dyn Fn(&nanobpmn_read_model::AuditLogRow) -> bool,
    ) -> Result<
        (Vec<nanobpmn_read_model::AuditLogRow>, bool),
        nanobpmn_read_model::query::ReadModelError,
    > {
        let mut out = Vec::new();
        for (pid, shard) in self.shards() {
            let (rows, more) = Self::select_matching_rows_of(
                &[shard],
                &nanobpmn_read_model::query::resources::remaining::AUDIT_LOGS,
                predicates,
                cap,
                keep,
                |c, keys| {
                    Ok(globalise(
                        pid,
                        nanobpmn_read_model::fetch_audit_logs(c, keys)?,
                    ))
                },
            )?;
            out.extend(rows);
            if more || out.len() > cap {
                return Ok((out, true));
            }
        }
        Ok((out, false))
    }

    /// The generic-resource metadata rows matching `predicates` and `keep`
    /// (#4311), at most `cap`, plus whether more match. Resources are
    /// replicated to every definition shard: a key is returned, and counted
    /// against the cap, once.
    pub fn resources_meta_matching(
        &self,
        predicates: &[nanobpmn_read_model::query::Predicate],
        cap: usize,
        keep: &dyn Fn(&ResourceMetaRow) -> bool,
    ) -> Result<(Vec<ResourceMetaRow>, bool), nanobpmn_read_model::query::ReadModelError> {
        let (mut rows, more) = self.select_matching_rows(
            true,
            &nanobpmn_read_model::query::resources::remaining::RESOURCE_META,
            predicates,
            cap,
            keep,
            nanobpmn_read_model::fetch_resources_meta,
        )?;
        let mut seen = std::collections::BTreeSet::new();
        rows.retain(|r| seen.insert(r.resource_key));
        let more = more || rows.len() > cap;
        Ok((rows, more))
    }

    /// The message start subscriptions carrying an MCP tool name (#1499) on
    /// every shard — only those named `tool_name` when given — at most
    /// `budget` per shard (#4311).
    pub fn tool_start_subscriptions(
        &self,
        tool_name: Option<&str>,
        budget: usize,
    ) -> Result<Vec<MessageStartSubscriptionRow>, nanobpmn_read_model::query::ReadModelError> {
        let mut out = Vec::new();
        for shard in &self.topo().shards {
            out.extend(shard.with_read_conn(|c| {
                nanobpmn_read_model::query::resources::message_subscriptions::tool_start_subscriptions(
                    c, tool_name, budget,
                )
            })?);
        }
        Ok(out)
    }

    /// The latest-version decision definitions matching `predicates` and
    /// `keep`, at most `cap`, plus whether more match (#4310) — the same
    /// rows [`Self::decision_definitions`] holds and the filter selects.
    /// With several definition shards a lagging shard may still hold an
    /// older version of an id: that row is dropped when any shard holds a
    /// newer one, exactly as the loader reconciles before it filters. The
    /// cap counts the reconciled rows, never a duplicate or stale one.
    pub fn decision_definitions_matching(
        &self,
        predicates: &[nanobpmn_read_model::query::Predicate],
        cap: usize,
        keep: &dyn Fn(&DecisionDefinitionRow) -> bool,
    ) -> Result<(Vec<DecisionDefinitionRow>, bool), nanobpmn_read_model::query::ReadModelError>
    {
        let (rows, more) = self.select_matching_rows(
            true,
            &nanobpmn_read_model::query::resources::decisions::DECISION_DEFINITIONS,
            predicates,
            cap,
            keep,
            nanobpmn_read_model::fetch_decision_definitions,
        )?;
        let rows = self.latest_matching(
            rows,
            LatestProbe {
                resource: &nanobpmn_read_model::query::resources::decisions::DECISION_DEFINITIONS,
                id_field: "decisionDefinitionId",
                predicates,
            },
            keep,
            |r| (r.decision_id.clone(), r.version),
            nanobpmn_read_model::fetch_decision_definitions,
        )?;
        let more = more || rows.len() > cap;
        Ok((rows, more))
    }

    /// [`Self::decision_definitions_matching`] for decision requirements
    /// (one row per DRG id, the latest version).
    pub fn decision_requirements_matching(
        &self,
        predicates: &[nanobpmn_read_model::query::Predicate],
        cap: usize,
        keep: &dyn Fn(&DecisionRequirementsRow) -> bool,
    ) -> Result<(Vec<DecisionRequirementsRow>, bool), nanobpmn_read_model::query::ReadModelError>
    {
        let (rows, more) = self.select_matching_rows(
            true,
            &nanobpmn_read_model::query::resources::decisions::DECISION_REQUIREMENTS,
            predicates,
            cap,
            keep,
            nanobpmn_read_model::fetch_decision_requirements,
        )?;
        let rows = self.latest_matching(
            rows,
            LatestProbe {
                resource: &nanobpmn_read_model::query::resources::decisions::DECISION_REQUIREMENTS,
                id_field: "decisionRequirementsId",
                predicates,
            },
            keep,
            |r| (r.drg_id.clone(), r.version),
            nanobpmn_read_model::fetch_decision_requirements,
        )?;
        let more = more || rows.len() > cap;
        Ok((rows, more))
    }

    /// The latest-version-per-id reconciliation of [`latest_per_id`] over
    /// matched definition rows (#4310): one row per id (the first of the
    /// highest version seen), and none for an id some definition shard holds
    /// at a newer version — that newer row did not match the filter, and the
    /// loader would have filtered it, not the stale one. A shard that moved
    /// to a newer version after collection contributes its newer row when
    /// that row still matches `predicates` and `keep` (#4357 review), so a
    /// concurrent redeploy never drops an id. The versions are probed in
    /// batches of [`LATEST_PROBE_CHUNK`] ids per shard on one snapshot: an
    /// id/version metadata query, then full rows only for ids whose version
    /// advanced (#4357 review), and only with several definition shards (a single
    /// store holds one version per id).
    fn latest_matching<T>(
        &self,
        rows: Vec<T>,
        probe: LatestProbe<'_>,
        keep: &dyn Fn(&T) -> bool,
        id_version: impl Fn(&T) -> (String, i32),
        fetch: impl Fn(&rusqlite::Connection, &[i64]) -> rusqlite::Result<Vec<T>>,
    ) -> Result<Vec<T>, nanobpmn_read_model::query::ReadModelError> {
        use nanobpmn_read_model::query::{
            Allowance, Op, PageDirection, Predicate, QuerySpec, ReadOptions, RowBudget, Value,
            select_page,
        };
        let LatestProbe {
            resource,
            id_field,
            predicates,
        } = probe;
        let shards = self.definition_shards();
        if shards.len() <= 1 {
            return Ok(rows);
        }
        let mut slot: BTreeMap<String, usize> = BTreeMap::new();
        let mut out: Vec<T> = Vec::new();
        for row in rows {
            let (id, version) = id_version(&row);
            match slot.get(&id) {
                Some(&i) => {
                    if let Some(existing) = out.get_mut(i)
                        && version > id_version(existing).1
                    {
                        *existing = row;
                    }
                }
                None => {
                    slot.insert(id, out.len());
                    out.push(row);
                }
            }
        }
        // The highest version any definition shard holds per matched id, and
        // the rows at each probed version that still match. Both probes run
        // on one read snapshot per shard, so a shard that advanced to a newer
        // version since collection contributes that newer row (if it
        // matches) instead of only discarding the collected stale one.
        let ids: Vec<String> = slot.keys().cloned().collect();
        let mut newest: BTreeMap<String, i32> = BTreeMap::new();
        for row in &out {
            let (id, version) = id_version(row);
            newest.insert(id, version);
        }
        let mut replacements: Vec<T> = Vec::new();
        for batch in ids.chunks(LATEST_PROBE_CHUNK) {
            // A shard holds one version per id, so a batch selects at most
            // `batch.len()` rows; the budget is a guard.
            let opts = ReadOptions {
                budget: RowBudget(batch.len().saturating_add(1).saturating_mul(2)),
                explain: false,
                split: Some(Allowance::for_files(batch.len())),
            };
            let spec_of = |preds: Vec<Predicate>| QuerySpec {
                predicates: preds,
                sort: Vec::new(),
                cursor: None,
                direction: PageDirection::After,
                limit: batch.len(),
            };
            let column_of = |name: &str| {
                resource
                    .fields
                    .iter()
                    .find(|f| f.name == name)
                    .map(|f| f.column)
                    .ok_or_else(|| {
                        nanobpmn_read_model::query::ReadModelError::from(
                            rusqlite::Error::InvalidColumnName(name.to_string()),
                        )
                    })
            };
            let id_col = column_of(id_field)?;
            let version_col = column_of("version")?;
            let placeholders = vec!["?"; batch.len()].join(",");
            let version_sql = format!(
                "SELECT {id_col}, {version_col} FROM {} WHERE {id_col} IN ({placeholders})",
                resource.table
            );
            for shard in &shards {
                // One snapshot per shard: a cheap id/version probe, then the
                // full matching rows only for ids whose version advanced past
                // the newest seen so far (#4357 review) — an unchanged shard
                // costs one metadata query per batch, no row fetches.
                let known = &newest;
                let (versions, matching) = shard.with_read_conn(|conn| {
                    let mut stmt = conn.prepare_cached(&version_sql)?;
                    let versions: Vec<(String, i32)> = stmt
                        .query_map(rusqlite::params_from_iter(batch.iter()), |r| {
                            Ok((r.get::<_, String>(0)?, r.get::<_, i32>(1)?))
                        })?
                        .collect::<rusqlite::Result<_>>()?;
                    let advanced: Vec<String> = versions
                        .iter()
                        .filter(|(id, v)| known.get(id).is_none_or(|k| v > k))
                        .map(|(id, _)| id.clone())
                        .collect();
                    if advanced.is_empty() {
                        return Ok((versions, Vec::new()));
                    }
                    let mut preds = predicates.to_vec();
                    preds.push(Predicate::new(
                        id_field,
                        Op::In,
                        advanced.iter().cloned().map(Value::Text).collect(),
                    ));
                    let (matching, _) = select_page(
                        conn,
                        resource,
                        &spec_of(preds),
                        opts,
                        |_, _, _| Ok(true),
                        |c, keys| fetch(c, keys).map_err(Into::into),
                    )?;
                    Ok((versions, matching.items))
                })?;
                for (id, version) in versions {
                    let v = newest.entry(id).or_insert(version);
                    if version > *v {
                        *v = version;
                    }
                }
                replacements.extend(matching.into_iter().filter(|r| keep(r)));
            }
        }
        // One row per id, at the newest version, if a row at that version
        // matches; an id whose newest version does not match is dropped.
        let mut chosen: Vec<Option<T>> = Vec::new();
        chosen.resize_with(out.len(), || None);
        for row in out.into_iter().chain(replacements) {
            let (id, version) = id_version(&row);
            let (Some(&i), Some(&v)) = (slot.get(&id), newest.get(&id)) else {
                continue;
            };
            if version == v
                && let Some(c) = chosen.get_mut(i)
                && c.is_none()
            {
                *c = Some(row);
            }
        }
        Ok(chosen.into_iter().flatten().collect())
    }

    /// Archive-aware [`Self::decision_evaluation_keys_by_requirements`]
    /// across shards (#2478 review), ascending; fails closed on any shard's
    /// archive-read error.
    pub fn try_decision_evaluation_keys_by_requirements(
        &self,
        decision_requirements_key: Key,
    ) -> rusqlite::Result<Vec<Key>> {
        let mut keys = std::collections::BTreeSet::new();
        for s in &self.topo().shards {
            keys.extend(s.try_decision_evaluation_keys_by_requirements(decision_requirements_key)?);
        }
        Ok(keys.into_iter().collect())
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn variables(&self) -> Vec<VariableRow> {
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.variables())
            .collect()
    }

    /// The variable rows satisfying `pushdown`'s indexed predicates (#1886),
    /// concatenated across shards. Each shard resolves the predicates through
    /// its own indexes, so a selective search touches only matching rows.
    pub fn variables_matching(&self, pushdown: &VariablePushdown) -> Vec<VariableRow> {
        if pushdown.is_empty_result() {
            return Vec::new();
        }
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.variables_matching(pushdown))
            .collect()
    }

    /// Routes [`ReadStore::process_instances_matching`] (#1890) over every shard.
    pub fn process_instances_matching(&self, pushdown: &RowPushdown) -> Vec<ProcessInstanceRow> {
        if pushdown.is_empty_result() {
            return Vec::new();
        }
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.process_instances_matching(pushdown))
            .collect()
    }

    /// Routes [`ReadStore::element_instances_matching`] (#1890) over every shard.
    pub fn element_instances_matching(&self, pushdown: &RowPushdown) -> Vec<ElementInstanceRow> {
        self.element_instances_matching_stats(pushdown).0
    }

    /// [`Self::element_instances_matching`], also returning what the reads
    /// cost, summed over every shard.
    pub fn element_instances_matching_stats(
        &self,
        pushdown: &RowPushdown,
    ) -> (
        Vec<ElementInstanceRow>,
        nanobpmn_read_model::query::QueryStats,
    ) {
        let mut out = Vec::new();
        let mut stats = nanobpmn_read_model::query::QueryStats::default();
        for shard in &self.topo().shards {
            let (rows, cost) = shard.element_instances_matching_stats(pushdown);
            out.extend(rows);
            stats.add(&cost);
        }
        (out, stats)
    }

    /// Routes [`ReadStore::jobs_matching`] (#1890) over every shard.
    pub fn jobs_matching(&self, pushdown: &RowPushdown) -> Vec<JobRow> {
        if pushdown.is_empty_result() {
            return Vec::new();
        }
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.jobs_matching(pushdown))
            .collect()
    }

    /// Routes [`ReadStore::incidents_matching`] (#1890) over every shard.
    pub fn incidents_matching(&self, pushdown: &RowPushdown) -> Vec<IncidentRow> {
        if pushdown.is_empty_result() {
            return Vec::new();
        }
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.incidents_matching(pushdown))
            .collect()
    }

    /// Routes [`ReadStore::user_tasks_matching`] over every shard.
    pub fn user_tasks_matching(&self, pushdown: &RowPushdown) -> Vec<UserTaskRow> {
        if pushdown.is_empty_result() {
            return Vec::new();
        }
        self.topo()
            .shards
            .iter()
            .flat_map(|s| s.user_tasks_matching(pushdown))
            .collect()
    }

    /// Runs `f` inside ONE read transaction of the node's only shard, so every
    /// read it makes (resolving a cursor, validating it, selecting a page,
    /// fetching its rows) sees the same snapshot (#3871 review). `None` when
    /// the node does not own exactly one shard: a single snapshot cannot
    /// span several shard databases, so callers fall back.
    pub fn with_single_shard_read<R>(
        &self,
        f: impl FnOnce(&rusqlite::Connection) -> Result<R, nanobpmn_read_model::query::ReadModelError>,
    ) -> Option<Result<R, nanobpmn_read_model::query::ReadModelError>> {
        match self.topo().shards.as_slice() {
            [shard] => Some(shard.with_read_conn(f)),
            _ => None,
        }
    }

    /// Phase 1 of a declarative search (ADR 0073) over every shard: each
    /// shard yields at most one page of keys under the same row budget, and
    /// the pages merge as if the shards were one table.
    pub fn select_keys(
        &self,
        resource: &nanobpmn_read_model::query::ResourceDecl,
        spec: &nanobpmn_read_model::query::QuerySpec,
        opts: nanobpmn_read_model::query::ReadOptions,
        residual: &mut nanobpmn_read_model::query::conn::ResidualFn<'_>,
    ) -> Result<
        (
            nanobpmn_read_model::query::Page<i64>,
            nanobpmn_read_model::query::QueryStats,
        ),
        nanobpmn_read_model::query::ReadModelError,
    > {
        // Validate up front, independent of the shard count: an observer
        // (no shards) must reject an invalid spec exactly like a ReadStore,
        // never answer it with an empty page.
        nanobpmn_read_model::query::validate(resource, spec)?;
        if nanobpmn_read_model::query::resources::remaining::has_shard_local_keys(resource) {
            return self.select_shard_local_keys(resource, spec, opts, residual);
        }
        let mut pages = Vec::with_capacity(self.topo().shards.len());
        let mut left = SplitBudget { opts };
        for shard in &self.topo().shards {
            pages.push(left.spend(shard, |opts| {
                shard.select_keys(resource, spec, opts, residual)
            })?);
        }
        Ok(nanobpmn_read_model::query::merge_key_pages(
            resource, spec, pages,
        ))
    }

    /// [`Self::select_keys`] for a resource whose stored keys are shard-local
    /// (the audit log, #4138): each shard's keys are composed with its
    /// partition, exactly as [`Self::audit_logs`] globalises its rows, so the
    /// merged page orders and pages by global key like the in-memory pipeline
    /// over those rows. The global keys a spec carries (a key-field predicate,
    /// the cursor) are translated per shard: a key predicate only reaches its
    /// own partition's shard, and a cursor from another shard becomes a bound
    /// that admits exactly the rows ordered after (or before) it globally.
    fn select_shard_local_keys(
        &self,
        resource: &nanobpmn_read_model::query::ResourceDecl,
        spec: &nanobpmn_read_model::query::QuerySpec,
        opts: nanobpmn_read_model::query::ReadOptions,
        residual: &mut nanobpmn_read_model::query::conn::ResidualFn<'_>,
    ) -> Result<
        (
            nanobpmn_read_model::query::Page<i64>,
            nanobpmn_read_model::query::QueryStats,
        ),
        nanobpmn_read_model::query::ReadModelError,
    > {
        use nanobpmn_engine_core::compose_key;
        use nanobpmn_read_model::query as q;
        let global = |pid: u64, local: i64| compose_key(pid, local as u64) as i64;
        let mut pages = Vec::with_capacity(self.topo().shards.len());
        let mut left = SplitBudget { opts };
        for (pid, shard) in self.shards() {
            let Some(local) = shard_local_spec(resource, spec, pid)? else {
                continue;
            };
            let (page, stats) = left.spend(&shard, |opts| {
                shard.select_keys(resource, &local, opts, residual)
            })?;
            let map = |c: q::Cursor| q::Cursor {
                sort_values: c.sort_values,
                key: global(pid, c.key),
            };
            let page = q::Page {
                items: page.items.iter().map(|k| global(pid, *k)).collect(),
                rows: page.rows.into_iter().map(map).collect(),
                has_more: page.has_more,
                first: page.first.map(map),
                last: page.last.map(map),
            };
            pages.push((page, stats));
        }
        Ok(q::merge_key_pages(resource, spec, pages))
    }

    /// Both phases of a declarative search (ADR 0073) over every shard: each
    /// shard selects its page's keys AND fetches their rows inside one read
    /// transaction, so a row is read from the same snapshot that matched it
    /// (a concurrent update cannot leak a row that no longer matches, nor a
    /// delete shorten the page). The pages then merge exactly like
    /// [`Self::select_keys`]. `fetch` must return the rows for the given keys;
    /// `key_of` names a row's key so the merged order maps back to rows.
    pub fn select_rows<T>(
        &self,
        resource: &nanobpmn_read_model::query::ResourceDecl,
        spec: &nanobpmn_read_model::query::QuerySpec,
        opts: nanobpmn_read_model::query::ReadOptions,
        residual: &mut nanobpmn_read_model::query::conn::ResidualFn<'_>,
        fetch: &RowFetchFn<'_, T>,
        key_of: impl Fn(&T) -> i64,
    ) -> Result<
        (
            nanobpmn_read_model::query::Page<T>,
            nanobpmn_read_model::query::QueryStats,
        ),
        nanobpmn_read_model::query::ReadModelError,
    > {
        use nanobpmn_read_model::query as q;
        q::validate(resource, spec)?;
        if q::resources::remaining::has_shard_local_keys(resource) {
            // Its keys would need per-shard translation (see
            // `select_shard_local_keys`), which this fused read does not do.
            return Err(q::ReadModelError::InvalidValue {
                field: resource.name.to_string(),
                reason: "a resource with shard-local keys is read through select_keys",
            });
        }
        let mut by_key = std::collections::BTreeMap::new();
        let mut pages = Vec::with_capacity(self.topo().shards.len());
        let mut left = SplitBudget { opts };
        for (source, shard) in self.topo().shards.iter().enumerate() {
            let (page, stats) = left.spend(shard, |opts| {
                shard.with_read_conn(|conn| {
                    q::select_page(conn, resource, spec, opts, &mut *residual, |c, keys| {
                        fetch(c, keys)
                    })
                })
            })?;
            let key_page = q::Page {
                items: page.rows.iter().map(|c| c.key).collect(),
                rows: page.rows,
                has_more: page.has_more,
                first: page.first,
                last: page.last,
            };
            for row in page.items {
                // Shard-qualified: a key is only shard-local for a resource
                // whose identity is declared (its key may be a rowid).
                by_key.entry((source, key_of(&row))).or_insert(row);
            }
            pages.push((key_page, stats));
        }
        let (merged, stats, sources) = q::merge_key_pages_sourced(resource, spec, pages);
        let items = merged
            .items
            .iter()
            .zip(sources)
            .filter_map(|(k, source)| by_key.remove(&(source, *k)))
            .collect();
        Ok((
            q::Page {
                items,
                rows: merged.rows,
                has_more: merged.has_more,
                first: merged.first,
                last: merged.last,
            },
            stats,
        ))
    }

    // --- counts: sum across shards ---

    /// Total process instances across every shard (`COUNT(*)` per shard).
    pub fn instance_count(&self) -> usize {
        self.topo().shards.iter().map(|s| s.instance_count()).sum()
    }

    /// [`Self::instance_count`] for searches: it never queues behind a shard's
    /// writer (#4392), and split shards are counted within one allowance.
    /// `(count, more)`, where `more` means the count is a lower bound.
    pub fn instance_total(&self) -> (usize, bool) {
        let mut split = nanobpmn_read_model::query::Allowance::for_files(0);
        let (mut total, mut more) = (0_usize, false);
        for shard in &self.topo().shards {
            let (n, bounded) = shard.instance_total_within(&mut split);
            total = total.saturating_add(n);
            more |= bounded;
        }
        (total, more)
    }

    /// Whether a shard keeps its history in files of its own (ADR 0075).
    pub fn is_split(&self) -> bool {
        self.topo().shards.iter().any(|s| s.is_split())
    }

    /// Makes every read on this thread see one snapshot per split shard until
    /// the guard is dropped (see [`ReadStore::pin`]).
    #[track_caller]
    pub fn pin(&self) -> query::conn::Pins {
        query::conn::Pins::over(self.topo().shards.iter().map(|s| &**s))
    }

    /// [`Self::pin`] for a request that may read a whole table (see
    /// [`ReadStore::pin_scan`]).
    #[track_caller]
    pub fn pin_scan(&self) -> query::conn::Pins {
        query::conn::Pins::scan_over(self.topo().shards.iter().map(|s| &**s))
    }

    /// [`Self::pin`] over the shards that are not split too (see
    /// [`query::conn::Pins::snapshot_over`]).
    #[track_caller]
    pub fn pin_snapshot(&self) -> query::conn::Pins {
        query::conn::Pins::snapshot_over(self.topo().shards.iter().map(|s| &**s))
    }

    /// [`Self::pin_scan`] over the shards that are not split too (see
    /// [`query::conn::Pins::scan_snapshot_over`]).
    #[track_caller]
    pub fn pin_scan_snapshot(&self) -> query::conn::Pins {
        query::conn::Pins::scan_snapshot_over(self.topo().shards.iter().map(|s| &**s))
    }

    /// One newest-first page across every shard: each shard contributes at
    /// most `offset + limit` rows via its indexed `key DESC LIMIT` query, so the
    /// merge is bounded by `shards * (offset + limit)`, never the whole table.
    pub fn newest_process_instances(&self, offset: usize, limit: usize) -> Vec<ProcessInstanceRow> {
        // A count-only page (limit 0) needs no rows: never materialize the
        // `offset`-sized per-shard window just to discard it.
        if limit == 0 {
            return Vec::new();
        }
        if let [only] = self.topo().shards.as_slice() {
            return only.newest_process_instances(offset, limit);
        }
        let window = offset.saturating_add(limit);
        let mut all: Vec<ProcessInstanceRow> = self
            .topo()
            .shards
            .iter()
            .flat_map(|s| s.newest_process_instances(0, window))
            .collect();
        all.sort_by_key(|r| std::cmp::Reverse(r.key));
        all.into_iter().skip(offset).take(limit).collect()
    }

    /// Routes [`ReadStore::oldest_process_instances`] (#3103): each shard
    /// contributes its first `offset + limit` rows by ascending key, and the
    /// merge keeps the global window — the ascending twin of
    /// [`Self::newest_process_instances`].
    pub fn oldest_process_instances(&self, offset: usize, limit: usize) -> Vec<ProcessInstanceRow> {
        // A count-only page (limit 0) needs no rows: never materialize the
        // `offset`-sized per-shard window just to discard it.
        if limit == 0 {
            return Vec::new();
        }
        if let [only] = self.topo().shards.as_slice() {
            return only.oldest_process_instances(offset, limit);
        }
        let window = offset.saturating_add(limit);
        let mut all: Vec<ProcessInstanceRow> = self
            .topo()
            .shards
            .iter()
            .flat_map(|s| s.oldest_process_instances(0, window))
            .collect();
        all.sort_by_key(|r| r.key);
        all.into_iter().skip(offset).take(limit).collect()
    }

    pub fn active_instance_count(&self) -> usize {
        self.topo()
            .shards
            .iter()
            .map(|s| s.active_instance_count())
            .sum()
    }

    /// Non-blocking [`Self::active_instance_count`] for `/metrics` (#2836): a
    /// shard whose connection is held by an export batch reports the count its
    /// last commit published instead of stalling the scrape.
    pub fn active_instance_count_nonblocking(&self) -> usize {
        self.topo()
            .shards
            .iter()
            .map(|s| s.active_instance_count_nonblocking())
            .sum()
    }

    /// Reconciles orphaned `Active` rows across every shard against the engine's
    /// authoritative live-instance set (`live` = hot ∪ cold keys for all owned
    /// partitions). Because instance keys are globally unique (they encode the
    /// partition), a single global `live` set is safe to apply to every shard: a
    /// key that is genuinely live on its own partition is present in `live` and is
    /// never reconciled. Returns the total rows reconciled — the amount by which
    /// the in-flight gauge was over-counting. See
    /// [`ReadStore::reconcile_orphaned_active`].
    pub fn reconcile_orphaned_active(
        &self,
        candidates: &OrphanCandidates,
        live: &std::collections::BTreeSet<Key>,
    ) -> usize {
        // Each shard reconciles only the candidates it captured itself, so a
        // shard never runs UPDATEs for keys another shard owns (2·O, not 2·S·O).
        let scanned = candidates.per_shard.iter();
        scanned.map(|s| s.retire(live, None, |_| ())).sum()
    }

    /// [`Self::reconcile_orphaned_active`], but the absence-strike settlement
    /// of previously sweep-retired rows is limited to keys of the `collected`
    /// partitions (#3723): an uncollected partition contributes nothing to
    /// `live`, so its still-running rows must not accumulate strikes. Only the
    /// shards that serve a `collected` partition now are visited, so a removed
    /// one is never waited for. `count` gets each shard's number as soon as its
    /// rows are retired, not after the wait for the next shard (#4988 review).
    pub fn reconcile_orphaned_active_scoped(
        &self,
        candidates: &OrphanCandidates,
        live: &std::collections::BTreeSet<Key>,
        collected: &std::collections::BTreeSet<u64>,
        count: &dyn Fn(usize),
    ) -> usize {
        let serving = collected
            .iter()
            .filter_map(|p| self.shard_for_partition(*p));
        serving
            .filter_map(|shard| candidates.of_shard(&shard))
            .map(|scanned| scanned.retire(live, Some(collected), count))
            .sum()
    }

    /// #3707 boot repair: routes each engine-live key to its owning shard and
    /// restores a `Completed` row the orphan sweep retired while the instance
    /// was still running. See [`ReadStore::restore_live_completed`].
    pub fn restore_live_completed(&self, live: &std::collections::BTreeSet<Key>) -> usize {
        let topo = self.topo();
        let mut per_shard: Vec<Vec<Key>> = vec![Vec::new(); topo.shards.len()];
        for &k in live {
            if let Some(&i) = topo.slot_by_partition.get(&partition_of(k)) {
                per_shard[i].push(k);
            }
        }
        topo.shards
            .iter()
            .zip(per_shard.iter())
            .map(|(s, keys)| s.restore_live_completed(keys))
            .sum()
    }

    /// [`Self::restore_live_completed`], reporting whether EVERY shard's
    /// repair committed (#3723): `(restored, complete)`. `restored` counts the
    /// rows of the shards that did commit; `complete == false` means at least
    /// one shard hit a storage error and rolled back, so the caller must keep
    /// the repair pending and retry (the repair is idempotent).
    pub fn try_restore_live_completed(
        &self,
        live: &std::collections::BTreeSet<Key>,
    ) -> (usize, bool) {
        let topo = self.topo();
        let mut per_shard: Vec<Vec<Key>> = vec![Vec::new(); topo.shards.len()];
        for &k in live {
            if let Some(&i) = topo.slot_by_partition.get(&partition_of(k)) {
                per_shard[i].push(k);
            }
        }
        let mut restored = 0usize;
        let mut complete = true;
        for (s, keys) in topo.shards.iter().zip(per_shard.iter()) {
            match s.try_restore_live_completed(keys) {
                Ok(n) => restored = restored.saturating_add(n),
                Err(_) => complete = false,
            }
        }
        (restored, complete)
    }

    /// Every shard's `Active` row keys `suspect` accepts, grouped by owning
    /// shard — the retire candidates for
    /// [`Self::reconcile_orphaned_active_scoped`], read in bounded pages
    /// (#4311). Capture BEFORE the live set that decides the retire (#3106).
    pub fn orphan_suspects(&self, suspect: &dyn Fn(Key) -> bool) -> OrphanCandidates {
        self.scan_shards(|s| s.active_instance_keys_where(suspect))
    }

    /// Every shard's `Active` row keys, grouped by owning shard: the
    /// unfiltered [`Self::orphan_suspects`].
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn active_instance_candidates(&self) -> OrphanCandidates {
        self.scan_shards(ReadStore::active_instance_candidates)
    }

    /// Reads candidates from every shard with `read`.
    fn scan_shards(&self, read: impl Fn(&ReadStore) -> Vec<Key>) -> OrphanCandidates {
        let topo = self.topo();
        let scan = |(p, &slot): (&u64, &usize)| {
            let shard = Arc::clone(topo.shards.get(slot)?);
            Some(ScannedShard {
                signals: Arc::clone(topo.export_signals.get(p)?),
                // Before the rows are read: a later reseed must show.
                projections: shard.engine_state_projections(),
                keys: read(&shard),
                shard,
            })
        };
        OrphanCandidates {
            per_shard: topo.slot_by_partition.iter().filter_map(scan).collect(),
        }
    }

    /// Sum of every shard's `exported_position`. Monotonic across all shards, so
    /// it is a valid change cursor for the console's instance stream. NOTE: this
    /// is NOT the compaction watermark — segment deletion uses the per-partition
    /// vector from [`ReadModel::sync_compaction_watermarks`] (a global sum could pass
    /// while a lagging shard still needs the segment).
    pub fn exported_position(&self) -> usize {
        self.topo()
            .shards
            .iter()
            .map(|s| s.exported_position())
            .sum()
    }

    /// Per-partition compaction watermarks indexed by global partition id
    /// (length `num_partitions`; non-owned partitions stay 0), each capped by
    /// its exporting-pause hold (#3276) so neither a hard nor a soft pause lets
    /// the journal compact past the position acknowledged when it took effect.
    /// Feeds [`crate::seglog::compact_multi`]'s per-partition export gate.
    ///
    /// They are durable: every shard is synced first, because a power loss that
    /// rewound a shard below the compacted journal would lose the events in
    /// between (#4694). On an error the caller must not compact. Blocking file
    /// I/O: call it on the blocking pool.
    pub fn sync_compaction_watermarks(&self, num_partitions: usize) -> std::io::Result<Vec<u64>> {
        let topo = self.topo();
        let mut v = vec![0u64; num_partitions];
        for (&pid, &idx) in &topo.slot_by_partition {
            if let Some(watermark) = v.get_mut(pid as usize) {
                *watermark = topo.shards[idx].sync_compaction_watermark()?;
            }
        }
        Ok(v)
    }

    /// Each owned partition's current projected position, indexed by global
    /// partition id (#4575), for diagnostics: uncapped by any exporting-pause
    /// hold, never waiting for a shard's lock (`None` while it is busy or the
    /// partition has no shard here).
    pub fn projected_positions_nonblocking(&self, num_partitions: usize) -> Vec<Option<u64>> {
        let topo = self.topo();
        let mut v = vec![None; num_partitions];
        for (&pid, &idx) in &topo.slot_by_partition {
            if let (Some(slot), Some(shard)) = (v.get_mut(pid as usize), topo.shards.get(idx)) {
                *slot = shard.try_exported_position().map(|n| n as u64);
            }
        }
        v
    }
}

/// Orphan-retire candidates captured by [`ReadModel::orphan_suspects`], each
/// group kept with the shard it was read from. A key is a suspect only in that
/// shard: the model may swap a partition's shard before the retirement runs,
/// and the same key may be a running instance in the successor (#4988 review).
#[derive(Clone, Default)]
pub struct OrphanCandidates {
    per_shard: Vec<ScannedShard>,
}

/// One shard's candidates, with what must still hold when they are retired:
/// the wait for the shard may take minutes (#4988 review).
#[derive(Clone)]
pub struct ScannedShard {
    shard: Arc<ReadStore>,
    signals: Arc<ExportSignals>,
    /// [`ReadStore::engine_state_projections`] before the candidates were read.
    projections: u64,
    keys: Vec<Key>,
}

impl ScannedShard {
    /// Retires the candidates absent from `live` and passes their number to
    /// `count`; returns it. Retires nothing if, when the shard is free at last,
    /// it has a held suffix pending or was reconciled with an adopted snapshot
    /// since the candidates were read: `live` no longer judges its rows then. A
    /// hard pause is acknowledged only after `count` returned.
    pub fn retire(
        &self,
        live: &std::collections::BTreeSet<Key>,
        scope: Option<&std::collections::BTreeSet<u64>>,
        count: impl FnOnce(usize),
    ) -> usize {
        let admit = || {
            let unpaused = self.signals.admit_retirement()?;
            (self.shard.engine_state_projections() == self.projections).then_some(unpaused)
        };
        let retired = self
            .shard
            .reconcile_orphaned_active_if(&self.keys, live, scope, admit);
        let Some((n, _unpaused)) = retired else {
            return 0;
        };
        if n > 0 {
            count(n);
        }
        n
    }
}

impl OrphanCandidates {
    /// Total captured candidates across all shards.
    pub fn len(&self) -> usize {
        self.per_shard.iter().map(|s| s.keys.len()).sum()
    }

    /// Whether no candidate was captured.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The candidates read from `shard`, or `None` when it was not scanned (it
    /// replaced the scanned one since): nothing is known about its rows.
    pub fn of_shard(&self, shard: &Arc<ReadStore>) -> Option<&ScannedShard> {
        self.per_shard.iter().find(|s| Arc::ptr_eq(&s.shard, shard))
    }

    /// Keeps only the candidates `keep` accepts (#3723): the orphan sweep
    /// drops every key whose partition's live set it could not collect, so an
    /// unavailable partition can never make its running instances look orphaned.
    pub fn retain(&mut self, keep: impl Fn(Key) -> bool) {
        for scanned in &mut self.per_shard {
            scanned.keys.retain(|k| keep(*k));
        }
    }
}

/// The rows `rows` yields from each shard, deduplicated by `key` and kept in
/// first-seen order (#2284): the single merge every replicated-definition
/// listing takes, so no listing can repeat a row per owned shard.
fn union_by_key<S, T, K: Ord>(
    shards: &[S],
    rows: impl Fn(&S) -> Vec<T>,
    key: impl Fn(&T) -> K,
) -> Vec<T> {
    let mut seen = std::collections::BTreeSet::new();
    let mut out = Vec::new();
    for shard in shards {
        for row in rows(shard) {
            if seen.insert(key(&row)) {
                out.push(row);
            }
        }
    }
    out
}

/// Re-derives each row's `is_latest` over the MERGED set. Every shard computes
/// `is_latest` against only its own rows, so a lagging shard (v1 only) marks a
/// superseded version latest; the cross-shard answer is the per-`process_id`
/// maximum of the union (#2284).
fn recompute_process_latest(rows: &mut [ProcessDefinitionRow]) {
    let mut max: std::collections::BTreeMap<String, i32> = std::collections::BTreeMap::new();
    for r in rows.iter() {
        let e = max.entry(r.process_id.clone()).or_insert(r.version);
        if r.version > *e {
            *e = r.version;
        }
    }
    for r in rows.iter_mut() {
        r.is_latest = max.get(&r.process_id) == Some(&r.version);
    }
}

/// Merges latest-only-per-id listings (decision definitions, DRGs). Each shard
/// returns one row per id, but a lagging shard may still hold an OLDER version,
/// so a key-union would return both. Merge on the id and keep the highest
/// version, preserving first-seen order (#2284).
#[cfg(any(test, feature = "test-hooks"))]
fn latest_per_id<S, T>(
    shards: &[S],
    rows: impl Fn(&S) -> Vec<T>,
    id: impl Fn(&T) -> String,
    version: impl Fn(&T) -> i32,
) -> Vec<T> {
    let mut slot: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    let mut out: Vec<T> = Vec::new();
    for shard in shards {
        for row in rows(shard) {
            match slot.get(&id(&row)) {
                Some(&i) => {
                    if let Some(existing) = out.get_mut(i)
                        && version(&row) > version(existing)
                    {
                        *existing = row;
                    }
                }
                None => {
                    slot.insert(id(&row), out.len());
                    out.push(row);
                }
            }
        }
    }
    out
}

/// What one search may spend over the shards (ADR 0075, Q4). A split shard
/// reads several files, so all it reads comes out of one allowance for the
/// request. Without the split every shard has the whole budget.
struct SplitBudget {
    opts: nanobpmn_read_model::query::ReadOptions,
}

impl SplitBudget {
    fn spend<P>(
        &mut self,
        shard: &ReadStore,
        read: impl FnOnce(
            nanobpmn_read_model::query::ReadOptions,
        ) -> Result<
            (P, nanobpmn_read_model::query::QueryStats),
            nanobpmn_read_model::query::ReadModelError,
        >,
    ) -> Result<
        (P, nanobpmn_read_model::query::QueryStats),
        nanobpmn_read_model::query::ReadModelError,
    > {
        let (page, stats) = read(self.opts)?;
        if shard.is_split() {
            self.opts.charge(&stats);
        }
        Ok((page, stats))
    }
}

/// `spec` (over global keys) as partition `pid`'s shard-local spec, or `None`
/// when no row of that shard can match it (#4138). Global order is
/// `(partition, local key)`, so against a cursor of partition `c`: a shard
/// below `c` holds only keys before the cursor's, and one above `c` only keys
/// after it. Under a sort, ties order by key, so a lower shard must exclude
/// rows equal to the cursor's sort value and a higher one include them; the
/// cursor key `-1` (the unsigned maximum, which no local key reaches) with
/// the value itself, or shifted one step back, expresses exactly that.
fn shard_local_spec(
    resource: &nanobpmn_read_model::query::ResourceDecl,
    spec: &nanobpmn_read_model::query::QuerySpec,
    pid: u64,
) -> Result<Option<nanobpmn_read_model::query::QuerySpec>, nanobpmn_read_model::query::ReadModelError>
{
    use nanobpmn_engine_core::{local_of, partition_of};
    use nanobpmn_read_model::query::{Cursor, Op, PageDirection, ReadModelError, Value};
    const BEYOND_EVERY_LOCAL_KEY: i64 = -1;
    let mut local = spec.clone();
    for p in &mut local.predicates {
        let on_key = resource
            .fields
            .iter()
            .any(|f| f.name == p.field && f.column == resource.key_column);
        if !on_key {
            continue;
        }
        // Only operators whose shard-local rewrite is exact are accepted;
        // anything else fails closed rather than being misread as equality
        // (a `Neq`/`NotIn` value from another partition would alias a local
        // key here).
        match p.op {
            Op::Eq | Op::In => {}
            // A key is never NULL: nothing matches / every row matches.
            Op::IsNull => return Ok(None),
            Op::IsNotNull => continue,
            Op::Neq | Op::NotIn | Op::Gt | Op::Gte | Op::Lt | Op::Lte | Op::Like => {
                return Err(ReadModelError::InvalidValue {
                    field: p.field.clone(),
                    reason: "a sharded key filter supports only eq, in and exists",
                });
            }
        }
        let mut values = Vec::with_capacity(p.values.len());
        for v in &p.values {
            let Value::Int(g) = v else {
                return Err(ReadModelError::InvalidValue {
                    field: p.field.clone(),
                    reason: "a shard-local key filter needs integer keys",
                });
            };
            let g = *g as u64;
            if partition_of(g) == pid {
                values.push(Value::Int(local_of(g) as i64));
            }
        }
        if values.is_empty() {
            return Ok(None);
        }
        p.values = values;
    }
    let Some(cursor) = &spec.cursor else {
        return Ok(Some(local));
    };
    let at = cursor.key as u64;
    let cursor_pid = partition_of(at);
    if cursor_pid == pid {
        local.cursor = Some(Cursor {
            sort_values: cursor.sort_values.clone(),
            key: local_of(at) as i64,
        });
        return Ok(Some(local));
    }
    let lower = pid < cursor_pid;
    let after = spec.direction == PageDirection::After;
    // Ties on the whole sort tuple order by global key, so by shard: step
    // the innermost criterion to put the tie group on the right side.
    let Some(sort) = spec.sort.last() else {
        // Key order: a whole shard is on one side of the cursor.
        return Ok(if lower != after {
            local.cursor = None;
            Some(local)
        } else {
            None
        });
    };
    let mut sort_values = cursor.sort_values.clone();
    if !lower {
        let Some(Value::Int(v)) = sort_values.last_mut() else {
            return Err(ReadModelError::InvalidValue {
                field: sort.field.clone(),
                reason: "a shard-local cursor needs an integer sort value",
            });
        };
        *v = if sort.descending {
            v.saturating_add(1)
        } else {
            v.saturating_sub(1)
        };
    }
    local.cursor = Some(Cursor {
        sort_values,
        key: BEYOND_EVERY_LOCAL_KEY,
    });
    Ok(Some(local))
}

/// Composes each shard-local audit key with its shard's partition (#2705).
fn globalise(
    pid: u64,
    rows: Vec<nanobpmn_read_model::AuditLogRow>,
) -> Vec<nanobpmn_read_model::AuditLogRow> {
    rows.into_iter()
        .map(|mut r| {
            r.key = nanobpmn_engine_core::compose_key(pid, r.key);
            r
        })
        .collect()
}

/// The outcome of one cold-job archiver pass (#3979, #4322).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ColdJobPass {
    /// Jobs moved to the cold table in this pass.
    pub moved: usize,
    /// True when a shard stopped at the per-pass batch cap with more to move.
    pub backlog: bool,
    /// True when a shard's archival errored this pass (#4322): the pass did
    /// not confirm that shard has nothing left, so `backlog == false` alone
    /// must not be read as "the backlog is exhausted".
    pub failed: bool,
    /// How long the last batch's write transaction (lock wait included) took.
    pub last_batch: std::time::Duration,
}

#[cfg(test)]
mod tests {
    /// #3732: a promoted observer adds a shard at runtime. It is routed by
    /// key and partition, gets exporter signals, takes over definition
    /// reads from the mirror, and a second add for the same partition is
    /// refused without replacing the first shard.
    #[test]
    fn add_shard_extends_a_shardless_model() {
        let model = ReadModel::from_shards(Vec::new());
        assert!(!model.owns_partition(1));
        assert!(model.export_signals(1).is_none());
        let shard = Arc::new(ReadStore::open(None).unwrap());
        assert!(model.add_shard(1, Arc::clone(&shard)));
        assert!(model.owns_partition(1));
        assert!(model.export_signals(1).is_some());
        assert_eq!(model.shard_count(), 1);
        let routed = model.shard_for_partition(1).unwrap();
        assert!(Arc::ptr_eq(&routed, &shard));
        let key = (1u64 << nanobpmn_engine_core::LOCAL_BITS) | 7;
        assert!(Arc::ptr_eq(&model.shard_for(key).unwrap(), &shard));
        assert!(
            model
                .shard_for((2u64 << nanobpmn_engine_core::LOCAL_BITS) | 7)
                .is_none()
        );
        let other = Arc::new(ReadStore::open(None).unwrap());
        assert!(!model.add_shard(1, other));
        assert!(Arc::ptr_eq(&model.shard_for_partition(1).unwrap(), &shard));
        assert_eq!(model.definition_shards().len(), 1);
    }

    /// #3732 review: retiring a promoted projection removes its shard from
    /// routing, searches and exporter signals, keeps every other shard
    /// routed, and removing an absent shard changes nothing.
    #[test]
    fn remove_shard_drops_only_that_partition() {
        let model = ReadModel::from_shards(Vec::new());
        assert!(model.remove_shard(1).is_none());
        let a = Arc::new(ReadStore::open(None).unwrap());
        let b = Arc::new(ReadStore::open(None).unwrap());
        assert!(model.add_shard(1, Arc::clone(&a)));
        assert!(model.add_shard(2, Arc::clone(&b)));
        let removed = model.remove_shard(1).unwrap();
        assert!(Arc::ptr_eq(&removed, &a));
        assert!(!model.owns_partition(1));
        assert!(model.export_signals(1).is_none());
        assert_eq!(model.shard_count(), 1);
        assert!(Arc::ptr_eq(&model.shard_for_partition(2).unwrap(), &b));
        let key = (2u64 << nanobpmn_engine_core::LOCAL_BITS) | 7;
        assert!(Arc::ptr_eq(&model.shard_for(key).unwrap(), &b));
        assert!(model.add_shard(1, Arc::clone(&a)));
        assert!(model.owns_partition(1));
    }

    /// #3732 review: a promoted projection rebound to a rebuilt engine actor
    /// swaps its shard in place, with fresh exporter signals.
    #[test]
    fn replace_shard_swaps_a_held_shard_only() {
        let model = ReadModel::from_shards(Vec::new());
        let first = Arc::new(ReadStore::open(None).unwrap());
        assert!(model.replace_shard(1, Arc::clone(&first)).is_none());
        assert!(!model.owns_partition(1));
        assert!(model.add_shard(1, Arc::clone(&first)));
        let signals = model.export_signals(1).unwrap();
        let second = Arc::new(ReadStore::open(None).unwrap());
        let old = model.replace_shard(1, Arc::clone(&second)).unwrap();
        assert!(Arc::ptr_eq(&old, &first));
        assert!(Arc::ptr_eq(&model.shard_for_partition(1).unwrap(), &second));
        assert!(!Arc::ptr_eq(&model.export_signals(1).unwrap(), &signals));
        assert_eq!(model.shard_count(), 1);
    }

    #[test]
    fn shard_local_spec_never_reads_a_non_equality_key_filter_as_equality() {
        use nanobpmn_engine_core::compose_key;
        use nanobpmn_read_model::query::{
            Op, Predicate, QuerySpec, Value, resources::remaining::AUDIT_LOGS,
        };
        let spec = |op, values| QuerySpec {
            predicates: vec![Predicate::new("auditLogKey", op, values)],
            limit: 10,
            ..QuerySpec::default()
        };
        // Exists: every shard is searched, unchanged.
        for pid in 0..3 {
            let s = spec(Op::IsNotNull, vec![]);
            assert_eq!(
                super::shard_local_spec(&AUDIT_LOGS, &s, pid).unwrap(),
                Some(s)
            );
        }
        // Null: no key is NULL, so no shard is searched.
        assert_eq!(
            super::shard_local_spec(&AUDIT_LOGS, &spec(Op::IsNull, vec![]), 0).unwrap(),
            None
        );
        // Every other non-equality operator fails closed.
        let g = Value::Int(compose_key(1, 5) as i64);
        for op in [
            Op::Neq,
            Op::NotIn,
            Op::Gt,
            Op::Gte,
            Op::Lt,
            Op::Lte,
            Op::Like,
        ] {
            assert!(
                super::shard_local_spec(&AUDIT_LOGS, &spec(op, vec![g.clone()]), 0).is_err(),
                "{op:?}"
            );
        }
        // Equality still routes to its own partition only.
        assert_eq!(
            super::shard_local_spec(&AUDIT_LOGS, &spec(Op::Eq, vec![g.clone()]), 0).unwrap(),
            None
        );
        assert_eq!(
            super::shard_local_spec(&AUDIT_LOGS, &spec(Op::Eq, vec![g]), 1).unwrap(),
            Some(spec(Op::Eq, vec![Value::Int(5)]))
        );
    }
    use super::*;

    /// #3448: a shard with a held suffix pending is excluded from an orphan
    /// sweep's collected partitions until the gate clears the signal.
    #[test]
    fn exclude_held_suffix_skips_shards_with_held_work() {
        let model = ReadModel::in_memory_partitions(&[0, 1, 2]);
        let mut collected: std::collections::BTreeSet<u64> = [0, 1, 2, 9].into();
        model
            .export_signals(1)
            .unwrap()
            .set_held_suffix_pending(true);
        model.exclude_held_suffix(&mut collected);
        assert_eq!(collected, [0, 2, 9].into());
        model
            .export_signals(1)
            .unwrap()
            .set_held_suffix_pending(false);
        let mut collected: std::collections::BTreeSet<u64> = [0, 1].into();
        model.exclude_held_suffix(&mut collected);
        assert_eq!(collected, [0, 1].into());
        assert!(model.export_signals(7).is_none());
    }

    /// #3448: the boot pre-mark is set when the recorded phase or the boot
    /// tail enters a hard pause, never for a soft pause.
    #[test]
    fn boot_holds_suffix_detects_a_hard_pause() {
        use nanobpmn_engine_core::ExportingPhase as P;
        let pause = |phase| Event::ExportingPhaseSet { phase, revision: 1 };
        assert!(!boot_holds_suffix(P::Exporting, &[], &[]));
        assert!(boot_holds_suffix(P::Paused, &[], &[]));
        assert!(!boot_holds_suffix(
            P::Exporting,
            &[pause(P::SoftPaused)],
            &[]
        ));
        assert!(boot_holds_suffix(P::Exporting, &[pause(P::Paused)], &[]));
        assert!(boot_holds_suffix(P::Exporting, &[], &[(0, P::Paused, 1)]));
    }

    #[test]
    fn paused_ack_is_monotonic() {
        let s = ExportSignals::default();
        s.ack_paused(5);
        s.ack_paused(3);
        assert_eq!(s.paused_ack(), 5);
    }

    /// `select_rows` reads each shard's rows in the transaction that selected
    /// their keys: a lifecycle update committed between the key walk and the
    /// row fetch is invisible, so a row is never returned in a state the key
    /// walk did not match (nor dropped by a delete, shortening the page).
    #[test]
    fn select_rows_fetches_rows_from_the_key_walk_snapshot() {
        use nanobpmn_read_model::query as q;
        use nanobpmn_read_model::query::resources::element_instances as ei_q;
        let dir = std::env::temp_dir().join(format!(
            "nano-3864-snap-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let shard = Arc::new(ReadStore::open(Some(&dir.join("p0.sqlite"))).unwrap());
        shard
            .export(&[
                &Event::ProcessInstanceCreated {
                    instance_key: 1,
                    process_id: "p".to_string(),
                    variables: BTreeMap::new(),
                    created_at: 0,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: 0,
                    version: 0,
                    parent_process_instance_key: None,
                    parent_element_instance_key: None,
                },
                &Event::ElementActivated {
                    instance_key: 1,
                    element_instance_key: 11,
                    element_id: "a".into(),
                    scope: 0,
                },
            ])
            .unwrap();
        let model = ReadModel::from_shards(vec![(0, shard.clone())]);
        let spec = q::QuerySpec {
            predicates: Vec::new(),
            sort: Vec::new(),
            cursor: None,
            direction: q::PageDirection::After,
            limit: 10,
        };
        let opts = q::ReadOptions {
            budget: q::RowBudget(1000),
            explain: false,
            split: None,
        };
        let writer = shard.clone();
        // Commit the completion after the keys were selected, before the rows
        // are read: the old two-transaction path would see it.
        let fetch = move |c: &rusqlite::Connection, keys: &[i64]| {
            writer
                .export(&[&Event::ElementCompleted {
                    instance_key: 1,
                    element_instance_key: 11,
                    element_id: "a".into(),
                    ended_at: 0,
                }])
                .unwrap();
            ei_q::fetch(c, keys)
        };
        let mut residual = |_: &rusqlite::Connection, _: i64, _: &[q::Predicate]| Ok(true);
        let (page, _) = model
            .select_rows(
                &ei_q::ELEMENT_INSTANCES,
                &spec,
                opts,
                &mut residual,
                &fetch,
                |r| r.element_instance_key as i64,
            )
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(
            page.items[0].state,
            nanobpmn_read_model::ElementInstanceState::Active,
            "the row comes from the key walk's snapshot"
        );
        // The write did land: a fresh read sees it.
        assert_eq!(
            model.element_instance(11).unwrap().state,
            nanobpmn_read_model::ElementInstanceState::Completed
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Every read inside one `with_single_shard_read` call sees one snapshot:
    /// a write committed between two of its reads is invisible to the second
    /// (#3871 review: a decision-instance cursor resolved, validated and paged
    /// across transactions could match a re-minted key's replacement row).
    #[test]
    fn single_shard_read_spans_one_snapshot() {
        let dir = std::env::temp_dir().join(format!(
            "nano-3871-one-snap-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let shard = Arc::new(ReadStore::open(Some(&dir.join("p0.sqlite"))).unwrap());
        let created = |k: u64| Event::ProcessInstanceCreated {
            instance_key: k,
            process_id: "p".to_string(),
            variables: BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        shard.export(&[&created(1)]).unwrap();
        let model = ReadModel::from_shards(vec![(0, shard.clone())]);
        let count = |c: &rusqlite::Connection| -> i64 {
            c.query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))
                .unwrap()
        };
        let (before, after) = model
            .with_single_shard_read(|c| {
                let before = count(c);
                shard.export(&[&created(2)]).unwrap();
                Ok((before, count(c)))
            })
            .expect("one shard")
            .unwrap();
        assert_eq!(before, after, "both reads come from one snapshot");
        let fresh = model
            .with_single_shard_read(|c| Ok(count(c)))
            .unwrap()
            .unwrap();
        assert_eq!(fresh, before + 1, "the write did land");
        let none = ReadModel::from_shards(Vec::new());
        assert!(none.with_single_shard_read(|_| Ok(())).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An observer's empty read model must reject an invalid search spec
    /// exactly like a `ReadStore` does, never answer it with an empty page:
    /// undeclared fields (filter and sort), unsortable sort fields, and
    /// mistyped / NULL cursors all fail with the same error.
    #[test]
    fn empty_read_model_validates_search_specs_like_a_read_store() {
        use nanobpmn_read_model::query::{
            ColumnType, Cursor, FieldDecl, Op, Predicate, QuerySpec, ReadOptions, ResourceDecl,
            RowBudget, Sort, Value,
        };
        const RES: ResourceDecl = ResourceDecl {
            name: "jobs",
            table: "jobs",
            key_column: "key",
            identity: &[],
            fields: &[
                FieldDecl {
                    name: "jobKey",
                    column: "key",
                    ty: ColumnType::Key,
                    ops: &[Op::Eq],
                    sortable: true,
                },
                FieldDecl {
                    name: "type",
                    column: "job_type",
                    ty: ColumnType::Text,
                    ops: &[Op::Eq],
                    sortable: false,
                },
            ],
            prefix_guards: &[],
            seeds: &[],
            guards: &[],
        };
        let base = QuerySpec {
            limit: 10,
            ..QuerySpec::default()
        };
        let sort = |f: &str| {
            Some(Sort {
                field: f.into(),
                descending: false,
            })
        };
        let cursor = |v: Value| {
            Some(Cursor {
                sort_values: vec![v],
                key: 1,
            })
        };
        let cases = [
            QuerySpec {
                predicates: vec![Predicate::new("nope", Op::Eq, vec![Value::Int(1)])],
                ..base.clone()
            },
            QuerySpec {
                sort: sort("nope").into_iter().collect(),
                ..base.clone()
            },
            QuerySpec {
                sort: sort("type").into_iter().collect(),
                ..base.clone()
            },
            QuerySpec {
                sort: sort("jobKey").into_iter().collect(),
                cursor: cursor(Value::Text("x".into())),
                ..base.clone()
            },
            QuerySpec {
                sort: sort("jobKey").into_iter().collect(),
                cursor: cursor(Value::Null),
                ..base.clone()
            },
        ];
        let opts = ReadOptions {
            budget: RowBudget(100),
            explain: false,
            split: None,
        };
        let observer = ReadModel::from_shards(Vec::new());
        let store = ReadStore::open(None).unwrap();
        for spec in &cases {
            let want = store
                .select_keys(&RES, spec, opts, &mut |_, _, _| Ok(true))
                .expect_err("ReadStore rejects the spec");
            let got = observer
                .select_keys(&RES, spec, opts, &mut |_, _, _| Ok(true))
                .expect_err("an observer must reject the spec too");
            assert_eq!(got.to_string(), want.to_string(), "{spec:?}");
        }
    }

    /// All shards of a split read model are paid from one allowance: two that
    /// each fit it alone, page and all, do not fit it together (ADR 0075, Q4).
    #[test]
    fn split_shards_share_one_allowance() {
        use nanobpmn_read_model::query::resources::process::PROCESS_INSTANCES;
        use nanobpmn_read_model::query::{
            QuerySpec, QueryStats, ReadModelError, ReadOptions, RowBudget,
        };
        let dir = std::env::temp_dir().join(format!(
            "nano-4594-allowance-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let shards: Vec<_> = (0..2u64)
            .map(|pid| {
                let store = ReadStore::open_split(
                    &dir.join(format!("{pid}.db")),
                    crate::split_history::SplitConfig {
                        partition: pid,
                        ..Default::default()
                    },
                    crate::split_history::LogRange { floor: 0, end: 0 },
                    0,
                    Box::new(|| Some(u64::MAX)),
                )
                .unwrap();
                let events: Vec<Event> = (1..=101)
                    .map(|k| Event::ProcessInstanceCreated {
                        instance_key: nanobpmn_engine_core::compose_key(pid, k),
                        process_id: "p".to_string(),
                        variables: BTreeMap::new(),
                        created_at: 0,
                        tags: Vec::new(),
                        business_id: None,
                        process_definition_key: 0,
                        version: 0,
                        parent_process_instance_key: None,
                        parent_element_instance_key: None,
                    })
                    .collect();
                store.export(&events.iter().collect::<Vec<_>>()).unwrap();
                (pid, Arc::new(store))
            })
            .collect();
        let model = ReadModel::from_shards(shards);
        let spec = QuerySpec {
            limit: 100,
            ..QuerySpec::default()
        };
        let mut opts = ReadOptions {
            budget: RowBudget(150),
            explain: false,
            split: None,
        };
        let read =
            |opts| model.select_keys(&PROCESS_INSTANCES, &spec, opts, &mut |_, _, _| Ok(true));
        assert!(matches!(
            read(opts),
            Err(ReadModelError::RowBudgetExceeded { budget: 150 })
        ));
        opts.budget = RowBudget(250);
        let (page, stats) = read(opts).unwrap();
        assert_eq!((page.items.len(), stats.rows_scanned), (100, 202));
        // The same for instructions: no shard gets a minimum of its own.
        opts.charge(&QueryStats {
            vm_steps: nanobpmn_read_model::query::step_budget::steps_for_rows(250)
                - stats.vm_steps * 3 / 4,
            ..QueryStats::default()
        });
        assert!(matches!(
            read(opts),
            Err(ReadModelError::RowBudgetExceeded { budget: 250 })
        ));
        drop(model);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Readiness hooks armed per model: each target's address and the
    /// sender to signal. One entry per model (#3760 review) so concurrently
    /// running tests never overwrite each other's hook.
    type ReadinessHooks = Vec<(usize, std::sync::mpsc::Sender<()>)>;

    /// Test-only readiness hook (#3398): the next blocking search worker *on
    /// the armed model* to pass its first cancellation check signals here, so
    /// a test can cancel it at the post-lock check deterministically. Keyed
    /// by model (#3760 review) so a concurrently running test's search on
    /// another model can never consume the signal.
    static PAST_FIRST_CHECK: std::sync::Mutex<ReadinessHooks> = std::sync::Mutex::new(Vec::new());

    fn model_id(model: &ReadModel) -> usize {
        std::ptr::from_ref(model) as usize
    }

    fn arm_past_first_cancel_check(model: &ReadModel, tx: std::sync::mpsc::Sender<()>) {
        let id = model_id(model);
        let mut hooks = PAST_FIRST_CHECK.lock().unwrap_or_else(|e| e.into_inner());
        hooks.retain(|(armed, _)| *armed != id);
        hooks.push((id, tx));
    }

    pub(super) fn signal_past_first_cancel_check(model: &ReadModel) {
        let id = model_id(model);
        let mut hooks = PAST_FIRST_CHECK.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = hooks.iter().position(|(armed, _)| *armed == id) {
            let (_, tx) = hooks.swap_remove(pos);
            let _ = tx.send(());
        }
    }

    /// #3760 review: a search on a model the hook was not armed for leaves
    /// the hook in place, so only the intended search can satisfy it.
    #[test]
    fn readiness_hook_fires_only_for_its_armed_model() {
        let armed = ReadModel::single_in_memory();
        let other = ReadModel::single_in_memory();
        let (tx, rx) = std::sync::mpsc::channel();
        arm_past_first_cancel_check(&armed, tx);
        signal_past_first_cancel_check(&other);
        assert!(rx.try_recv().is_err(), "another model consumed the hook");
        signal_past_first_cancel_check(&armed);
        assert!(rx.try_recv().is_ok(), "the armed model did not signal");
    }

    /// #3760 review: arming a hook for one model never drops another
    /// model's armed hook (concurrent tests each keep their own).
    #[test]
    fn readiness_hooks_for_distinct_models_coexist() {
        let a = ReadModel::single_in_memory();
        let b = ReadModel::single_in_memory();
        let (tx_a, rx_a) = std::sync::mpsc::channel();
        let (tx_b, rx_b) = std::sync::mpsc::channel();
        arm_past_first_cancel_check(&a, tx_a);
        arm_past_first_cancel_check(&b, tx_b);
        signal_past_first_cancel_check(&a);
        signal_past_first_cancel_check(&b);
        assert!(rx_a.try_recv().is_ok(), "model a's hook was overwritten");
        assert!(rx_b.try_recv().is_ok(), "model b's hook was overwritten");
    }

    /// #4322: the pause between cold-job batches scales with the batch, is
    /// floored so the shard's mutex is handed over even after an instant
    /// batch, is capped, and never overflows.
    #[test]
    fn cold_job_pacing_scales_floors_and_caps_the_pause() {
        use std::time::Duration;
        let p = ColdJobPacing::DEFAULT;
        assert_eq!(p.pause_after(Duration::ZERO), p.min);
        assert_eq!(
            p.pause_after(Duration::from_millis(300)),
            Duration::from_millis(300)
        );
        assert_eq!(p.pause_after(Duration::from_secs(60)), p.max);
        assert_eq!(p.pause_after(Duration::MAX), p.max);
        let odd = ColdJobPacing {
            factor: u32::MAX,
            min: Duration::from_secs(3),
            max: Duration::from_secs(1),
        };
        assert_eq!(
            odd.pause_after(Duration::from_secs(1)),
            Duration::from_secs(3)
        );
    }

    fn shard() -> Arc<ReadStore> {
        Arc::new(ReadStore::open(None).expect("open in-memory read store"))
    }

    /// #3398: a search queued behind a busy shard search connection whose
    /// caller is dropped (a client disconnect) never runs its read, while an
    /// uncancelled search still returns its result.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn agent_search_is_cancelled_with_its_caller() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let permits: &'static tokio::sync::Semaphore =
            Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let model = Arc::new(ReadModel::single_in_memory());
        let ran = Arc::new(AtomicBool::new(false));
        let topo = model.topo();
        let busy = topo.shards[0].agent_search_guard().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        arm_past_first_cancel_check(&model, ready_tx);
        let search = tokio::spawn(Arc::clone(&model).agent_search_cancellable(
            permits,
            {
                let ran = Arc::clone(&ran);
                move |_| {
                    ran.store(true, Ordering::SeqCst);
                    Ok(())
                }
            },
            |()| (),
        ));
        // Wait until the blocking worker has passed its first cancellation
        // check (it is now queued on the shard's search connection), so the
        // abort below can only be observed by the post-lock check.
        tokio::task::spawn_blocking(move || {
            ready_rx.recv_timeout(std::time::Duration::from_secs(10))
        })
        .await
        .unwrap()
        .expect("the search worker never passed its first cancellation check");
        search.abort();
        let _ = search.await;
        drop(busy);
        // The permit comes back only when the blocking task has ended.
        let permit = permits.acquire().await.unwrap();
        assert!(
            !ran.load(Ordering::SeqCst),
            "a cancelled search ran its read"
        );
        drop(permit);
        let out = Arc::clone(&model)
            .agent_search_cancellable(permits, |_| Ok(7), |n| n)
            .await
            .unwrap();
        assert_eq!(out, Some(7));
    }

    /// #3657: `finish` runs only after every shard's search snapshot is
    /// released, so the REST projection never pins a WAL snapshot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn agent_search_finish_runs_after_the_snapshot_is_released() {
        let permits: &'static tokio::sync::Semaphore =
            Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let model = Arc::new(ReadModel::single_in_memory());
        let probe = Arc::clone(&model);
        let out = Arc::clone(&model)
            .agent_search_cancellable(
                permits,
                |_| Ok(5),
                move |n: i32| {
                    let (tx, rx) = std::sync::mpsc::channel();
                    std::thread::spawn(move || {
                        let free = probe.topo().shards[0].agent_search_guard().is_ok();
                        let _ = tx.send(free);
                    });
                    let free = rx
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .unwrap_or(false);
                    (n, free)
                },
            )
            .await
            .unwrap();
        assert_eq!(
            out,
            Some((5, true)),
            "finish ran while the snapshot was held"
        );
    }

    /// #3276: `record_store_exporting_phase` persists the phase and hold
    /// durably — a pause at N survives a reopen and keeps capping the
    /// compaction watermark after the cursor advances; a resume, reopened,
    /// is `Exporting` with the hold removed.
    #[test]
    fn record_store_exporting_phase_is_durable_across_reopen() {
        use nanobpmn_engine_core::{ExportingPhase, exporting_compaction_watermark};
        let path = std::env::temp_dir().join(format!(
            "nano-sink-phase-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        {
            let s = ReadStore::open(Some(&path)).expect("open");
            s.advance_exported(4).expect("advance");
            record_store_exporting_phase(&s, ExportingPhase::Paused, 1).expect("pause");
        }
        {
            let s = ReadStore::open(Some(&path)).expect("reopen");
            assert_eq!(s.exporting_state(), (ExportingPhase::Paused, Some(4)));
            s.advance_exported(6).expect("advance");
            assert_eq!(
                exporting_compaction_watermark(s.exported_position() as u64, s.exporting_state().1),
                4
            );
            record_store_exporting_phase(&s, ExportingPhase::Exporting, 2).expect("resume");
        }
        let s = ReadStore::open(Some(&path)).expect("reopen");
        assert_eq!(s.exporting_state(), (ExportingPhase::Exporting, None));
        assert_eq!(
            exporting_compaction_watermark(s.exported_position() as u64, s.exporting_state().1),
            10
        );
        drop(s);
        for suffix in ["", "-wal", "-shm"] {
            let mut p = path.clone().into_os_string();
            p.push(suffix);
            let _ = std::fs::remove_file(p);
        }
    }

    /// #2634: boot-staged redelivery tails are per partition, accumulate in
    /// order, and are handed out exactly once.
    #[test]
    fn boot_redelivery_is_staged_per_partition_and_taken_once() {
        let model = ReadModel::in_memory_partitions(&[0, 1]);
        let ev = |k| Event::ProcessInstanceCompleted { instance_key: k };
        model.stage_boot_redelivery(1, vec![ev(1)]);
        model.stage_boot_redelivery(1, vec![ev(2)]);
        model.stage_boot_redelivery(0, Vec::new());
        assert!(model.take_boot_redelivery(0).is_empty());
        assert_eq!(model.take_boot_redelivery(1), vec![ev(1), ev(2)]);
        assert!(model.take_boot_redelivery(1).is_empty());
    }

    /// #3364 review: orphan candidates stay grouped by owning shard, so each
    /// shard reconciles only its own keys (2·O UPDATEs, not 2·S·O).
    #[test]
    fn orphan_candidates_are_dispatched_only_to_their_owning_shard() {
        let created = |k| Event::ProcessInstanceCreated {
            instance_key: k,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let (s0, s1) = (shard(), shard());
        s0.export(&[&created(10), &created(11)]).unwrap();
        s1.export(&[&created(20)]).unwrap();
        let model = ReadModel::from_shards(vec![(0, s0), (1, s1)]);
        let candidates = model.active_instance_candidates();
        let keys = candidates.per_shard.iter().map(|s| s.keys.as_slice());
        assert_eq!(keys.collect::<Vec<_>>(), [&[10, 11][..], &[20]]);
        assert_eq!(candidates.len(), 3);
        let live = std::collections::BTreeSet::from([11]);
        assert_eq!(model.reconcile_orphaned_active(&candidates, &live), 2);
        assert_eq!(model.active_instance_count(), 1);
    }

    #[test]
    fn restore_live_completed_routes_live_keys_to_owning_shards() {
        let created = |k: u64| Event::ProcessInstanceCreated {
            instance_key: k,
            process_id: "p".into(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        let (s0, s1) = (shard(), shard());
        s0.export(&[&created(10)]).unwrap();
        // Key 20 carries partition 1, so routing must pick shard 1 (a
        // hard-wired shard 0 would restore nothing).
        let p1 = nanobpmn_engine_core::compose_key(1, 20);
        s1.export(&[&created(p1)]).unwrap();
        let model = ReadModel::from_shards(vec![(0, s0), (1, s1)]);
        let candidates = model.active_instance_candidates();
        // A sweep with an empty live set retires both.
        let none = std::collections::BTreeSet::new();
        assert_eq!(model.reconcile_orphaned_active(&candidates, &none), 2);
        assert_eq!(model.active_instance_count(), 0);
        // The engine still holds the partition-1 key: only it is restored,
        // on its owning shard; the partition-0 row stays Completed.
        // A live key for partition 2, which no shard owns, is skipped.
        let unowned = nanobpmn_engine_core::compose_key(2, 30);
        let live = std::collections::BTreeSet::from([p1, unowned]);
        assert_eq!(model.restore_live_completed(&live), 1);
        assert_eq!(model.active_instance_count(), 1);
        let active = model.active_instance_candidates();
        let keys = active.per_shard.iter().map(|s| s.keys.as_slice());
        assert_eq!(keys.collect::<Vec<_>>(), [&[][..], &[p1]]);
    }

    #[test]
    fn agent_read_conveniences_never_hide_a_broken_shard() {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use std::sync::atomic::{AtomicU64, Ordering};

        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "nano-agent-read-errors-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("read.sqlite");
        let broken = Arc::new(ReadStore::open(Some(&path)).unwrap());
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch("DROP TABLE agent_instances; DROP TABLE agent_history;")
            .unwrap();
        let model = ReadModel::from_shards(vec![(0, shard()), (1, broken)]);
        let committed = [AgentHistoryCommitStatus::Committed];
        let fallible = [
            model.try_agent_instances().is_err(),
            model.try_agent_instance(1).is_err(),
            model.try_agent_history_of(1, &committed).is_err(),
        ];
        let fail_loudly = [
            catch_unwind(AssertUnwindSafe(|| model.agent_instances())).is_err(),
            catch_unwind(AssertUnwindSafe(|| model.agent_instance(1))).is_err(),
            catch_unwind(AssertUnwindSafe(|| model.agent_history_of(1, &committed))).is_err(),
        ];
        drop(model);
        drop(connection);
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(fallible, [true; 3]);
        assert_eq!(
            fail_loudly, [true; 3],
            "query failures must not resemble absent data"
        );
    }

    #[test]
    fn try_process_instance_surfaces_a_broken_shard_as_an_error() {
        // The fallible point lookup must distinguish a failed read from an
        // absent row: a shard whose process_instances table was dropped answers
        // `Err`, never `Ok(None)` (which would misreport a live instance as
        // 404) and never the infallible wrapper's panic (#1357).
        use std::sync::atomic::{AtomicU64, Ordering};

        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "nano-try-process-instance-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("read.sqlite");
        let broken = Arc::new(ReadStore::open(Some(&path)).unwrap());
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch("DROP TABLE process_instances;")
            .unwrap();
        // A key minted by partition 1 routes to the broken shard.
        let broken_key = nanobpmn_engine_core::compose_key(1, 1);
        let model = ReadModel::from_shards(vec![(0, shard()), (1, broken)]);
        assert!(model.try_process_instance(broken_key).is_err());
        // A key routed to the healthy shard still reads as a genuine absence.
        let healthy_key = nanobpmn_engine_core::compose_key(0, 1);
        assert!(model.try_process_instance(healthy_key).unwrap().is_none());
        drop(model);
        drop(connection);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// #2284: every partition's log delivers every deployment, so each owned
    /// shard projects the same resource / definition rows. A multi-partition
    /// listing must return each once (no inflated totals), and must still
    /// surface a row only a lagging shard's sibling has applied.
    #[test]
    fn replicated_definition_listings_dedupe_across_owned_shards() {
        let resource = |key: Key, id: &str| Event::GenericResourceDeployed {
            deployment_key: 10,
            resource_key: key,
            version: 1,
            resource_id: id.to_string(),
            resource_name: id.to_string(),
            content: String::new(),
            version_tag: None,
        };
        let process = |key: Key, id: &str| Event::ProcessDeployed {
            deployment_key: 10,
            process_definition_key: key,
            version: 1,
            process: nanobpmn_engine_core::ProcessBuilder::new(id)
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let (s0, s1, s2) = (shard(), shard(), shard());
        for s in [&s0, &s1, &s2] {
            s.export(&[&resource(11, "a.txt"), &process(21, "p")])
                .unwrap();
        }
        // Only partition 2 has applied the newest deployment so far.
        s2.export(&[&resource(12, "b.txt"), &process(22, "q")])
            .unwrap();
        let model = ReadModel::from_shards(vec![(0, s0), (1, s1), (2, s2)]);
        let mut resources: Vec<Key> = model
            .resources_meta()
            .iter()
            .map(|r| r.resource_key)
            .collect();
        resources.sort_unstable();
        assert_eq!(resources, vec![11, 12]);
        let mut defs: Vec<Key> = model.process_definitions().iter().map(|r| r.key).collect();
        defs.sort_unstable();
        assert_eq!(defs, vec![21, 22]);
    }

    #[test]
    #[should_panic(expected = "duplicate partition id")]
    fn from_shards_rejects_duplicate_partition_ids() {
        // A duplicate partition id would overwrite the slot mapping while still
        // pushing both shard handles, leaving one shard unreachable/misrouted.
        // The constructor must fail fast instead of silently misrouting.
        ReadModel::from_shards(vec![(1, shard()), (1, shard())]);
    }

    #[test]
    fn from_shards_accepts_distinct_partition_ids() {
        let model = ReadModel::from_shards(vec![(0, shard()), (2, shard()), (5, shard())]);
        let mut pids: Vec<u64> = model.shards().into_iter().map(|(pid, _)| pid).collect();
        pids.sort_unstable();
        assert_eq!(pids, vec![0, 2, 5]);
    }

    fn created(instance_key: Key) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    /// #2291: the read model routes each archived correlation row's instance to
    /// its OWNING shard: a row on the message shard is collected once the owner
    /// has provably projected past the instance and retains it nowhere, and a
    /// row whose owner this node does not host is never collected.
    #[test]
    fn correlation_orphan_gc_routes_ownership_across_shards() {
        use nanobpmn_engine_core::{MessageSubscriptionKind, compose_key};
        let dir = std::env::temp_dir().join(format!(
            "nano-2291-gc-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let open = |n: &str| Arc::new(ReadStore::open(Some(&dir.join(n))).unwrap());
        let (msg, owner) = (open("p0.sqlite"), open("p1.sqlite"));
        let model = ReadModel::from_shards(vec![(0, msg.clone()), (1, owner.clone())]);
        // Boot catch-up is done (nothing to project): fix the GC floors.
        model.establish_correlation_gc_floors();
        let remote = |inst: Key, sub: Key| {
            let kind = MessageSubscriptionKind::NonInterruptingBoundary {
                boundary_element_id: "b".to_string(),
            };
            vec![
                Event::MessageSubscriptionCreated {
                    start_message_key: None,
                    subscription_key: sub,
                    instance_key: inst,
                    element_instance_key: inst + 1,
                    element_id: "await".to_string(),
                    message_name: "m".to_string(),
                    correlation_key: "k".to_string(),
                    kind: kind.clone(),
                    process_id: None,
                },
                Event::RemoteMessageCorrelation {
                    subscription_key: sub,
                    message_key: compose_key(0, 9),
                    instance_key: inst,
                    element_instance_key: inst + 1,
                    element_id: "await".to_string(),
                    kind,
                    variables: std::collections::BTreeMap::new(),
                    delivery_key: 0,
                    ack_partition: None,
                },
            ]
        };
        let owned = compose_key(1, 100);
        let foreign = compose_key(7, 100);
        let mut events = remote(owned, compose_key(1, 101));
        events.extend(remote(foreign, compose_key(7, 101)));
        msg.export(&events.iter().collect::<Vec<_>>()).unwrap();
        msg.reset_for_reseed().unwrap();
        owner
            .export(&[&created(owned), &created(compose_key(1, 200))])
            .unwrap();
        let mut cursors = Vec::new();
        assert_eq!(
            model.gc_orphaned_archived_correlations(&mut cursors, 1, 1),
            0
        );
        assert_eq!(
            model.gc_orphaned_archived_correlations(&mut cursors, 1, 1),
            0
        );
        owner
            .export(&[&Event::ProcessInstanceHistoryDeleted {
                instance_key: owned,
            }])
            .unwrap();
        let mut deleted = 0;
        for _ in 0..4 {
            deleted += model.gc_orphaned_archived_correlations(&mut cursors, 1, 1);
        }
        assert_eq!(deleted, 1);
        // #2291 review: one multi-page pass completes a whole sweep (cursor
        // wraps), so archive growth beyond one page per interval cannot
        // strand older rows unrevisited.
        let mut fresh = Vec::new();
        model.gc_orphaned_archived_correlations(&mut fresh, 1, 8);
        assert!(
            fresh.iter().all(Option::is_none),
            "sweep wrapped in one pass"
        );
        let left: Vec<Key> = msg
            .archived_correlated_message_subscriptions()
            .unwrap()
            .iter()
            .map(|r| r.instance_key)
            .collect();
        assert_eq!(left, vec![foreign]);
        drop((model, msg, owner));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4692: a correlation on the message shard gets the process its instance
    /// ran under at the consumption, from the owning shard, and not the one the
    /// instance migrated to since. A row whose consumption the owner has not
    /// projected, or whose owner is not hosted here, stays unattributed and is
    /// retried; a full page of those does not hold up the rows after it.
    #[test]
    fn correlations_are_attributed_from_the_owning_shards_snapshot() {
        use nanobpmn_engine_core::{MessageSubscriptionKind, compose_key};
        let (msg, owner) = (shard(), shard());
        let model = ReadModel::from_shards(vec![(0, msg.clone()), (1, owner.clone())]);
        let deployed = |key: Key, id: &str| Event::ProcessDeployed {
            deployment_key: 10,
            process_definition_key: key,
            version: 1,
            process: nanobpmn_engine_core::ProcessBuilder::new(id)
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let row = |instance: Key, sub: Key, message: Key| {
            [
                Event::MessageSubscriptionCreated {
                    start_message_key: None,
                    subscription_key: sub,
                    instance_key: instance,
                    element_instance_key: instance + 1,
                    element_id: "await".to_string(),
                    message_name: "m".to_string(),
                    correlation_key: "k".to_string(),
                    kind: MessageSubscriptionKind::IntermediateCatch,
                    process_id: None,
                },
                Event::RemoteMessageCorrelation {
                    subscription_key: sub,
                    message_key: message,
                    instance_key: instance,
                    element_instance_key: instance + 1,
                    element_id: "await".to_string(),
                    kind: MessageSubscriptionKind::IntermediateCatch,
                    variables: std::collections::BTreeMap::new(),
                    delivery_key: 0,
                    ack_partition: None,
                },
            ]
        };
        let (instance, foreign) = (compose_key(1, 100), compose_key(7, 100));
        // The unhosted owner's row sorts first and fills a page of one.
        let mut events = row(foreign, 501, 1).to_vec();
        events.extend(row(instance, 502, 2));
        msg.export(&events.iter().collect::<Vec<_>>()).unwrap();
        let mut create = created(instance);
        if let Event::ProcessInstanceCreated {
            process_definition_key,
            version,
            ..
        } = &mut create
        {
            (*process_definition_key, *version) = (21, 1);
        }
        owner
            .export(&[&deployed(21, "p"), &deployed(22, "q"), &create])
            .unwrap();

        let recorded = || -> Vec<(Key, Option<(String, Key)>)> {
            msg.correlated_message_subscriptions()
                .into_iter()
                .map(|r| (r.instance_key, r.definition.map(|d| (d.process_id, d.key))))
                .collect()
        };
        let mut attribution = CorrelationAttribution::default();
        assert_eq!(attribution.pass(&[&model], 1, 8), 0);
        assert_eq!(recorded(), [(foreign, None), (instance, None)]);

        // The owner consumes under `p`, then migrates to `q`.
        let migrated: Event = serde_json::from_value(serde_json::json!({
            "ProcessInstanceMigrated": {
                "instance_key": instance,
                "target_process_id": "q",
                "target_process_definition_key": 22,
                "element_mappings": [],
            }
        }))
        .unwrap();
        owner
            .export(&[
                &Event::MessageCorrelated {
                    subscription_key: 502,
                    message_key: 2,
                    instance_key: instance,
                    element_instance_key: instance + 1,
                    element_id: "await".to_string(),
                    variables: Default::default(),
                    boundary_element_id: None,
                },
                &migrated,
            ])
            .unwrap();
        assert_eq!(
            model
                .process_instance(instance)
                .unwrap()
                .process_definition_id,
            "q"
        );
        assert_eq!(attribution.pass(&[&model], 1, 8), 1);
        let attributed = [(foreign, None), (instance, Some(("p".to_string(), 21)))];
        assert_eq!(recorded(), attributed);
        // Nothing is left to fill.
        assert_eq!(attribution.pass(&[&model], 1, 8), 0);
        assert_eq!(recorded(), attributed);
    }

    /// #4692: after an upgrade, a correlation from before the snapshots existed
    /// is filled once its instance has ended, if that never migrated. Anything
    /// that leaves the process open keeps the row unattributed.
    #[test]
    fn a_legacy_correlation_of_an_unmigrated_instance_is_attributed() {
        use nanobpmn_engine_core::compose_key;
        let path = |n: &str| {
            std::env::temp_dir().join(format!("nano-4692-legacy-{}-{n}.db", std::process::id()))
        };
        let remove = |p: &std::path::Path| {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", p.display()));
            }
        };
        // (case, instance state, its elements (type, definition), filled)
        type Case = (
            &'static str,
            i64,
            &'static [(&'static str, &'static str)],
            bool,
        );
        let cases: [Case; 9] = [
            (
                "completed",
                1,
                &[("START_EVENT", "21"), ("RECEIVE_TASK", "21")],
                true,
            ),
            (
                "terminated",
                2,
                &[("START_EVENT", "21"), ("RECEIVE_TASK", "21")],
                true,
            ),
            (
                "running",
                0,
                &[("START_EVENT", "21"), ("RECEIVE_TASK", "21")],
                false,
            ),
            (
                "migrated",
                1,
                &[("START_EVENT", "22"), ("RECEIVE_TASK", "21")],
                false,
            ),
            (
                "migrated and back",
                1,
                &[
                    ("START_EVENT", "21"),
                    ("RECEIVE_TASK", "22"),
                    ("END_EVENT", "21"),
                ],
                false,
            ),
            // A seed from engine state has no finished elements.
            ("seeded", 1, &[("RECEIVE_TASK", "21")], false),
            (
                "worked on",
                1,
                &[("START_EVENT", "21"), ("SERVICE_TASK", "21")],
                true,
            ),
            // Something held the consuming element, so a migration back could
            // have taken it along.
            (
                "listened to",
                1,
                &[("START_EVENT", "21"), ("RECEIVE_TASK", "21")],
                false,
            ),
            (
                "failed",
                1,
                &[("START_EVENT", "21"), ("RECEIVE_TASK", "21")],
                false,
            ),
        ];
        let (msg_path, owner_path) = (path("msg"), path("owner"));
        remove(&msg_path);
        remove(&owner_path);
        let open = |p: &std::path::Path| Arc::new(ReadStore::open(Some(p)).unwrap());
        // Read connections to a file cannot write.
        let edit = |p: &std::path::Path,
                    f: &dyn Fn(&rusqlite::Connection) -> rusqlite::Result<()>| {
            f(&rusqlite::Connection::open(p).unwrap()).unwrap();
        };
        let fill = |msg: &Arc<ReadStore>, owner: &Arc<ReadStore>| {
            let model = ReadModel::from_shards(vec![(0, msg.clone()), (1, owner.clone())]);
            CorrelationAttribution::default().pass(&[&model], 10, 8)
        };
        {
            let (msg, owner) = (open(&msg_path), open(&owner_path));
            edit(&owner_path, &|c| {
                c.execute_batch(
                    "INSERT INTO process_definitions (process_id, key, version, xml) \
                         VALUES ('p', 21, 3, ''), ('q', 22, 1, '');",
                )?;
                Ok(())
            });
            for (n, (case, state, elements, _)) in (0u64..).zip(&cases) {
                let instance = compose_key(1, 100 * (n + 1));
                owner.export(&[&created(instance)]).unwrap();
                edit(&owner_path, &|c| {
                    c.execute(
                        "UPDATE process_instances SET state = ?2, \
                             process_definition_key = '21' WHERE key = ?1",
                        [instance as i64, *state],
                    )?;
                    for (at, (kind, definition)) in (1i64..).zip(*elements) {
                        c.execute(
                            &format!(
                                "INSERT INTO element_instances (element_instance_key, \
                                     instance_key, process_definition_id, \
                                     process_definition_key, element_id, element_type, state, \
                                     start_date_ms) \
                                     VALUES (?1, ?2, 'x', '{definition}', 'e', '{kind}', 1, 0)"
                            ),
                            [instance as i64 + at, instance as i64],
                        )?;
                    }
                    let (table, columns, values) = match *case {
                        "worked on" | "listened to" => (
                            "jobs",
                            "job_type, state, retries, created_at_ms",
                            "'t', 1, 1, 0",
                        ),
                        "failed" => (
                            "incidents",
                            "kind, state, reason, created_at_ms",
                            "1, 1, '', 0",
                        ),
                        _ => return Ok(()),
                    };
                    c.execute(
                        &format!(
                            "INSERT INTO {table} (key, instance_key, \
                                 element_instance_key, element_id, process_definition_id, \
                                 process_definition_key, {columns}) \
                                 VALUES (?1, ?2, ?3, 'e', 'x', '21', {values})"
                        ),
                        [instance as i64 + 50, instance as i64, instance as i64 + 2],
                    )?;
                    Ok(())
                });
                edit(&msg_path, &|c| {
                    c.execute(
                        "INSERT INTO correlated_message_subscriptions (message_key, \
                         subscription_key, instance_key, element_instance_key, element_id, \
                         message_name, correlation_key, correlation_time_ms, partition_id) \
                         VALUES (?1, 5, ?2, ?3, 'e', 'm', 'k', 0, 1)",
                        [n as i64 + 1, instance as i64, instance as i64 + 2],
                    )?;
                    Ok(())
                });
            }
            // Only an upgraded store vouches for rows from before it.
            assert_eq!(fill(&msg, &owner), 0);
            edit(&owner_path, &|c| {
                c.execute("UPDATE meta SET v = 61 WHERE k = 'schema_version'", [])?;
                Ok(())
            });
        }
        let (msg, owner) = (open(&msg_path), open(&owner_path));
        assert_eq!(fill(&msg, &owner), 3);
        for (row, (case, .., filled)) in msg.correlated_message_subscriptions().iter().zip(&cases) {
            let want = filled.then_some(("p", 21, 3));
            let got = row.definition.as_ref();
            let got = got.map(|d| (d.process_id.as_str(), d.key, d.version));
            assert_eq!(got, want, "{case}");
        }
        // The running one is filled by a later pass, after it has ended.
        let ended = compose_key(1, 300);
        owner
            .export(&[&Event::ProcessInstanceCompleted {
                instance_key: ended,
            }])
            .unwrap();
        // A rebuild may follow a loss: its rows vouch for nothing.
        let vouched = |store: &ReadStore| {
            use nanobpmn_read_model::query::resources::message_subscriptions::unmigrated_definitions;
            store
                .with_read_conn(|c| unmigrated_definitions(c, &[ended]))
                .unwrap()
                .len()
        };
        assert_eq!(vouched(&owner), 1);
        assert_eq!(fill(&msg, &owner), 1);
        owner.set_history_incomplete(false).unwrap();
        assert_eq!(vouched(&owner), 0, "an accepted loss");
        // Upgrades the owner's store once more, after `sql`.
        let upgrade = |sql: &str| {
            edit(&owner_path, &|c| {
                c.execute_batch(&format!(
                    "UPDATE meta SET v = 61 WHERE k = 'schema_version'; {sql}"
                ))
            });
            open(&owner_path)
        };
        drop(owner);
        let owner = upgrade("");
        assert_eq!(vouched(&owner), 0, "a loss accepted before the upgrade");
        drop(owner);
        let owner = upgrade("DELETE FROM meta WHERE k = 'history_incomplete'");
        assert_eq!(vouched(&owner), 1);
        owner.reset_for_replay([]).unwrap();
        let left = owner.with_read_conn(|c| {
            Ok(c.query_row(
                "SELECT COUNT(*) FROM meta WHERE k = 'correlation_legacy_rows'",
                [],
                |r| r.get::<_, i64>(0),
            )?)
        });
        assert_eq!(left.unwrap(), 0);
        drop((msg, owner));
        remove(&msg_path);
        remove(&owner_path);
    }

    /// #4692: the pass also fills a row a split store moved to its history
    /// before its owner projected the consumption.
    #[test]
    fn a_correlation_in_the_history_is_attributed_by_the_pass() {
        use nanobpmn_engine_core::{MessageSubscriptionKind, compose_key};

        use crate::split_history::{LogRange, SplitConfig};
        let dir = std::env::temp_dir().join(format!("nano-4692-pass-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let split = ReadStore::open_split(
            &dir.join("1.db"),
            SplitConfig {
                partition: 1,
                ..SplitConfig::default()
            },
            LogRange { floor: 0, end: 0 },
            0,
            Box::new(|| Some(u64::MAX)),
        )
        .unwrap();
        if split.split_rebuilding().unwrap() {
            split.finish_split_rebuild().unwrap();
        }
        let (msg, owner) = (Arc::new(split), shard());
        let model = ReadModel::from_shards(vec![(0, msg.clone()), (1, owner.clone())]);
        let instance = compose_key(1, 100);
        msg.export(&[
            &created(instance),
            &Event::MessageSubscriptionCreated {
                start_message_key: None,
                subscription_key: 5,
                instance_key: instance,
                element_instance_key: instance + 1,
                element_id: "e".to_string(),
                message_name: "m".to_string(),
                correlation_key: "k".to_string(),
                kind: MessageSubscriptionKind::IntermediateCatch,
                process_id: None,
            },
            &Event::RemoteMessageCorrelation {
                subscription_key: 5,
                message_key: 1,
                instance_key: instance,
                element_instance_key: instance + 1,
                element_id: "e".to_string(),
                kind: MessageSubscriptionKind::IntermediateCatch,
                variables: Default::default(),
                delivery_key: 0,
                ack_partition: None,
            },
            &Event::ProcessInstanceCompleted {
                instance_key: instance,
            },
        ])
        .unwrap();
        while msg.move_completed().unwrap().moved > 0 {}
        let moved = msg.unattributed_correlations(None, 10).unwrap();
        assert!(moved.is_empty(), "no longer hot");
        let mut attribution = CorrelationAttribution::default();
        assert_eq!(attribution.pass(&[&model], 1, 1), 0);
        owner
            .with_read_conn(|c| {
                c.execute(
                    "INSERT INTO process_definitions (process_id, key, version, xml) \
                     VALUES ('p', 21, 3, '')",
                    [],
                )?;
                c.execute(
                    "INSERT INTO message_correlation_definitions \
                       (message_key, subscription_key, instance_key, process_definition_key) \
                     VALUES (1, 5, ?1, '21')",
                    [instance as i64],
                )?;
                Ok(())
            })
            .unwrap();
        // A new start: only the sweep of the history can find it.
        let mut attribution = CorrelationAttribution::default();
        assert_eq!(attribution.pass(&[&model], 1, 1), 1);
        assert_eq!(attribution.pass(&[&model], 1, 1), 0);
        drop((model, msg));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4692: rows that stay unresolved do not delay new ones, whatever their
    /// order: with one row read per lane and pass, a new row is filled in the
    /// first pass after its instance's partition projected the consumption.
    /// A store two models share is one store, and the owning partition is
    /// found in either model.
    #[test]
    fn unresolved_correlations_do_not_delay_new_ones() {
        use nanobpmn_engine_core::compose_key;

        let store = || Arc::new(ReadStore::open(None).unwrap());
        let (msg, owner) = (store(), store());
        let base = ReadModel::from_shards(vec![(0, msg.clone())]);
        let view = ReadModel::from_shards(vec![(0, msg.clone()), (1, owner.clone())]);
        let models = [&view, &base];
        let correlate = |instance: Key, message: Key| seed_correlation(&msg, instance, message);
        let consume = |message: Key, instance: Key| seed_snapshot(&owner, instance, message);
        let recorded = |message: Key| {
            msg.correlated_message_subscriptions()
                .into_iter()
                .find(|r| r.message_key == message)
                .and_then(|r| r.definition)
                .map(|d| (d.process_id, d.key, d.version))
        };
        let p = Some(("p".to_string(), 21, 3));
        let mut attribution = CorrelationAttribution::default();
        // Never resolved: a hosted partition without a snapshot, and one that
        // is not hosted. The sweep needs a pass for each of them.
        for i in 0..20 {
            correlate(compose_key(1, 100 + i), 1 + i);
            correlate(compose_key(7, 100 + i), 50 + i);
        }
        assert_eq!(attribution.pass(&models, 1, 1), 0);
        // Projected before the pass, and after it.
        correlate(compose_key(1, 900), 900);
        consume(900, compose_key(1, 900));
        assert_eq!(attribution.pass(&models, 1, 1), 1);
        assert_eq!(recorded(900), p);
        correlate(compose_key(1, 901), 901);
        assert_eq!(attribution.pass(&models, 1, 1), 0);
        consume(901, compose_key(1, 901));
        assert_eq!(attribution.pass(&models, 1, 1), 1);
        assert_eq!(recorded(901), p);
        // #4692 review: the newest row goes, and a new one gets its `rowid`.
        msg.with_read_conn(|c| {
            c.execute(
                "DELETE FROM correlated_message_subscriptions WHERE message_key = 901",
                [],
            )?;
            Ok(())
        })
        .unwrap();
        correlate(compose_key(1, 902), 902);
        consume(902, compose_key(1, 902));
        assert_eq!(attribution.pass(&models, 1, 1), 1);
        assert_eq!(recorded(902), p);
        // #4692 review: the owner still has the snapshot of the instance that
        // used the keys before a recovery. It says nothing about this one.
        consume(903, compose_key(1, 800));
        correlate(compose_key(1, 903), 903);
        assert_eq!(attribution.pass(&models, 100, 8), 0);
        assert_eq!(recorded(903), None);
        // An old one is still reached by the sweep.
        consume(10, compose_key(1, 109));
        let filled: usize = (0..50).map(|_| attribution.pass(&models, 1, 1)).sum();
        assert_eq!(filled, 1);
        assert_eq!(recorded(10), p);
        assert_eq!(attribution.lanes.len(), 2);
        // A replaced store is forgotten.
        attribution.pass(&[&base], 1, 1);
        assert_eq!(attribution.lanes.len(), 1);
    }

    /// A correlation of `instance` held in `store`, without its process.
    fn seed_correlation(store: &ReadStore, instance: Key, message: Key) {
        store
            .with_read_conn(|c| {
                c.execute(
                    "INSERT INTO correlated_message_subscriptions (message_key, \
                       subscription_key, instance_key, element_instance_key, element_id, \
                       message_name, correlation_key, correlation_time_ms, partition_id) \
                     VALUES (?1, 5, ?2, 1, 'e', 'm', 'k', 0, 1)",
                    [message as i64, instance as i64],
                )?;
                Ok(())
            })
            .unwrap();
    }

    /// The consumption-time snapshot of a [`seed_correlation`] in its owner.
    fn seed_snapshot(owner: &ReadStore, instance: Key, message: Key) {
        owner
            .with_read_conn(|c| {
                c.execute(
                    "INSERT OR IGNORE INTO process_definitions \
                       (process_id, key, version, xml) VALUES ('p', 21, 3, '')",
                    [],
                )?;
                c.execute(
                    "INSERT INTO message_correlation_definitions \
                       (message_key, subscription_key, instance_key, process_definition_key) \
                     VALUES (?1, 5, ?2, '21')",
                    [message as i64, instance as i64],
                )?;
                Ok(())
            })
            .unwrap();
    }

    /// #4692 review: rows that arrive faster than the sweep reads, and are
    /// never attributed, do not keep it from the older ones.
    #[test]
    fn arriving_correlations_do_not_keep_the_sweep_from_older_ones() {
        use nanobpmn_engine_core::compose_key;
        let (msg, owner) = (shard(), shard());
        let model = ReadModel::from_shards(vec![(0, msg.clone()), (1, owner.clone())]);
        for message in 1..=3 {
            seed_correlation(&msg, compose_key(1, message), message);
        }
        let mut attribution = CorrelationAttribution::default();
        assert_eq!(attribution.pass(&[&model], 1, 1), 0);
        let mut next = 10;
        // The lowest and the highest of the old ones: each was read already or
        // is read later, whichever way the sweep goes.
        for message in [1, 3] {
            seed_snapshot(&owner, compose_key(1, message), message);
            let filled = (0..40).any(|_| {
                for _ in 0..2 {
                    seed_correlation(&msg, compose_key(7, next), next);
                    next += 1;
                }
                attribution.pass(&[&model], 1, 1) == 1
            });
            assert!(filled, "{message}");
        }
    }

    /// #4692 review: an owner whose snapshots cannot be read holds up its own
    /// rows only, and those until it can be read again. Definitions are on every
    /// shard, so one that cannot be read there holds up no row.
    #[test]
    fn an_unreadable_owner_does_not_stop_the_attribution_of_others() {
        use nanobpmn_engine_core::compose_key;
        let (msg, broken, healthy) = (shard(), shard(), shard());
        let model = ReadModel::from_shards(vec![
            (0, msg.clone()),
            (1, broken.clone()),
            (2, healthy.clone()),
        ]);
        let rename = |from: &str, to: &str| {
            broken
                .with_read_conn(|c| {
                    c.execute_batch(&format!("ALTER TABLE {from} RENAME TO {to}"))?;
                    Ok(())
                })
                .unwrap();
        };
        // Each once for the sweep, once for the new rows.
        for (table, filled, rows) in [
            ("message_correlation_definitions", [1, 1], [1, 11]),
            ("process_definitions", [2, 0], [21, 31]),
        ] {
            let mut attribution = CorrelationAttribution::default();
            for first in rows {
                for (owner, partition, message) in [(&broken, 1, first), (&healthy, 2, first + 1)] {
                    let instance = compose_key(partition, message);
                    seed_correlation(&msg, instance, message);
                    seed_snapshot(owner, instance, message);
                }
                rename(table, "aside");
                assert_eq!(attribution.pass(&[&model], 10, 1), filled[0], "{first}");
                rename("aside", table);
                assert_eq!(attribution.pass(&[&model], 10, 1), filled[1], "{first}");
            }
        }
    }

    /// A `ProcessInstanceCreated` carrying a parent linkage, so a call-activity
    /// hierarchy can be seeded event-first.
    fn created_with_parent(instance_key: Key, parent_pi: Key, parent_ei: Key) -> Event {
        Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: Some(parent_pi),
            parent_element_instance_key: Some(parent_ei),
        }
    }

    /// #4309: the keyed process-id read and the SQL-aggregated groups agree
    /// with the full definition listing across a lagging shard (the lagging
    /// shard is consulted first, so its stale `is_latest` must not win).
    #[test]
    fn keyed_definition_reads_match_the_full_listing_across_lagging_shards() {
        use nanobpmn_engine_core::ProcessBuilder;
        let pd = |key: u64, id: &str, version: i32| Event::ProcessDeployed {
            deployment_key: key,
            process_definition_key: key,
            version,
            process: ProcessBuilder::new(id)
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let lagging = shard();
        let current = shard();
        lagging.export(&[&pd(10, "p", 1), &pd(11, "q", 1)]).unwrap();
        current
            .export(&[&pd(10, "p", 1), &pd(11, "q", 1), &pd(20, "p", 2)])
            .unwrap();
        let model = ReadModel::from_shards(vec![(0, lagging), (1, current)]);
        let all = model.process_definitions();

        let mut want: Vec<(u64, String, bool)> = all
            .iter()
            .filter(|r| r.process_id == "p")
            .map(|r| (r.key, r.process_id.clone(), r.is_latest))
            .collect();
        want.sort();
        let mut got: Vec<(u64, String, bool)> = model
            .process_definitions_by_process_ids(&["p".to_string(), "missing".to_string()])
            .unwrap()
            .iter()
            .map(|r| (r.key, r.process_id.clone(), r.is_latest))
            .collect();
        got.sort();
        assert_eq!(got, want);
        assert_eq!(got, vec![(10, "p".into(), false), (20, "p".into(), true)]);
        assert!(
            model
                .process_definitions_by_process_ids(&[])
                .unwrap()
                .is_empty()
        );

        let groups: Vec<(String, u64, i32, u64)> = model
            .process_definition_groups()
            .unwrap()
            .into_iter()
            .map(|g| {
                (
                    g.process_id,
                    g.latest_key,
                    g.latest_version,
                    g.version_count,
                )
            })
            .collect();
        assert_eq!(
            groups,
            vec![("p".to_string(), 20, 2, 2), ("q".to_string(), 11, 1, 1)]
        );
    }

    /// #4326 review: after v1 is deleted and v3 deployed, a lagging shard can
    /// hold {v1, v2} while another holds {v2, v3}. The group count must be the
    /// distinct versions across shards (3), as the versions listing reports.
    #[test]
    fn definition_group_count_is_distinct_versions_across_non_nested_shards() {
        use nanobpmn_engine_core::ProcessBuilder;
        let pd = |key: u64, version: i32| Event::ProcessDeployed {
            deployment_key: key,
            process_definition_key: key,
            version,
            process: ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let lagging = shard();
        let current = shard();
        lagging.export(&[&pd(10, 1), &pd(12, 2)]).unwrap();
        current.export(&[&pd(12, 2), &pd(20, 3)]).unwrap();
        let model = ReadModel::from_shards(vec![(0, lagging), (1, current)]);
        let versions = model
            .process_definitions_by_process_ids(&["p".to_string()])
            .unwrap();
        let groups = model.process_definition_groups().unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].latest_key, 20);
        assert_eq!(groups[0].version_count, versions.len() as u64);
        assert_eq!(groups[0].version_count, 3);
    }

    /// #4325 review: the bounded definition window is enforced on the
    /// key-deduplicated union across shards, not per shard. Replicated rows fit
    /// at the cap after dedup, a union of non-nested shards past the cap is
    /// rejected even though each shard fits, and `is_latest` is re-derived
    /// when a lagging shard is read first.
    #[test]
    fn definition_window_is_enforced_on_the_deduplicated_union() {
        use nanobpmn_engine_core::ProcessBuilder;
        let pd = |key: u64, version: i32| Event::ProcessDeployed {
            deployment_key: key,
            process_definition_key: key,
            version,
            process: ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        // Lagging shard first: {v1, v2} vs {v1, v2, v3}; 3 distinct rows.
        let lagging = shard();
        let current = shard();
        lagging.export(&[&pd(10, 1), &pd(11, 2)]).unwrap();
        current
            .export(&[&pd(10, 1), &pd(11, 2), &pd(12, 3)])
            .unwrap();
        let model = ReadModel::from_shards(vec![(0, lagging), (1, current)]);
        let mut got: Vec<(u64, bool)> = model
            .process_definitions_within(3)
            .unwrap()
            .expect("3 distinct rows fit a window of 3 after dedup")
            .iter()
            .map(|r| (r.key, r.is_latest))
            .collect();
        got.sort();
        assert_eq!(got, vec![(10, false), (11, false), (12, true)]);
        assert!(model.process_definitions_within(2).unwrap().is_none());

        // Non-nested shards: each holds 2 (fits a window of 2), the union 3.
        let a = shard();
        let b = shard();
        a.export(&[&pd(10, 1), &pd(11, 2)]).unwrap();
        b.export(&[&pd(11, 2), &pd(12, 3)]).unwrap();
        let model = ReadModel::from_shards(vec![(0, a), (1, b)]);
        assert!(model.process_definitions_within(2).unwrap().is_none());
        assert_eq!(
            model.process_definitions_within(3).unwrap().unwrap().len(),
            3
        );
    }

    /// #4325 review: a shard-less observer serves the window from its
    /// definition mirror, at the cap and rejecting past it.
    #[test]
    fn definition_window_reads_the_shardless_mirror() {
        use nanobpmn_engine_core::ProcessBuilder;
        let pd = |key: u64, version: i32| Event::ProcessDeployed {
            deployment_key: key,
            process_definition_key: key,
            version,
            process: ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let model = ReadModel::from_shards(Vec::new());
        model
            .replace_definition_mirror(&[pd(10, 1), pd(11, 2)])
            .unwrap();
        let rows = model.process_definitions_within(2).unwrap().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows.iter().filter(|r| r.is_latest).count(), 1);
        assert!(model.process_definitions_within(1).unwrap().is_none());
    }

    /// #2284 shard lag: one shard holds p v1, another p v1+v2 (and likewise a
    /// DMN v1 vs v2). The merged listings must mark exactly one process version
    /// latest and return only the newest decision/DRG per id.
    #[test]
    fn definition_listings_resolve_latest_across_lagging_shards() {
        use nanobpmn_engine_core::{ProcessBuilder, dmn::DecisionRequirementsGraph};
        let proc = || {
            ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap()
        };
        let pd = |key: u64, version: i32| Event::ProcessDeployed {
            deployment_key: key,
            process_definition_key: key,
            version,
            process: proc(),
        };
        let dmn = |key: u64, version: i32| {
            vec![
                Event::DecisionRequirementsDeployed {
                    deployment_key: key,
                    decision_requirements_key: key,
                    version,
                    drg: DecisionRequirementsGraph {
                        id: "drg".to_string(),
                        name: "drg".to_string(),
                        namespace: String::new(),
                        decisions: Vec::new(),
                        xml: String::new(),
                    },
                },
                Event::DecisionDeployed {
                    deployment_key: key,
                    decision_requirements_key: key,
                    decision_key: key + 1,
                    decision_id: "d".to_string(),
                    decision_name: "d".to_string(),
                    version,
                },
            ]
        };
        let lagging = shard();
        let current = shard();
        lagging.export(&[&pd(10, 1)]).unwrap();
        lagging
            .export(&dmn(30, 1).iter().collect::<Vec<_>>())
            .unwrap();
        current.export(&[&pd(10, 1), &pd(20, 2)]).unwrap();
        current
            .export(&dmn(30, 1).iter().collect::<Vec<_>>())
            .unwrap();
        current
            .export(&dmn(40, 2).iter().collect::<Vec<_>>())
            .unwrap();
        let model = ReadModel::from_shards(vec![(0, lagging), (1, current)]);

        let mut procs: Vec<(i32, bool)> = model
            .process_definitions()
            .iter()
            .map(|r| (r.version, r.is_latest))
            .collect();
        procs.sort();
        assert_eq!(procs, vec![(1, false), (2, true)]);

        let decs = model.decision_definitions();
        assert_eq!(decs.len(), 1);
        assert_eq!(decs[0].version, 2);
        let drgs = model.decision_requirements();
        assert_eq!(drgs.len(), 1);
        assert_eq!(drgs[0].version, 2);

        // #4310: the bounded query-layer reads the search fallbacks use agree
        // with the loader reconciled THEN filtered — the lagging shard's v1
        // never surfaces, not even under a filter only it matches.
        use nanobpmn_read_model::query::{Op, Predicate, Value};
        let eq = |field: &str, v: Value| vec![Predicate::new(field, Op::Eq, vec![v])];
        let dec = |p: &[Predicate]| {
            let (rows, more) = model
                .decision_definitions_matching(p, 100, &|_| true)
                .unwrap();
            assert!(!more);
            rows.iter()
                .map(|r| (r.decision_id.clone(), r.version))
                .collect::<Vec<_>>()
        };
        assert_eq!(dec(&[]), vec![("d".to_string(), 2)]);
        assert_eq!(
            dec(&eq("decisionDefinitionId", Value::Text("d".into()))),
            vec![("d".to_string(), 2)]
        );
        assert!(dec(&eq("version", Value::Int(1))).is_empty());
        let drg = |p: &[Predicate]| {
            let (rows, more) = model
                .decision_requirements_matching(p, 100, &|_| true)
                .unwrap();
            assert!(!more);
            rows.iter()
                .map(|r| (r.drg_id.clone(), r.version))
                .collect::<Vec<_>>()
        };
        assert_eq!(drg(&[]), vec![("drg".to_string(), 2)]);
        assert!(drg(&eq("version", Value::Int(1))).is_empty());
        // The cap bounds the read and reports that more rows match.
        let (rows, more) = model
            .decision_definitions_matching(&[], 0, &|_| true)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(more);
        // #4357 review: the cap counts reconciled rows — the id both shards
        // hold (and the lagging shard's stale version) is one match, so a
        // cap of one is not exceeded.
        let (rows, more) = model
            .decision_definitions_matching(&[], 1, &|_| true)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(!more);
        let (rows, more) = model
            .decision_requirements_matching(&[], 1, &|_| true)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(!more);
        // #4357 review: the caller's residual (scope, advanced matcher)
        // runs before the cap, so rows it rejects never exhaust it.
        let (rows, more) = model
            .decision_definitions_matching(&[], 0, &|_| false)
            .unwrap();
        assert!(rows.is_empty());
        assert!(!more);
    }

    /// #4357 review: a bounded matching read pages a shard in chunks, and a
    /// redeploy landing between two chunks moves an already-read id to a
    /// higher key. Every chunk must read the same snapshot, so the search
    /// fallbacks never return both versions of an id (a single shard skips
    /// the cross-shard reconciliation) — for definitions and requirements.
    #[test]
    fn matching_reads_one_snapshot_across_chunks() {
        use std::cell::Cell;

        use nanobpmn_engine_core::dmn::DecisionRequirementsGraph;
        let dmn = |key: u64, id: &str, version: i32| {
            vec![
                Event::DecisionRequirementsDeployed {
                    deployment_key: key,
                    decision_requirements_key: key,
                    version,
                    drg: DecisionRequirementsGraph {
                        id: format!("drg-{id}"),
                        name: id.to_string(),
                        namespace: String::new(),
                        decisions: Vec::new(),
                        xml: String::new(),
                    },
                },
                Event::DecisionDeployed {
                    deployment_key: key,
                    decision_requirements_key: key,
                    decision_key: key + 1,
                    decision_id: id.to_string(),
                    decision_name: id.to_string(),
                    version,
                },
            ]
        };
        let path = std::env::temp_dir().join(format!(
            "nano-matching-snapshot-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let store = Arc::new(ReadStore::open(Some(&path)).expect("open file store"));
        // `d` first, then fillers, so the first chunk (cap 2 -> chunk 3)
        // holds `d` v1 and the redeploy lands after it.
        for (key, id) in [(10u64, "d"), (20, "x1"), (30, "x2"), (40, "x3")] {
            store
                .export(&dmn(key, id, 1).iter().collect::<Vec<_>>())
                .unwrap();
        }
        let model = ReadModel::from_shards(vec![(0, Arc::clone(&store))]);
        let redeploy = |done: &Cell<bool>| {
            if !done.replace(true) {
                store
                    .export(&dmn(100, "d", 2).iter().collect::<Vec<_>>())
                    .unwrap();
            }
        };
        let done = Cell::new(false);
        let (rows, _) = model
            .decision_definitions_matching(&[], 2, &|r| {
                redeploy(&done);
                r.decision_id == "d"
            })
            .unwrap();
        assert!(done.get());
        assert_eq!(rows.len(), 1, "one version of `d`, never both");

        let done = Cell::new(false);
        store
            .export(&dmn(50, "x4", 1).iter().collect::<Vec<_>>())
            .unwrap();
        let redeploy_drg = |done: &Cell<bool>| {
            if !done.replace(true) {
                store
                    .export(&dmn(200, "x1", 2).iter().collect::<Vec<_>>())
                    .unwrap();
            }
        };
        let (rows, _) = model
            .decision_requirements_matching(&[], 2, &|r| {
                redeploy_drg(&done);
                r.drg_id == "drg-x1"
            })
            .unwrap();
        assert!(done.get());
        assert_eq!(rows.len(), 1, "one version of `drg-x1`, never both");
        drop(model);
        drop(store);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// #4357 review: both definition shards supply `d` v1, then one moves to
    /// v2 before reconciliation probes. The id must not vanish: the newer
    /// row is collected when it matches, for definitions and requirements.
    #[test]
    fn matching_reconciliation_keeps_an_id_redeployed_after_collection() {
        use std::cell::Cell;

        use nanobpmn_engine_core::dmn::DecisionRequirementsGraph;
        let dmn = |key: u64, version: i32| {
            vec![
                Event::DecisionRequirementsDeployed {
                    deployment_key: key,
                    decision_requirements_key: key,
                    version,
                    drg: DecisionRequirementsGraph {
                        id: "drg".to_string(),
                        name: "drg".to_string(),
                        namespace: String::new(),
                        decisions: Vec::new(),
                        xml: String::new(),
                    },
                },
                Event::DecisionDeployed {
                    deployment_key: key,
                    decision_requirements_key: key,
                    decision_key: key + 1,
                    decision_id: "d".to_string(),
                    decision_name: "d".to_string(),
                    version,
                },
            ]
        };
        for requirements in [false, true] {
            let a = shard();
            let b = shard();
            for s in [&a, &b] {
                s.export(&dmn(10, 1).iter().collect::<Vec<_>>()).unwrap();
            }
            let model = ReadModel::from_shards(vec![(0, Arc::clone(&a)), (1, b)]);
            let calls = Cell::new(0usize);
            // The second `keep` call is the last shard's collected v1 row:
            // advance the first (already collected) shard to v2 then.
            let advance = || {
                calls.set(calls.get() + 1);
                if calls.get() == 2 {
                    a.export(&dmn(20, 2).iter().collect::<Vec<_>>()).unwrap();
                }
            };
            let versions: Vec<i32> = if requirements {
                let (rows, _) = model
                    .decision_requirements_matching(&[], 100, &|_| {
                        advance();
                        true
                    })
                    .unwrap();
                rows.iter().map(|r| r.version).collect()
            } else {
                let (rows, _) = model
                    .decision_definitions_matching(&[], 100, &|_| {
                        advance();
                        true
                    })
                    .unwrap();
                rows.iter().map(|r| r.version).collect()
            };
            assert!(calls.get() >= 2);
            assert_eq!(versions, vec![2], "requirements={requirements}");
        }
    }

    /// The bounded newest-first page merges shards exactly like a full
    /// load-sort-slice would, for every offset/limit window.
    #[test]
    fn newest_process_instances_merges_shards_like_a_full_sort() {
        let s0 = shard();
        let s1 = shard();
        for k in [1u64, 4, 5, 9] {
            s0.export(&[&created(k)]).unwrap();
        }
        for k in [2u64, 3, 7, 8] {
            s1.export(&[&created(k)]).unwrap();
        }
        let model = ReadModel::from_shards(vec![(0, s0), (1, s1)]);
        assert_eq!(model.instance_count(), 8);
        let mut all: Vec<u64> = model.process_instances().iter().map(|r| r.key).collect();
        all.sort_by_key(|k| std::cmp::Reverse(*k));
        for offset in 0..10 {
            for limit in 0..10 {
                let got: Vec<u64> = model
                    .newest_process_instances(offset, limit)
                    .iter()
                    .map(|r| r.key)
                    .collect();
                let want: Vec<u64> = all.iter().copied().skip(offset).take(limit).collect();
                assert_eq!(got, want, "offset {offset} limit {limit}");
                let got: Vec<u64> = model
                    .oldest_process_instances(offset, limit)
                    .iter()
                    .map(|r| r.key)
                    .collect();
                let want: Vec<u64> = all.iter().rev().copied().skip(offset).take(limit).collect();
                assert_eq!(got, want, "oldest: offset {offset} limit {limit}");
            }
        }
    }

    /// `root_process_instance_key` walks the `parentProcessInstanceKey` chain to
    /// the top-level ancestor (C8 parity, issue #977): a top-level instance roots
    /// to its own key, and a call-activity child — however deeply nested — roots
    /// to the top-level instance. The walk crosses partitions, so seed parent,
    /// child and grandchild onto three different shards and route point lookups
    /// through the merged model.
    #[test]
    fn root_process_instance_key_walks_the_parent_chain_across_partitions() {
        use nanobpmn_engine_core::compose_key;

        let root = compose_key(0, 10); // top-level, no parent
        let child = compose_key(1, 20); // parent = root, via call-activity EI 111
        let grandchild = compose_key(2, 30); // parent = child, via call-activity EI 222

        let s0 = shard();
        let s1 = shard();
        let s2 = shard();
        s0.export(&[&created(root)]).unwrap();
        s1.export(&[&created_with_parent(child, root, 111)])
            .unwrap();
        s2.export(&[&created_with_parent(grandchild, child, 222)])
            .unwrap();
        let model = ReadModel::from_shards(vec![(0, s0), (1, s1), (2, s2)]);

        // Top-level self-roots; every descendant roots to the top-level ancestor.
        assert_eq!(model.root_process_instance_key(root), root);
        assert_eq!(model.root_process_instance_key(child), root);
        assert_eq!(model.root_process_instance_key(grandchild), root);

        // Child lookups fan out to every shard: each child lives on a shard
        // other than its parent's, so routing to the parent's shard alone
        // would return nothing here.
        assert_eq!(model.child_process_instance_keys(root), vec![child]);
        assert_eq!(model.child_process_instance_keys(child), vec![grandchild]);
        assert!(model.child_process_instance_keys(grandchild).is_empty());
    }

    /// Best-effort boundaries: an unknown starting key self-roots (no row to
    /// walk), and if an ancestor row is missing the walk stops at the furthest
    /// ancestor key it could observe rather than fabricating a different root.
    #[test]
    fn root_process_instance_key_is_best_effort_at_missing_boundaries() {
        let s0 = shard();
        // `child` names a parent (7777) whose row was never projected/pruned.
        let child = 2000u64;
        s0.export(&[&created_with_parent(child, 7777, 111)])
            .unwrap();
        let model = ReadModel::from_shards(vec![(0, s0)]);

        // Unknown key: nothing to walk, roots to itself.
        assert_eq!(model.root_process_instance_key(9999), 9999);
        // Known child with an absent parent: the furthest known ancestor is the
        // parent key itself, so that is the reported root (not the child).
        assert_eq!(model.root_process_instance_key(child), 7777);
    }
}
