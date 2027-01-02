//! The history comparison of a go-live (ADR 0074 section 4, #4542).
//!
//! Both nodes read their whole history before the write pause and follow its
//! changes from there on ([`HistoryTracker`]), so that at the fence position
//! `F` each knows its totals at once. The steps, all before the drain:
//!
//! 1. the source holds its retention and names its position (`begin`);
//! 2. the standby reaches that position, then names the instances that
//!    retention may have evicted; the source answers with those it no longer
//!    has (`absent`), and neither side counts them;
//! 3. both start their tracker (`compare`); the standby polls (`poll`) until
//!    both have read their history.
//!
//! The drain names the comparison and keeps it until it is fenced or ends, so
//! retention waits as long. A new comparison takes over the retention hold, so
//! it first ends an unfinished drain, and none begins once the source is
//! fenced. The standby sends its totals at `F` with the fence
//! request; the source reads its own then, and fences only when they are equal.
//! A comparison the standby no longer asks for ends by itself after [`LEASE`],
//! so retention never waits for a standby that is gone.

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use nano_server_storage::basecopy::history_digest::CopyTableDigest;
use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::digest::{HistoryDigest, SchemaInfo, open_for_digest, schema_info};
use nanobpmn_read_model::history_tracker::{
    self, Evictable, HistoryHold, HistoryTracker, live_plan, live_schema,
};

use super::handover::{
    REQUEST_TIMEOUT, Refusal, conflict, detached, internal, parse, post, post_async, without_drain,
};
use super::*;

const HISTORY_PATH: &str = "/standby/v1/handover/history";
/// How long the source keeps a comparison nobody asks about.
const LEASE: Duration = Duration::from_secs(60);
/// How often the standby renews that lease, whatever else it is doing.
const RENEW: Duration = Duration::from_secs(1);
/// The most keys one request names.
const PAGE: usize = 10_000;

/// [`LEASE`], or a short one under the test hook.
fn lease() -> Duration {
    if nano_server_storage::handover::hooked("source-short-lease") {
        return Duration::from_secs(5);
    }
    LEASE
}

/// A read model's history schema, as the two nodes exchange it.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct Schema {
    version: i64,
    /// The hashing rules of the release that sends this (#4418).
    digest_rules: u32,
    /// The newest schema version the sender's release knows (#5137). A peer
    /// that predates the field is a release whose plan knows version 60.
    #[serde(default = "unsent_release_version")]
    release_version: i64,
    tables: std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
}

/// [`Schema::release_version`] of a peer that does not send it: every
/// release before the field leaves out only the version-0 node-local columns.
/// A fixed value, not this build's constant.
fn unsent_release_version() -> i64 {
    60
}

impl From<SchemaInfo> for Schema {
    fn from(info: SchemaInfo) -> Self {
        let SchemaInfo {
            version,
            digest_rules,
            release_version,
            tables,
        } = info;
        Self {
            version,
            digest_rules,
            release_version,
            tables,
        }
    }
}

impl Schema {
    fn of(store: &ReadStore) -> Result<Self, String> {
        let path = store.path().ok_or("the read model is in memory")?;
        let conn = open_for_digest(path).map_err(|e| e.to_string())?;
        Ok(live_schema(schema_info(&conn).map_err(|e| e.to_string())?).into())
    }

    fn info(self) -> SchemaInfo {
        SchemaInfo {
            version: self.version,
            digest_rules: self.digest_rules,
            release_version: self.release_version,
            tables: self.tables,
        }
    }
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Instances,
    Tombstones,
    Correlations,
}

impl From<Evictable> for Kind {
    fn from(e: Evictable) -> Self {
        match e {
            Evictable::Instances => Self::Instances,
            Evictable::Tombstones => Self::Tombstones,
            Evictable::Correlations => Self::Correlations,
        }
    }
}

impl From<Kind> for Evictable {
    fn from(k: Kind) -> Self {
        match k {
            Kind::Instances => Self::Instances,
            Kind::Tombstones => Self::Tombstones,
            Kind::Correlations => Self::Correlations,
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "step", rename_all = "snake_case")]
enum Request {
    Begin {
        journal: String,
    },
    Absent {
        id: String,
        kind: Kind,
        keys: Vec<i64>,
    },
    Compare {
        id: String,
        schema: Schema,
    },
    Poll {
        id: String,
    },
    End {
        id: String,
    },
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "reply", rename_all = "snake_case")]
enum Reply {
    Begun {
        id: String,
        /// Retention evicts nothing that ends after this position.
        position: u64,
        schema: Schema,
    },
    Absent {
        keys: Vec<i64>,
    },
    Ready {
        ready: bool,
    },
    Ended,
}

/// Where one side's comparison stands.
enum Stage {
    /// Retention waits, and the evicted instances are being named.
    Held {
        hold: HistoryHold,
        evicted: HashSet<i64>,
    },
    Tracking(HistoryTracker),
}

// ----------------------------------------------------------------- source

/// The source's side of a comparison.
pub(super) struct Comparison {
    id: String,
    stage: Option<Stage>,
    until: Instant,
}

impl Drop for Comparison {
    /// The end waits for the store's writers, so not on the caller's thread.
    fn drop(&mut self) {
        if let Some(stage) = self.stage.take() {
            #[cfg(test)]
            let Some(stage) = late_end::keep(stage) else {
                return;
            };
            let end = std::thread::Builder::new().name("history-end".into());
            // Without a thread the closure, and so the stage, is dropped here.
            let _ = end.spawn(move || drop(stage));
        }
    }
}

impl Comparison {
    fn ready(&self) -> Result<bool, String> {
        match &self.stage {
            Some(Stage::Tracking(t)) => t.ready(),
            _ => Ok(false),
        }
    }

    /// The source's history at `position`, once it wrote nothing past it.
    pub(super) fn totals(&self, position: u64) -> Result<HistoryDigest, String> {
        match &self.stage {
            Some(Stage::Tracking(t)) => totals_at(t, position),
            _ => Err("the history comparison has not started".into()),
        }
    }
}

fn totals_at(tracker: &HistoryTracker, position: u64) -> Result<HistoryDigest, String> {
    let totals = tracker.totals()?;
    if u64::try_from(totals.exported_position) != Ok(position) {
        return Err(format!(
            "the history is at {}, not at the fence position {position}",
            totals.exported_position
        ));
    }
    Ok(totals)
}

/// The one comparison this source takes part in.
static COMPARISON: Mutex<Option<Comparison>> = Mutex::new(None);

fn comparison() -> std::sync::MutexGuard<'static, Option<Comparison>> {
    COMPARISON.lock().unwrap_or_else(|e| e.into_inner())
}

fn unknown() -> Refusal {
    conflict("the source no longer has this history comparison; run `standby go-live` again")
}

/// Takes the comparison `id` for a drain, once it is ready.
pub(super) fn take_ready(id: &str) -> Result<Comparison, Refusal> {
    let mut current = comparison();
    let ready = match current.as_ref() {
        Some(c) if c.id == id => c.ready().map_err(conflict)?,
        _ => return Err(unknown()),
    };
    if !ready {
        return Err(conflict("the source is still reading its history"));
    }
    current.take().ok_or_else(unknown)
}

pub(super) fn source_router() -> axum::Router {
    axum::Router::new().route(HISTORY_PATH, axum::routing::post(history_route))
}

async fn history_route(headers: HeaderMap, body: axum::body::Bytes) -> Response {
    detached(&headers, async move {
        let request: Request = parse(&body)?;
        let Request::Begin { journal } = request else {
            return tokio::task::spawn_blocking(move || step(request))
                .await
                .map_err(internal)?;
        };
        // Before it ends another go-live's drain.
        nano_server_storage::handover::check_platform().map_err(conflict)?;
        check_journal(Some(&journal)).map_err(conflict)?;
        let no_drain = without_drain().await?;
        let (id, reply) = tokio::task::spawn_blocking(begin)
            .await
            .map_err(internal)??;
        drop(no_drain);
        tokio::spawn(expire(id));
        Ok(reply)
    })
    .await
}

/// Ends the comparison `id` once its lease ran out.
async fn expire(id: String) {
    loop {
        let lease = end_lapsed(&mut comparison(), &id, Instant::now());
        match lease {
            Lease::Until(until) => tokio::time::sleep_until(until.into()).await,
            Lease::Lapsed => {
                tracing::warn!("the standby stopped asking for the history comparison; it ended");
                return;
            }
            Lease::Gone => return,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Lease {
    Until(Instant),
    /// It had run out, and the comparison is now ended.
    Lapsed,
    /// The comparison ended before, or a newer one replaced it.
    Gone,
}

/// Ends the comparison `id` if its lease ran out by `now`. The caller holds
/// the lock for both, so a renewal comes either before the look at the lease,
/// and counts, or after the end, and is refused.
fn end_lapsed(current: &mut Option<Comparison>, id: &str, now: Instant) -> Lease {
    match current {
        Some(c) if c.id == id && c.until > now => Lease::Until(c.until),
        Some(c) if c.id == id => {
            *current = None;
            Lease::Lapsed
        }
        _ => Lease::Gone,
    }
}

fn end(id: &str) {
    let mut current = comparison();
    if current.as_ref().is_some_and(|c| c.id == id) {
        *current = None;
    }
}

/// Starts a comparison, which replaces an earlier one. Only while there is no
/// drain ([`without_drain`]).
fn begin() -> Result<(String, Reply), Refusal> {
    let (source, shard) = crate::base_copy_trigger::registered()?;
    let schema = Schema::of(&shard).map_err(internal)?;
    let hold = HistoryHold::take(shard);
    let id = uuid::Uuid::new_v4().simple().to_string();
    // Read after the hold: what retention took ended before this.
    let position = source
        .shared
        .total_events
        .load(std::sync::atomic::Ordering::Acquire);
    *comparison() = Some(Comparison {
        id: id.clone(),
        stage: Some(Stage::Held {
            hold,
            evicted: HashSet::new(),
        }),
        until: Instant::now() + lease(),
    });
    let reply = Reply::Begun {
        id: id.clone(),
        position,
        schema,
    };
    Ok((id, reply))
}

/// Takes the running comparison one step further, or ends it.
fn step(request: Request) -> Result<Reply, Refusal> {
    let (_, shard) = crate::base_copy_trigger::registered()?;
    let id = match &request {
        Request::Begin { .. } => return Err(internal("a comparison begins elsewhere")),
        Request::End { id } => {
            end(id);
            return Ok(Reply::Ended);
        }
        Request::Absent { id, .. } | Request::Compare { id, .. } | Request::Poll { id } => {
            id.clone()
        }
    };
    let mut current = comparison();
    let current = current.as_mut().filter(|c| c.id == id);
    let current = current.ok_or_else(unknown)?;
    let reply = match request {
        Request::Absent { kind, keys, .. } => {
            let Some(Stage::Held { evicted, .. }) = &mut current.stage else {
                return Err(conflict("the history comparison already started"));
            };
            let keys = history_tracker::absent(&shard, kind.into(), &keys).map_err(internal)?;
            evicted.extend(&keys);
            Reply::Absent { keys }
        }
        Request::Compare { schema, .. } => {
            let (hold, evicted) = match current.stage.take() {
                Some(Stage::Held { hold, evicted }) => (hold, evicted),
                other => {
                    // A repeated request must not end the one that runs.
                    current.stage = other;
                    return Err(conflict("the history comparison already started"));
                }
            };
            let ours = Schema::of(&shard).map_err(internal)?.info();
            let tracker = track(hold, evicted, &ours, &schema.info()).map_err(conflict)?;
            current.stage = Some(Stage::Tracking(tracker));
            Reply::Ready { ready: false }
        }
        _ => Reply::Ready {
            ready: current.ready().map_err(conflict)?,
        },
    };
    current.until = Instant::now() + lease();
    Ok(reply)
}

/// Starts to follow a store's history; `source` and `standby` are the two
/// schemas the comparison is between.
fn track(
    hold: HistoryHold,
    evicted: HashSet<i64>,
    source: &SchemaInfo,
    standby: &SchemaInfo,
) -> Result<HistoryTracker, String> {
    let plan = live_plan(source, standby).ok_or_else(|| {
        format!(
            "the history of schema versions {} and {} cannot be compared, so this standby \
             cannot take over",
            source.version, standby.version
        )
    })?;
    HistoryTracker::start(
        hold,
        plan,
        evicted,
        crate::base_copy_trigger::wal_budget_bytes(),
    )
}

// ---------------------------------------------------------------- standby

/// The standby's side of a comparison.
pub(super) struct Follower<'a> {
    remote: &'a Remote,
    handle: &'a tokio::runtime::Handle,
    journal: String,
    begun: Option<Begun>,
}

struct Begun {
    id: String,
    position: u64,
    source: SchemaInfo,
    tracker: Option<HistoryTracker>,
    source_ready: bool,
    _renewal: Renewal,
}

/// Keeps the source's comparison alive until this is dropped. The rounds alone
/// do not: one that writes a checkpoint or applies a large batch can take
/// longer than [`LEASE`].
struct Renewal(tokio::task::JoinHandle<()>);

impl Renewal {
    fn start(remote: &Remote, handle: &tokio::runtime::Handle, id: String) -> Self {
        let remote = remote.clone();
        Self(handle.spawn(async move {
            let request = Request::Poll { id };
            loop {
                tokio::time::sleep(RENEW).await;
                let answer = post_async(&remote, HISTORY_PATH, &request, REQUEST_TIMEOUT).await;
                // The comparison failed or is over, or a drain has taken it.
                // The rounds report a failure; any other error may pass.
                if matches!(answer, Err((Some(StatusCode::CONFLICT), _))) {
                    return;
                }
            }
        }))
    }
}

impl Drop for Renewal {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<'a> Follower<'a> {
    pub(super) fn new(
        remote: &'a Remote,
        handle: &'a tokio::runtime::Handle,
        journal: String,
    ) -> Self {
        Self {
            remote,
            handle,
            journal,
            begun: None,
        }
    }

    /// Whether the source holds its retention for this comparison.
    pub(super) fn begun(&self) -> bool {
        self.begun.is_some()
    }

    fn ask(&self, request: &Request) -> Result<Reply, String> {
        let raw = post(
            self.remote,
            self.handle,
            HISTORY_PATH,
            request,
            REQUEST_TIMEOUT,
        )
        .map_err(|(_, e)| e)?;
        serde_json::from_slice(&raw).map_err(|e| e.to_string())
    }

    /// Takes the comparison one step further. Returns its id once both sides
    /// have read their history, so that a drain can name it.
    pub(super) fn advance(
        &mut self,
        store: &Arc<ReadStore>,
        position: u64,
    ) -> Result<Option<String>, String> {
        let unexpected = || "the source's answer does not fit the history comparison".to_string();
        let Some(mut begun) = self.begun.take() else {
            let journal = self.journal.clone();
            let Reply::Begun {
                id,
                position,
                schema,
            } = self.ask(&Request::Begin { journal })?
            else {
                return Err(unexpected());
            };
            self.begun = Some(Begun {
                _renewal: Renewal::start(self.remote, self.handle, id.clone()),
                id,
                position,
                source: schema.info(),
                tracker: None,
                source_ready: false,
            });
            return Ok(None);
        };
        let done = self.step(&mut begun, store, position);
        let id = begun.id.clone();
        // Kept also on an error, for `end`.
        self.begun = Some(begun);
        Ok(done?.then_some(id))
    }

    fn step(
        &self,
        begun: &mut Begun,
        store: &Arc<ReadStore>,
        position: u64,
    ) -> Result<bool, String> {
        let caught_up =
            position >= begun.position && store.exported_position() as u64 >= begun.position;
        if begun.tracker.is_none() && caught_up {
            let evicted = self.evicted(&begun.id, store)?;
            let schema = Schema::of(store)?;
            let (id, ours) = (begun.id.clone(), Schema::of(store)?.info());
            self.ask(&Request::Compare { id, schema })?;
            let hold = HistoryHold::take(Arc::clone(store));
            begun.tracker = Some(track(hold, evicted, &begun.source, &ours)?);
        }
        let id = begun.id.clone();
        let Reply::Ready { ready } = self.ask(&Request::Poll { id })? else {
            return Err("the source did not say how far its history comparison is".into());
        };
        begun.source_ready = ready;
        match &begun.tracker {
            Some(t) => Ok(t.ready()? && begun.source_ready),
            None => Ok(false),
        }
    }

    /// What the source evicted, of the history this standby still has.
    fn evicted(&self, id: &str, store: &ReadStore) -> Result<HashSet<i64>, String> {
        let mut evicted = HashSet::new();
        for kind in Evictable::ALL {
            let mut after = None;
            loop {
                let keys = history_tracker::evictable(store, kind, after, PAGE)
                    .map_err(|e| e.to_string())?;
                let Some(last) = keys.last() else { break };
                after = Some(*last);
                let request = Request::Absent {
                    id: id.into(),
                    kind: kind.into(),
                    keys,
                };
                let Reply::Absent { keys } = self.ask(&request)? else {
                    return Err("the source did not say what it evicted".into());
                };
                evicted.extend(keys);
            }
        }
        Ok(evicted)
    }

    /// This standby's history at the fence position.
    pub(super) fn totals(&self, position: u64) -> Result<Vec<CopyTableDigest>, String> {
        let tracker = self.begun.as_ref().and_then(|b| b.tracker.as_ref());
        let tracker = tracker.ok_or("the history comparison has not started")?;
        let totals = totals_at(tracker, position)?;
        if !totals.not_compared.is_empty() {
            let names: Vec<String> = totals.not_compared.iter().map(|n| n.to_string()).collect();
            eprintln!(
                "nanobpm: the two releases store some history differently; not compared: {}",
                names.join(", ")
            );
        }
        Ok(history_digest::table_digests(&totals))
    }

    /// Lets the source's retention run again now rather than after [`LEASE`].
    pub(super) fn end(&mut self) {
        if let Some(Begun { id, .. }) = self.begun.take() {
            let _ = self.ask(&Request::End { id });
        }
    }
}

/// Lets a test choose when the thread of [`Comparison`]'s drop runs, and look
/// at the ended comparisons until then.
#[cfg(test)]
pub(super) mod late_end {
    use super::*;

    /// Ended and not yet dropped, oldest first; `None` drops them as usual.
    static ENDED: Mutex<Option<Vec<Stage>>> = Mutex::new(None);

    fn ended() -> std::sync::MutexGuard<'static, Option<Vec<Stage>>> {
        ENDED.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// From now on only [`drop_at`] drops an ended comparison.
    pub(in crate::standby) fn delay() {
        *ended() = Some(Vec::new());
    }

    /// Returns `stage` unless the test delays its drop.
    pub(super) fn keep(stage: Stage) -> Option<Stage> {
        match &mut *ended() {
            Some(kept) => {
                kept.push(stage);
                None
            }
            None => Some(stage),
        }
    }

    pub(in crate::standby) fn waiting() -> usize {
        ended().as_ref().map_or(0, Vec::len)
    }

    /// What the thread of the `i`th ended comparison does.
    pub(in crate::standby) fn drop_at(i: usize) {
        let stage = ended().as_mut().map(|kept| kept.remove(i));
        drop(stage);
    }

    /// Whether the `i`th ended comparison still answers with totals.
    pub(in crate::standby) fn has_totals(i: usize) -> bool {
        match ended().as_ref().and_then(|kept| kept.get(i)) {
            Some(Stage::Tracking(t)) => t.totals().is_ok(),
            _ => false,
        }
    }

    /// The lease of the comparison `id` runs out, and its expiry task sees it.
    pub(in crate::standby) async fn lapse(id: &str) {
        if let Some(c) = comparison().as_mut().filter(|c| c.id == id) {
            c.until = Instant::now();
        }
        expire(id.to_string()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #5137: a peer that predates `release_version` runs a release whose
    /// node-local list stops at version 60, whatever version its file stores.
    #[test]
    fn a_peer_without_a_release_version_gets_the_v60_rules() {
        let schema: Schema =
            serde_json::from_str(r#"{"version":61,"digest_rules":1,"tables":{}}"#).unwrap();
        assert_eq!(schema.version, 61);
        assert_eq!(schema.release_version, 60);
        assert_eq!(schema.info().release_version, 60);
    }

    /// The look at the lease and the end are one step under one lock: a
    /// renewed comparison stays, and only a lapsed one ends.
    #[test]
    fn a_renewed_comparison_does_not_expire() {
        let now = Instant::now();
        let mut current = Some(Comparison {
            id: "a".into(),
            stage: None,
            until: now,
        });
        assert_eq!(end_lapsed(&mut current, "b", now), Lease::Gone);
        assert!(current.is_some(), "another comparison was ended");

        // Renewed after the expiry task last slept until `now`.
        let renewed = now + LEASE;
        if let Some(c) = &mut current {
            c.until = renewed;
        }
        assert_eq!(end_lapsed(&mut current, "a", now), Lease::Until(renewed));
        assert!(current.is_some(), "a renewed comparison was ended");

        assert_eq!(end_lapsed(&mut current, "a", renewed), Lease::Lapsed);
        assert!(current.is_none());
        assert_eq!(end_lapsed(&mut current, "a", renewed), Lease::Gone);
    }
}
