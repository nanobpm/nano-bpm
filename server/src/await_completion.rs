//! The `awaitCompletion` wait of a create, on REST and on the stream. Kept out
//! of `main.rs` per the line ratchet (#3380).
//!
//! A member that has a read-model shard of the instance's partition observes
//! that shard. Every other member, e.g. a voter that took the partition over
//! from its preferred leader (#4716), asks the preferred leader first: its read
//! model decides.
//!
//! What the replica engine here knows is only a shortcut. The replica may have
//! stopped following its partition, so neither an instance it shows running nor
//! an end it remembers is an answer by itself: the instance may have ended, or
//! its history may have been deleted since. An end known here counts only if the
//! instance existed after the wait began (this call created it, or the preferred
//! leader showed it), or while the preferred leader does not answer. A member
//! without a replica then asks the other replicas instead.

use std::collections::{BTreeMap, HashMap};

use nano_falcon_protocol::cluster_join::FEATURE_END_COMPLETION_WAITS;
use nano_server_raft::peer::{PeerError, PeerLink, PeerResult};
use nano_server_storage::ended_watch::{Ended, EndedWatch, EndsHold};

use crate::*;

/// How long one wait may sleep before it looks again at which source serves the
/// partition: a promotion adds a shard, and a rebuilt or re-based replica may
/// never report an end that it skipped.
const RECHECK: Duration = Duration::from_secs(2);

/// How long the preferred leader may take to answer.
const OWNER_ANSWER: Duration = Duration::from_secs(2);

/// The first pause before the preferred leader is asked again although an end is
/// known here: it may not have projected the instance yet. Doubled each time.
const FIRST_REASK: Duration = Duration::from_millis(50);

/// Holds on the instance ends of the partitions this node replicates without a
/// read-model shard, by partition. Taken before an awaited create is proposed:
/// the instance can end, among any number of others, before the caller knows
/// the key to watch.
#[derive(Default)]
pub(crate) struct HeldEnds {
    ends: BTreeMap<u64, EndsHold>,
    /// The awaiting call creates the instance itself.
    creates: bool,
}

tokio::task_local! {
    /// Turns true when the node that forwarded this create shuts down.
    static CALLER_STOPS: tokio::sync::watch::Receiver<bool>;
}

/// Runs a forwarded create. Once `stops` turns true, its completion wait ends
/// and the create is answered like a timeout, with the key.
pub(crate) async fn until_caller_stops<F: Future>(
    stops: tokio::sync::watch::Receiver<bool>,
    create: F,
) -> F::Output {
    CALLER_STOPS.scope(stops, create).await
}

/// Never resolves for a create that this node did not get from a peer, or whose
/// peer is gone without a word.
async fn caller_stops() {
    if let Ok(mut stops) = CALLER_STOPS.try_with(Clone::clone)
        && stops.wait_for(|stopped| *stopped).await.is_ok()
    {
        return;
    }
    std::future::pending().await
}

/// Waits for the peer's answer to `create`, an awaited create sent over `link`.
/// Only the peer knows the instance key, so when this node shuts down it asks
/// the peer to answer now (#5138). A peer that does not (an older release, or it
/// hangs) leaves the outcome unknown, like a timeout.
pub(crate) async fn forwarded_awaited_create(
    link: &PeerLink,
    create: impl Future<Output = Result<PeerResult, PeerError>>,
) -> Result<PeerResult, PeerError> {
    let shutdown = crate::shutdown::current();
    tokio::pin!(create);
    // The create is polled first, so it is on the link before the request to
    // answer it.
    tokio::select! {
        biased;
        answer = &mut create => return answer,
        () = shutdown.started() => {}
    }
    let ask = async {
        if link.supports(FEATURE_END_COMPLETION_WAITS) {
            // Fails only on a closed link, which also fails the create.
            let _ = link.end_completion_waits().await;
        }
        std::future::pending::<()>().await
    };
    tokio::select! {
        biased;
        answer = &mut create => answer,
        () = shutdown.answer_due() => Err(PeerError::Timeout),
        () = ask => Err(PeerError::Timeout),
    }
}

impl ServerImpl {
    /// Takes the [`HeldEnds`] of an awaited create; none when it is not awaited.
    pub(crate) fn hold_instance_ends(&self, await_completion: bool) -> HeldEnds {
        if !await_completion {
            return HeldEnds::default();
        }
        let ends = self
            .raft
            .all()
            .iter()
            .filter(|part| !self.store.owns_partition(part.partition_id))
            .map(|part| (part.partition_id, part.sm_engine().hold_instance_ends()))
            .collect();
        HeldEnds {
            ends,
            creates: true,
        }
    }

    /// Waits for a created instance to reach a terminal state, returning its
    /// root-scope variables (filtered by `fetch_variables` when non-empty) and
    /// whether it completed. On timeout it returns `(empty, false)`: the caller
    /// still gets a 200 with the key. An instance whose completion is known but
    /// whose variables cannot be recovered in time is reported the same way,
    /// never as completed without variables. `held` was taken before the create,
    /// and is released once the wait can no longer miss the end.
    ///
    /// For an HTTP request. It is answered like a timeout when the server shuts
    /// down, which would otherwise wait for it (#5138), and when the node that
    /// forwarded the create does (see [`until_caller_stops`]).
    pub(crate) async fn await_process_completion(
        &self,
        instance_key: Key,
        fetch_variables: Option<&Vec<String>>,
        request_timeout: Option<i64>,
        held: HeldEnds,
    ) -> (HashMap<String, types::Object>, bool) {
        let wait =
            self.await_completion_for_stream(instance_key, fetch_variables, request_timeout, held);
        tokio::select! {
            biased;
            end = wait => end,
            () = crate::shutdown::started() => (HashMap::new(), false),
            () = caller_stops() => (HashMap::new(), false),
        }
    }

    /// [`await_process_completion`](Self::await_process_completion) for a stream
    /// (the `InstanceCompleted` frame). A stream does not hold up the shutdown,
    /// so its wait goes on until the connection ends.
    pub(crate) async fn await_completion_for_stream(
        &self,
        instance_key: Key,
        fetch_variables: Option<&Vec<String>>,
        request_timeout: Option<i64>,
        held: HeldEnds,
    ) -> (HashMap<String, types::Object>, bool) {
        // requestTimeout is in ms; 0 / absent / negative => server default.
        let timeout_ms = match request_timeout {
            Some(ms) if ms > 0 => ms as u64,
            _ => DEFAULT_AWAIT_COMPLETION_TIMEOUT_MS,
        };
        let wanted = Wanted(fetch_variables.cloned().unwrap_or_default().into());
        let timeout = Duration::from_millis(timeout_ms);
        let wait = self.instance_end(instance_key, &wanted, held, RECHECK.min(timeout / 2));
        match crate::store_read::within(timeout, wait).await {
            Ok(InstanceEnd::Applied(vars)) => {
                let vars = vars
                    .iter()
                    .filter(|(name, _)| wanted.has(name))
                    .map(|(name, value)| (name.clone(), types::Object(value_to_json(value))))
                    .collect();
                (vars, true)
            }
            Ok(InstanceEnd::Read(vars)) => {
                let vars = vars
                    .into_iter()
                    .map(|(name, value)| (name, types::Object(value)))
                    .collect();
                (vars, true)
            }
            Ok(InstanceEnd::NotCompleted) | Err(_) => (HashMap::new(), false),
        }
    }

    /// Resolves once `instance_key` ended. Never holds an engine lock. Without a
    /// shard here, every pass asks the preferred leader and watches the replica
    /// meanwhile. A pass lasts `patience`, which is also how long the preferred
    /// leader may take before an end known here counts without its answer.
    async fn instance_end(
        &self,
        instance_key: Key,
        wanted: &Wanted,
        mut held: HeldEnds,
        patience: Duration,
    ) -> InstanceEnd {
        let p = partition_of(instance_key);
        held.ends.retain(|held_partition, _| *held_partition == p);
        let mut watch: Option<EndedWatch> = None;
        // An end the replica here reported, which does not count yet.
        let mut known: Option<InstanceEnd> = None;
        // The instance existed after this wait began.
        let mut existed = held.creates;
        // The preferred leader answered that it has no such instance.
        let mut absent = false;
        let mut pause = FIRST_REASK;
        loop {
            // Register the wake intent *before* reading, so a completion that
            // lands between the read and the await is not lost.
            let notified = self.instances_changed.notified();
            if self.store.owns_partition(p) {
                held.ends.clear();
                let (store, wanted) = (self.store.clone(), wanted.clone());
                // The variables are read with the state, so the deadline covers both.
                let read = crate::store_read::read(move || {
                    let state = store.process_instance(instance_key)?.state;
                    let vars = (state == ProcessInstanceState::Completed)
                        .then(|| root_scope_variables(&store, instance_key, &wanted));
                    Some((state, vars.unwrap_or_default()))
                });
                // A read that failed is made again, like one that found no row.
                match read.await.ok().flatten() {
                    Some((ProcessInstanceState::Completed, vars)) => {
                        return InstanceEnd::Read(vars);
                    }
                    // Terminated/canceled instances never complete; stop
                    // waiting and report not-completed. A `Terminating`
                    // instance (a canceling task-listener chain draining) is
                    // on its way to `Terminated`, so it won't complete either.
                    Some((
                        ProcessInstanceState::Terminated | ProcessInstanceState::Terminating,
                        _,
                    )) => return InstanceEnd::NotCompleted,
                    // A suspended instance is still in-flight — it may resume
                    // and complete later — so keep waiting, exactly as Active.
                    Some((ProcessInstanceState::Active | ProcessInstanceState::Suspended, _))
                    | None => {}
                }
                let _ = crate::store_read::within(RECHECK, notified).await;
                continue;
            }
            let pass_ends = tokio::time::Instant::now() + patience;
            let mut asked = false;
            let mut unanswered = false;
            let mut again = false;
            let mut late = false;
            {
                let ask = self.ask_peers(instance_key, wanted, !absent);
                let local = self.end_here(instance_key, &mut watch, &mut held, pass_ends);
                tokio::pin!(ask, local);
                let mut watching = known.is_none();
                while !(asked && (late || again || known.is_some())) {
                    tokio::select! {
                        biased;
                        answer = &mut ask, if !asked => {
                            asked = true;
                            match answer {
                                Some(Answer::Ended(end)) => return end,
                                Some(Answer::Exists) => (existed, absent) = (true, false),
                                Some(Answer::Absent) => absent = true,
                                None => unanswered = true,
                            }
                        }
                        end = &mut local, if watching => {
                            watching = false;
                            match end {
                                Some(end) => known = Some(end),
                                None => again = true,
                            }
                        }
                        () = tokio::time::sleep_until(pass_ends), if !late => late = true,
                    }
                    let silent = unanswered || (late && !asked);
                    if (existed || (silent && !absent))
                        && let Some(end) = known.take()
                    {
                        return end;
                    }
                }
            }
            // The preferred leader has not projected the instance yet, or it is
            // deleted; or the replica here has just dropped the end.
            if !late {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(patience);
            }
        }
    }

    /// The end of `instance_key` as the replica here reports it, now or later.
    /// `None` when it ended with variables that are no longer kept here, or the
    /// watch must be renewed. Pending without a replica that answers by `until`.
    async fn end_here(
        &self,
        instance_key: Key,
        watch: &mut Option<EndedWatch>,
        held: &mut HeldEnds,
        until: tokio::time::Instant,
    ) -> Option<InstanceEnd> {
        // Re-registered on every pass: the replica may have been rebuilt. A busy
        // engine keeps the earlier registration, and an end that already reached
        // it carries over.
        if let Some(part) = self.raft.get(partition_of(instance_key))
            && let Ok(Ok(fresh)) = crate::store_read::within_at(
                until,
                crate::replica_read::bounded_engine_turn(part.sm_engine(), move |journal| {
                    journal.watch_ended(instance_key)
                }),
            )
            .await
        {
            *watch = Some(fresh.succeeding(watch.take()));
            held.ends.clear();
        }
        let Some(current) = watch.as_mut() else {
            return std::future::pending().await;
        };
        let ended = current.ended().await;
        if ended.is_none() {
            *watch = None;
        }
        ended.and_then(InstanceEnd::of)
    }

    /// What the preferred leader of the instance's partition answers. While it
    /// does not, a node without a replica takes an end from the `others`.
    /// `None` when nobody answers.
    async fn ask_peers(&self, instance_key: Key, wanted: &Wanted, others: bool) -> Option<Answer> {
        let owner = self.remote_owner_of(instance_key)?;
        if let Some(answer) = self.ask_owner(owner, instance_key, wanted).await {
            return Some(answer);
        }
        let p = partition_of(instance_key);
        // A replica here keeps the same ends as the others. Asking them only
        // without one also keeps two members from asking each other.
        if !others || self.raft.get(p).is_some() {
            return None;
        }
        let topology = self.engine.topology();
        for node in topology.replicas_of(p) {
            if node == owner || node == topology.node_id {
                continue;
            }
            let ask = async {
                let link = self.peer_link(node).await.ok()?;
                Self::completion_from(&link, instance_key, wanted).await
            };
            if let Ok(Some(end)) = crate::store_read::within(OWNER_ANSWER, ask).await {
                return Some(Answer::Ended(end));
            }
        }
        None
    }

    /// What the read model of the partition's preferred leader shows, `None`
    /// when it does not answer.
    async fn ask_owner(&self, owner: u32, instance_key: Key, wanted: &Wanted) -> Option<Answer> {
        let ask = async {
            let link = self.peer_link(owner).await.ok()?;
            let row = link
                .get_by_key(crate::falcon::ReadKind::ProcessInstance, instance_key)
                .await
                .ok()?;
            if row.status == 404 {
                return Some(Answer::Absent);
            }
            let row = Some(row).filter(|r| r.status == 200)?.body?;
            match row.get("state")?.as_str()? {
                "TERMINATED" => Some(Answer::Ended(InstanceEnd::NotCompleted)),
                // It already ended there, so this is answered at once.
                "COMPLETED" => Self::completion_from(&link, instance_key, wanted)
                    .await
                    .map(Answer::Ended),
                _ => Some(Answer::Exists),
            }
        };
        crate::store_read::within(OWNER_ANSWER, ask)
            .await
            .ok()
            .flatten()
    }

    /// The completion of `instance_key`, awaited briefly on the peer at `link`.
    async fn completion_from(
        link: &crate::peer::PeerLink,
        instance_key: Key,
        wanted: &Wanted,
    ) -> Option<InstanceEnd> {
        let answer = link
            .request_within(OWNER_ANSWER, |corr| {
                crate::falcon::ClientFrame::AwaitInstance {
                    corr,
                    process_instance_key: instance_key.to_string(),
                    fetch_variables: Some(wanted.0.to_vec()),
                    request_timeout: Some(OWNER_ANSWER.as_millis() as i64),
                }
            })
            .await
            .ok()
            .filter(|r| r.status == 200)?
            .body?;
        if !answer.get("processCompleted")?.as_bool()? {
            return None;
        }
        let vars = answer.get("variables")?.as_object()?.clone();
        Some(InstanceEnd::Read(vars))
    }
}

/// The names of the variables the caller asked for. An empty list means all.
#[derive(Clone)]
pub(crate) struct Wanted(pub(crate) Arc<[String]>);

impl Wanted {
    fn has(&self, name: &str) -> bool {
        self.0.is_empty() || self.0.iter().any(|n| n == name)
    }
}

/// The `wanted` root-scope variables of an instance from the read model. Only
/// the root scope (scope == the instance itself) is "visible in the root scope"
/// per the API contract. The others are not decoded: one may be large, and the
/// caller's deadline runs. Blocks: call it on the blocking pool (#4791).
pub(crate) fn root_scope_variables(
    store: &ReadModel,
    instance_key: Key,
    wanted: &Wanted,
) -> serde_json::Map<String, serde_json::Value> {
    store
        .instance_variables(instance_key)
        .into_iter()
        .filter(|v| v.scope_key == instance_key && wanted.has(&v.name))
        .map(|v| {
            let value = serde_json::from_str(&v.value).unwrap_or(serde_json::Value::Null);
            (v.name, value)
        })
        .collect()
}

/// How an awaited instance ended, and where its variables are.
enum InstanceEnd {
    /// Completed on a partition without a local shard, with these variables.
    Applied(Arc<BTreeMap<String, Value>>),
    /// Completed; the read-model shard here or the preferred leader's answered
    /// with these variables, all of them wanted.
    Read(serde_json::Map<String, serde_json::Value>),
    /// Terminated.
    NotCompleted,
}

/// What the preferred leader of a partition answers about an instance.
enum Answer {
    Ended(InstanceEnd),
    /// It has the instance, which has not ended there.
    Exists,
    /// It has no such instance: not projected yet, or its history was deleted.
    Absent,
}

impl InstanceEnd {
    /// `None` when the instance completed with variables no longer kept.
    fn of(ended: Ended) -> Option<Self> {
        match (ended.completed, ended.variables) {
            (true, Some(vars)) => Some(Self::Applied(vars)),
            (true, None) => None,
            (false, _) => Some(Self::NotCompleted),
        }
    }
}
