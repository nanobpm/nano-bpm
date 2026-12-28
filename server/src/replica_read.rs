//! By-key process-instance reads served from this node's Raft replica
//! engine, or another member's, when the projecting owner is unreachable
//! (#4165, #4616). Kept out of
//! `main.rs` per the line ratchet (#3380).

use crate::*;

/// How long a member may take to answer an instance read for a partition whose
/// projecting owner is unreachable, over ALL its steps: leader fence, engine
/// lookup and promoted history (#4706 review). The asking node waits longer
/// than this ([`survivor_probe_timeout`]), so it never gives up on an answer
/// the member is still allowed to produce.
pub(crate) const REPLICA_READ_BOUND: std::time::Duration = ENGINE_HEALTH_PROBE_BOUND;

/// How long this node waits for another member's answer to an instance read:
/// that member's whole budget plus the usual allowance for one peer round trip.
fn survivor_probe_timeout() -> std::time::Duration {
    REPLICA_READ_BOUND.saturating_add(crate::peer::fast_forward_timeout())
}

/// `answer` bounded by [`REPLICA_READ_BOUND`]; `None` once it is spent. Boxed,
/// so the fence's debug-build poll frames stay off the caller's stack.
async fn within_replica_read_bound<T>(answer: impl Future<Output = Option<T>>) -> Option<T> {
    tokio::time::timeout(REPLICA_READ_BOUND, Box::pin(answer))
        .await
        .ok()
        .flatten()
}

/// Whether a replica answer may do without a leader-confirmed position when
/// the partition's live leader predates `raft-read-index-v1` and can never
/// give one (a rolling upgrade).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LegacyLeader {
    /// An ACTIVE row of this node's own replica, for its own caller's direct
    /// instance get.
    Excused,
    /// An answer to a peer (#4706 review): `fenced-instance-read-v1` promises
    /// it is leader-confirmed, so an unconfirmed ACTIVE row is refused. Also a
    /// call-hierarchy hop, whose row authorizes more than itself.
    Refused,
}

impl ServerImpl {
    /// Instance `key` read straight from the engine of the Raft member this
    /// node hosts for its partition (owned or replica), for a by-key read whose
    /// projecting owner is unreachable (#4165). Every RF>1 member applies the
    /// committed log, so a survivor can answer during a failover. `None` when
    /// Raft is off, the partition is not hosted here, the engine holds the
    /// instance neither resident nor cold (e.g. evicted once terminal), a cold
    /// row is unreadable, its actor is dead, or its
    /// journal is fenced (an aborted raft entry may have left partial,
    /// non-durable effects that recovery discards), or the member cannot
    /// confirm it applied through a leader-confirmed position taken before
    /// the read (whatever the row's state, #4706 review). The first row is `key`'s,
    /// followed by its ancestors held by the same engine.
    pub(crate) async fn process_instance_from_replica(
        &self,
        key: u64,
        legacy_leader: LegacyLeader,
    ) -> Option<Vec<readstore::ProcessInstanceRow>> {
        // #4706 review: EVERY replica answer, not only an ACTIVE one, must
        // be at least as new as a leader-confirmed position: a lagging member
        // could otherwise report SUSPENDED after a committed resume, or a
        // terminal state after a committed history deletion. The fence runs
        // BEFORE the read, so the read observes every entry committed before
        // the request; a member that cannot confirm one answers nothing and
        // the caller tries the next survivor (or a retryable 503).
        let p = partition_of(key);
        // #4706 review: the member is captured BEFORE the fence, so a
        // receiver rebuild that installs a successor after the fence passed
        // is caught by the identity check after the lookup: the successor's
        // row is never accepted on the predecessor's confirmation.
        let part = self.raft.get(p);
        let excused = if self.raft_replicated() {
            match Box::pin(self.partition_raft_fence(p, true, ENGINE_HEALTH_PROBE_BOUND)).await {
                Ok(()) => None,
                // Rolling upgrade: see `owner_active_row_current`.
                Err(ReadFenceError::LeaderPredatesReadIndex { led, .. })
                    if legacy_leader == LegacyLeader::Excused =>
                {
                    Some(led)
                }
                Err(_) => return None,
            }
        } else {
            None
        };
        let chain = self
            .process_instance_lookup_from_replica(key)
            .await
            .ok()
            .flatten()?;
        if !self.raft_replicated() {
            return Some(chain);
        }
        self.fenced_replica_chain(p, &part?, key, excused, chain)
            .await
    }

    /// The second half of
    /// [`process_instance_from_replica`](Self::process_instance_from_replica):
    /// whether `chain`, looked up after `part` (captured before the fence)
    /// passed it, may be served. `part` must still be the installed, caught-up
    /// member. Without a read index (`excused`, a leader older than
    /// `raft-read-index-v1`) only an ACTIVE row keeps the legacy behaviour; a
    /// non-ACTIVE row is refused so the caller asks another member (#4706
    /// review: the catch-up latch does not prove a committed resume applied).
    pub(crate) async fn fenced_replica_chain(
        &self,
        p: u64,
        part: &Arc<crate::raft::RaftPartition>,
        key: u64,
        excused: Option<LedLineage>,
        chain: Vec<readstore::ProcessInstanceRow>,
    ) -> Option<Vec<readstore::ProcessInstanceRow>> {
        let active = chain.first()?.state == ProcessInstanceState::Active;
        if active {
            // The engine re-check also proves the member was not replaced.
            return self
                .fenced_member_runs_instance(p, part, key, excused)
                .await
                .then_some(chain);
        }
        let replaced = self.promotion_adoption_pending(p)
            || !self.raft.get(p).is_some_and(|now| Arc::ptr_eq(&now, part));
        replica_answer_servable(replaced, part.awaiting_leader_state(), excused.is_some())
            .then_some(chain)
    }

    /// [`process_instance_from_replica`](Self::process_instance_from_replica)
    /// that tells confirmed absence (`Ok(None)`: the engine holds the instance
    /// neither resident nor cold) from a failed lookup (`Err`: Raft off, no
    /// local member, a dead actor, a fenced journal or an unreadable cold
    /// row), so a caller can answer a retryable 503 instead of a 404 for a
    /// lookup that could not decide (#3732 review).
    pub(crate) async fn process_instance_lookup_from_replica(
        &self,
        key: u64,
    ) -> Result<Option<Vec<readstore::ProcessInstanceRow>>, String> {
        if !self.raft_replicated() {
            return Err("raft replication is off".into());
        }
        let part = self
            .raft
            .get(partition_of(key))
            .ok_or_else(|| "no local member of the partition".to_string())?;
        // Bounded (#3732 review): an actor that stays alive but stops
        // draining its mailbox answers a retryable error, never a hung GET.
        bounded_engine_turn(part.sm_engine(), move |j| {
            if j.is_fenced() {
                return Err("the partition's journal is fenced".to_string());
            }
            // Resident OR cold: a replica cold-spills dormant instances
            // like any member, so a resident-only walk would miss them.
            // An unreadable cold row fails the lookup (503), never a
            // truncated chain with a wrong root.
            let state = j.engine().state();
            let mut unreadable = None;
            let chain = readstore::process_instance_chain_with(key, |k| match j.instance_any(k) {
                Ok(inst) => {
                    inst.and_then(|i| readstore::process_instance_row_from_instance(state, &i))
                }
                Err(e) => {
                    unreadable = Some(e);
                    None
                }
            });
            match unreadable {
                Some(e) => Err(e),
                None => Ok((!chain.is_empty()).then_some(chain)),
            }
        })
        .await
        .and_then(|r| r)
    }
}

/// Whether a non-ACTIVE replica answer may be served (#4706 review): the
/// member that took the leader-confirmed fence must still be the installed
/// one, caught up, and the fence must have produced a read index (an
/// `excused` legacy-leader pass proves nothing about a committed resume or
/// deletion). Pure and total.
pub(crate) fn replica_answer_servable(
    member_replaced: bool,
    member_awaiting_leader: bool,
    excused: bool,
) -> bool {
    !member_replaced && !member_awaiting_leader && !excused
}

/// Whether a by-key forward to an instance's owner failed in transport (no
/// link, or the request itself failed), as opposed to the owner answering a
/// status for this one key (#4706 review). Only a transport failure marks
/// the owner down for the rest of a multi-read request: an owner that
/// answered 503 for one stale ACTIVE row may still answer for its parent.
pub(crate) fn owner_down_after(reached: bool) -> bool {
    !reached
}

/// The members a by-key instance read asks once neither the projecting
/// `owner` nor this node (`me`) answered (#4616): every other member of the
/// partition, its current `leader` first. Every member keeps an ended
/// instance until the projecting member has projected it (#4517), but each
/// reaps on its own schedule, a member of an older release evicts as it
/// applies the completion, and one may be rebuilding or behind. So any single
/// member may be the only one able to answer, and all are asked.
pub(crate) fn instance_read_fallbacks(
    members: &[u32],
    me: u32,
    owner: u32,
    leader: Option<u32>,
) -> Vec<u32> {
    let mut nodes: Vec<u32> = members
        .iter()
        .copied()
        .filter(|&n| n != me && n != owner)
        .collect();
    nodes.sort_by_key(|&n| Some(n) != leader);
    nodes
}

impl ServerImpl {
    /// A by-key process-instance read for a key this node's read model does
    /// not hold, answered like [`forward_get`](Self::forward_get): by the
    /// projecting `owner`, whose `200` or `404` is final. While it cannot
    /// answer, a surviving member of the partition does: this node's own
    /// replica engine first (#4165), then the other members' (#4616). A
    /// member without the instance proves nothing about the owner's history,
    /// so if none has it the owner's failure status is returned.
    pub(crate) async fn forward_instance_get(
        &self,
        owner: u32,
        key: u64,
    ) -> (u16, Option<serde_json::Value>) {
        self.forward_instance_get_with(
            owner,
            key,
            &mut std::collections::BTreeSet::new(),
            LegacyLeader::Excused,
        )
        .await
    }

    /// [`forward_instance_get`](Self::forward_instance_get) for one hop of a
    /// multi-read request (#4706 review): an owner in `owners_down` already
    /// failed earlier in the request, so it is not waited on again, and an
    /// owner that fails now is added. A walk over one partition then pays the
    /// owner's timeout once, not once per hop. `legacy_leader` says whether
    /// this node's own replica may answer without a leader-confirmed position.
    pub(crate) async fn forward_instance_get_with(
        &self,
        owner: u32,
        key: u64,
        owners_down: &mut std::collections::BTreeSet<u32>,
        legacy_leader: LegacyLeader,
    ) -> (u16, Option<serde_json::Value>) {
        use crate::falcon::ReadKind;
        let (status, body) = if owners_down.contains(&owner) {
            (503, None)
        } else {
            let (status, body, reached) = self
                .forward_get_reached(
                    owner,
                    ReadKind::ProcessInstance,
                    key,
                    crate::peer::fast_forward_timeout(),
                    None,
                )
                .await;
            if owner_down_after(reached) {
                owners_down.insert(owner);
            }
            (status, body)
        };
        if matches!(status, 200 | 404) || !self.raft_replicated() {
            return (status, body);
        }
        let p = partition_of(key);
        let topology = self.engine.topology();
        let leader = self
            .raft
            .get(p)
            .and_then(|part| live_current_leader(&part.raft.metrics().borrow()))
            .and_then(|l| u32::try_from(l).ok());
        let nodes =
            instance_read_fallbacks(&topology.members_of(p), topology.node_id, owner, leader);
        // #4706 review: this node's own replica and every other survivor are
        // asked concurrently, so neither a slow local fence nor a stalled
        // peer can spend the client's deadline before the member that holds
        // the instance answers; every probe is bounded, so the fallback
        // costs one timeout, not one each. A member proves its row fresh
        // before it answers, so it is given its whole read budget rather
        // than the shorter fast-forward timeout. Only a 200 counts. A
        // member of an older release is not asked: a promoted observer there
        // answers from a projection that may lag a committed resume.
        use futures_util::future::Either;
        use nano_falcon_protocol::cluster_join::FEATURE_FENCED_INSTANCE_READ;
        let mut probes: futures_util::stream::FuturesUnordered<_> = std::iter::once(Either::Left(
            within_replica_read_bound(self.replica_instance_body(key, legacy_leader)),
        ))
        .chain(nodes.into_iter().map(|node| {
            Either::Right(async move {
                match self
                    .forward_get_reached(
                        node,
                        ReadKind::ProcessInstance,
                        key,
                        survivor_probe_timeout(),
                        Some(FEATURE_FENCED_INSTANCE_READ),
                    )
                    .await
                {
                    (200, Some(found), _) => Some(found),
                    _ => None,
                }
            })
        }))
        .collect();
        while let Some(answer) = futures_util::StreamExt::next(&mut probes).await {
            if let Some(found) = answer {
                return (200, Some(found));
            }
        }
        (status, body)
    }

    /// [`forward_get`](Self::forward_get), waiting at most `timeout` for the
    /// answer, that also tells whether `node` was reached (it answered a
    /// status) or the transport failed. A node that does not advertise
    /// `requires` is not asked; that counts as a `503` it answered.
    async fn forward_get_reached(
        &self,
        node: u32,
        kind: crate::falcon::ReadKind,
        key: u64,
        timeout: std::time::Duration,
        requires: Option<&str>,
    ) -> (u16, Option<serde_json::Value>, bool) {
        match self.peer_link(node).await {
            Ok(link) if requires.is_some_and(|f| !link.supports(f)) => (503, None, true),
            Ok(link) => match link.get_by_key_within(kind, key, timeout).await {
                Ok(r) => (r.status, r.body, true),
                Err(e) => (e.http_status(), None, false),
            },
            Err((s, _)) => (s, None, false),
        }
    }

    /// `key`'s instance from this node's replica engine, as the wire entity a
    /// `GetByKey { ProcessInstance }` answer carries.
    async fn replica_instance_body(
        &self,
        key: u64,
        legacy_leader: LegacyLeader,
    ) -> Option<serde_json::Value> {
        let chain = self
            .process_instance_from_replica(key, legacy_leader)
            .await?;
        serde_json::to_value(self.replica_instance_result(&chain)).ok()
    }

    /// The REST entity of `chain[0]`, a non-empty replica row chain. Ancestors
    /// come from the same replica engine (the read model has none of the
    /// partition's rows), falling back to the local store for a
    /// cross-partition parent.
    pub(crate) fn replica_instance_result(
        &self,
        chain: &[readstore::ProcessInstanceRow],
    ) -> models::ProcessInstanceResult {
        process_instance_result(
            &chain[0],
            &readstore::RootResolver::new(|k| {
                chain
                    .iter()
                    .find(|r| r.key == k)
                    .cloned()
                    .or_else(|| self.store.process_instance(k))
            }),
        )
    }
}

/// Why a leader-confirmed read position could not be obtained. The variants
/// are told apart only by the ACTIVE by-key check
/// ([`ServerImpl::owner_active_row_current`]); for every other caller both
/// are a retryable 503 ([`into_http`](Self::into_http)).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReadFenceError {
    /// The live leader does not advertise `raft-read-index-v1` (a release
    /// before v0.25, during a rolling upgrade): it can never confirm one.
    LeaderPredatesReadIndex {
        why: String,
        /// The leader, and the lineage this member was on before it was
        /// asked. Whoever excuses the missing read index must check that
        /// both still hold ([`ServerImpl::fenced_member_runs_instance`]).
        led: LedLineage,
    },
    /// Anything else: no live leader, an unreachable leader, a timed-out or
    /// refused read index, a lagging apply, a changed lineage.
    Unconfirmed(String),
}

/// The leader a hosted Raft member followed, and the lineage it was on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LedLineage {
    pub(crate) leader: u64,
    pub(crate) lineage: ReadLineage,
}

/// Why the live leader's read index could not be had
/// ([`ServerImpl::remote_leader_read_index`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReadIndexError {
    /// The leader does not advertise `raft-read-index-v1`.
    Unsupported(String),
    Failed(String),
}

impl From<String> for ReadIndexError {
    fn from(why: String) -> Self {
        Self::Failed(why)
    }
}

impl From<String> for ReadFenceError {
    fn from(why: String) -> Self {
        Self::Unconfirmed(why)
    }
}

impl ReadFenceError {
    pub(crate) fn into_http(self) -> (u16, String) {
        match self {
            Self::LeaderPredatesReadIndex { why, .. } | Self::Unconfirmed(why) => (503, why),
        }
    }
}

/// What the engine of the Raft member this node hosts for a partition says
/// about one instance, for [`owner_active_row_servable`] (#4502).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EngineInstanceView {
    /// The engine runs the instance (resident or cold, non-terminal).
    Active,
    /// The engine holds no running instance under the key: it reached a
    /// terminal state (evicted, or a terminal shell) or never existed.
    NotActive,
    /// The lookup could not decide (dead or stalled actor, fenced journal,
    /// unreadable cold row).
    Unknown,
}

/// #4502: whether the owner may serve a by-key read whose read-model row says
/// the instance is ACTIVE. The read model is a projection that lags the
/// engine, and after a restart it replays a backlog: it can hold an instance's
/// creation while the committed log (which a survivor has already served as
/// COMPLETED through the replica fallback, #4165) has completed it. Such an
/// ACTIVE row is served only when the hosted member has caught up with its
/// leader and applied through a leader-confirmed position taken AFTER the
/// row was read, its engine, consulted after that, still runs the instance,
/// and that same member is still the installed, live one after the lookup (a
/// rebuild in between reuses the engine under an empty log, so its answer
/// proves nothing about the position the member confirmed); otherwise the owner reports itself unavailable, so the gateway
/// falls back to a survivor's replica engine (or answers a retryable 503).
/// A terminal row is always servable: the projection never moves a terminal
/// instance back to ACTIVE. Pure and total, so the decision is tested
/// exhaustively apart from the engine plumbing.
pub(crate) fn owner_active_row_servable(
    row_active: bool,
    member_awaiting_leader: bool,
    member_replaced: bool,
    engine: EngineInstanceView,
) -> bool {
    if !row_active {
        return true;
    }
    if member_awaiting_leader || member_replaced {
        return false;
    }
    matches!(engine, EngineInstanceView::Active)
}

impl ServerImpl {
    /// The owner side of a forwarded by-key read (`GetByKey`): the local
    /// read-model answer of [`read_by_key_local`](Self::read_by_key_local),
    /// except that an instance row reading ACTIVE the Raft member's engine
    /// does not confirm is answered `503` instead (#4502, see
    /// [`owner_active_row_servable`]). For a partition this node does not own
    /// it answers an instance read from its replica engine, then from its
    /// promoted history ([`promoted_history_body`](Self::promoted_history_body)):
    /// a peer asks that while the owner is unreachable (#4616). A miss there is `503`, not
    /// `404`: only the owner can tell that the instance does not exist.
    pub(crate) async fn read_by_key_owner(
        &self,
        kind: crate::falcon::ReadKind,
        key: u64,
    ) -> (u16, Option<serde_json::Value>) {
        use crate::falcon::ReadKind;
        // #4706 review: a promoted shard's row is never served as it stands
        // for a partition this node does not own: its exporter may lag the
        // engine, or the shard may be a former leader's. The fenced engine
        // answers, then proven promoted history for an evicted instance.
        if kind == ReadKind::ProcessInstance && self.remote_owner_of(key).is_some() {
            let found = within_replica_read_bound(async {
                match self.replica_instance_body(key, LegacyLeader::Refused).await {
                    Some(found) => Some(found),
                    None => self.promoted_history_body(key).await,
                }
            })
            .await;
            return found.map_or((503, None), |b| (200, Some(b)));
        }
        let (status, body) = self.read_by_key_local(kind, key);
        let instance_read = matches!(
            kind,
            ReadKind::ProcessInstance | ReadKind::ProcessInstanceHistory
        );
        let row_active = status == 200
            && body
                .as_ref()
                .and_then(|b| b.get("state"))
                .and_then(|v| v.as_str())
                == Some(ProcessInstanceState::Active.as_str());
        if instance_read && row_active && !self.owner_active_row_current(key).await {
            return (503, None);
        }
        (status, body)
    }

    /// Whether this owner's ACTIVE read-model row for `key`, read before the
    /// call, is still current (#4502). Without Raft there is no replica that
    /// could have served a newer state, so the row stands. With Raft, a
    /// member not registered yet (the boot window) cannot confirm the row,
    /// and a caught-up member must still pass a per-read leader-confirmed
    /// apply barrier ([`partition_raft_fence`](Self::partition_raft_fence)):
    /// the catch-up latch alone tolerates a committed but unapplied
    /// completion (#4503 review).
    ///
    /// One exception, for a rolling upgrade: a live leader that does not
    /// advertise `raft-read-index-v1` (a release before v0.25) can never give
    /// a read index, so requiring one would make every ACTIVE row of its
    /// partition unreadable until it is upgraded. Such a partition keeps the
    /// earlier behaviour: a caught-up member that is not replaced serves the
    /// row its engine still runs, without the leader fence. The exception
    /// holds only while that leader still leads the same lineage once the
    /// engine has answered: after a leader change the new leader may confirm
    /// a read index, so the row needs one again. The #4502 race
    /// (a committed completion this member has not applied yet) therefore
    /// stays possible only while a node older than v0.25 leads the partition,
    /// as in those releases. Every other fence failure still answers 503.
    pub(crate) async fn owner_active_row_current(&self, key: u64) -> bool {
        if !self.raft_replicated() {
            return true;
        }
        let p = partition_of(key);
        let Some(part) = self.raft.get(p) else {
            return false;
        };
        if part.awaiting_leader_state() {
            return false;
        }
        let fence = Box::pin(self.partition_raft_fence(p, true, ENGINE_HEALTH_PROBE_BOUND)).await;
        let unfenced_under = match fence {
            Ok(()) => None,
            // Rolling upgrade from a release before v0.25: see the doc above.
            Err(ReadFenceError::LeaderPredatesReadIndex { led, .. }) => Some(led),
            Err(ReadFenceError::Unconfirmed(_)) => return false,
        };
        self.fenced_member_runs_instance(p, &part, key, unfenced_under)
            .await
    }

    /// The second half of [`owner_active_row_current`](Self::owner_active_row_current):
    /// `part`, which passed the apply barrier, has an engine that still runs
    /// `key`. The member is judged AFTER the engine turn (#4503 review): a
    /// receiver rebuild retires the member before it reuses its engine under
    /// an empty log, where an older snapshot can make a completed instance
    /// ACTIVE again. So a member that is still installed and live once the
    /// engine has answered proves the answer predates any such reuse.
    ///
    /// `unfenced_under` is set when the barrier was excused because that
    /// leader predates the read index: the excuse must still hold after the
    /// engine turn, so the member must follow the same live leader on the
    /// same lineage.
    pub(crate) async fn fenced_member_runs_instance(
        &self,
        p: u64,
        part: &Arc<crate::raft::RaftPartition>,
        key: u64,
        unfenced_under: Option<LedLineage>,
    ) -> bool {
        let engine = bounded_engine_turn(part.sm_engine(), move |j| {
            if j.is_fenced() {
                return EngineInstanceView::Unknown;
            }
            let state = j.engine().state();
            match j.instance_any(key) {
                Ok(Some(inst)) => {
                    match readstore::process_instance_row_from_instance(state, &inst) {
                        Some(row) if row.state == ProcessInstanceState::Active => {
                            EngineInstanceView::Active
                        }
                        _ => EngineInstanceView::NotActive,
                    }
                }
                Ok(None) => EngineInstanceView::NotActive,
                Err(_) => EngineInstanceView::Unknown,
            }
        })
        .await
        .unwrap_or(EngineInstanceView::Unknown);
        let replaced = self.promotion_adoption_pending(p)
            || !self.raft.get(p).is_some_and(|now| Arc::ptr_eq(&now, part));
        if let Some(led) = unfenced_under {
            // The lineage first: a term never goes back, so a leader read
            // after it is the leader of that term or of a newer one.
            let now = self.local_read_lineage(part, p);
            let same_leader =
                live_current_leader(&part.raft.metrics().borrow()) == Some(led.leader);
            if !follower_fence_lineage_holds(led.lineage, led.lineage, now, same_leader) {
                return false;
            }
        }
        owner_active_row_servable(true, part.awaiting_leader_state(), replaced, engine)
    }
}

impl ServerImpl {
    /// Partition `p` is applied through a leader-confirmed Raft position on
    /// this node: on the member that leads the group, `ensure_linearizable`
    /// proves it applied every entry committed before the call; on a
    /// follower, the live leader's `RaftReadIndex` answer gives the read
    /// index and the member waits until it has applied through it (#3529).
    /// With `replicated` and no registered group (the Raft boot window) it
    /// fails closed; a genuinely non-Raft deployment passes. Shared by the
    /// owned-partitions history fence (#2472) and the owner's ACTIVE-row
    /// check (#4502), so both prove freshness one way.
    pub(crate) async fn partition_raft_fence(
        &self,
        p: u64,
        replicated: bool,
        timeout: std::time::Duration,
    ) -> Result<(), ReadFenceError> {
        #[cfg(test)]
        if self
            .owned_partitions_raft_fence_fault
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(format!("injected: partition {p} lags its leader").into());
        }
        let Some(part) = self.raft.get(p) else {
            if replicated {
                return Err(format!(
                    "partition {p}'s Raft group is not registered yet; \
                         nothing was deleted, retry later"
                )
                .into());
            }
            return Ok(());
        };
        let me = u64::from(self.engine.topology().node_id);
        let leader = live_current_leader(&part.raft.metrics().borrow());
        if leader == Some(me) {
            let before = self.local_read_lineage(&part, p);
            let adopting_before = self.promotion_adoption_pending(p);
            match tokio::time::timeout(timeout, part.ensure_linearizable()).await {
                Ok(Ok(_)) => {
                    // #3479 review: the barrier only proves this group's
                    // own log. A promotion adopted (or a rebuild) around
                    // it means that log is no longer the partition's.
                    let same_live_group =
                        self.raft.get(p).is_some_and(|now| Arc::ptr_eq(&now, &part))
                            && live_current_leader(&part.raft.metrics().borrow()) == Some(me)
                            && !adopting_before
                            && !self.promotion_adoption_pending(p);
                    let after = self.local_read_lineage(&part, p);
                    if !follower_fence_lineage_holds(before, before, after, same_live_group) {
                        return Err(format!(
                            "partition {p}'s Raft lineage changed during the fence; \
                                 nothing was deleted, retry later"
                        )
                        .into());
                    }
                    return Ok(());
                }
                Ok(Err(e)) => {
                    return Err(format!(
                        "partition {p} cannot confirm a leader-applied position ({e}); \
                             nothing was deleted, retry later"
                    )
                    .into());
                }
                Err(_) => {
                    return Err(format!(
                        "partition {p} did not apply through a leader-confirmed position \
                             within {} ms; nothing was deleted, retry later",
                        timeout.as_millis()
                    )
                    .into());
                }
            }
        }
        // #3529: this router owner FOLLOWS its partition (a failover
        // moved leadership off it). It proves it is caught up through a
        // read index taken from the live leader, then waits until it has
        // applied through it, so history listing stays live without
        // moving leadership back.
        let deadline = tokio::time::Instant::now() + timeout;
        let before = self.local_read_lineage(&part, p);
        let adopting_before = self.promotion_adoption_pending(p);
        let read_index = match leader {
            None => Err(ReadIndexError::Failed("it has no live leader".to_string())),
            // Boxed: polled inline, the peer round-trip's debug-build poll
            // frames pushed callers of this fence (the forwarded-mutation
            // and partition-rebuild paths) past the 2 MiB test-thread /
            // tokio-worker stack (stack overflow in CI, #3533).
            Some(l) => Box::pin(self.remote_leader_read_index(p, l, deadline)).await,
        };
        let (read_index, leader_lineage) = read_index.map_err(|e| {
            let reason = |why: String| {
                format!(
                    "partition {p} cannot confirm a leader-applied position ({why}); \
                     nothing was deleted, retry later"
                )
            };
            match (e, leader) {
                (ReadIndexError::Unsupported(why), Some(leader)) if !adopting_before => {
                    ReadFenceError::LeaderPredatesReadIndex {
                        why: reason(why),
                        led: LedLineage {
                            leader,
                            lineage: before,
                        },
                    }
                }
                (ReadIndexError::Unsupported(why) | ReadIndexError::Failed(why), _) => {
                    ReadFenceError::Unconfirmed(reason(why))
                }
            }
        })?;
        #[cfg(test)]
        if self
            .owned_partitions_raft_fence_promote_during_probe
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            // Models a promotion adopted while the read-index request ran.
            let mut map = self
                .promotion_epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let entry = map.entry(p).or_insert((0, leader.unwrap_or(me)));
            entry.0 = entry.0.saturating_add(1);
        }
        #[cfg(test)]
        let read_index = read_index.map(|i| {
            i.saturating_add(
                self.owned_partitions_raft_fence_read_index_lead
                    .load(std::sync::atomic::Ordering::SeqCst),
            )
        });
        let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
        if part
            .raft
            .wait(Some(budget))
            .applied_index_at_least(read_index, "follower read index (#3529)")
            .await
            .is_err()
        {
            return Err(format!(
                "partition {p} did not apply through a leader-confirmed position \
                     within {} ms; nothing was deleted, retry later",
                timeout.as_millis()
            )
            .into());
        }
        // The local group must still be the registered, live one, led by
        // the leader that gave the read index, on an unchanged lineage
        // (#3479 review): a promotion restarts indices.
        let same_live_group = self.raft.get(p).is_some_and(|now| Arc::ptr_eq(&now, &part))
            && live_current_leader(&part.raft.metrics().borrow()) == leader;
        let after = self.local_read_lineage(&part, p);
        // A promotion adopted but not yet installed labels the OLD group
        // with the NEW epoch, so the lineages alone could still match.
        let same_live_group =
            same_live_group && !adopting_before && !self.promotion_adoption_pending(p);
        if !follower_fence_lineage_holds(before, leader_lineage, after, same_live_group) {
            return Err(format!(
                "partition {p}'s Raft lineage changed during the fence; \
                     nothing was deleted, retry later"
            )
            .into());
        }
        Ok(())
    }
}

/// One engine-actor turn on `handle`, bounded by
/// [`ENGINE_HEALTH_PROBE_BOUND`] for BOTH lifecycle acquisition and dispatch,
/// cancel-before-start (#3732 review): a job that times out never runs later.
/// `Err` when the lifecycle is busy, or the actor is gone, stalled or already
/// has [`MAX_QUEUED_BOUNDED_JOBS`](crate::deepthi::MAX_QUEUED_BOUNDED_JOBS)
/// such turns queued.
pub(crate) async fn bounded_engine_turn<R, F>(handle: &DeepthiHandle, f: F) -> Result<R, String>
where
    F: FnOnce(&mut Journal) -> R + Send + 'static,
    R: Send + 'static,
{
    let lease = Arc::new(
        tokio::time::timeout(ENGINE_HEALTH_PROBE_BOUND, handle.lifecycle_shared())
            .await
            .map_err(|_| "the partition's engine lifecycle is busy".to_string())?,
    );
    handle
        .try_with_within(ENGINE_HEALTH_PROBE_BOUND, &lease, f)
        .await
        .ok_or_else(|| "the partition's engine actor is gone or stalled".to_string())
}

#[cfg(test)]
#[path = "replica_read_tests.rs"]
mod replica_read_tests;
