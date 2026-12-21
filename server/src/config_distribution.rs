//! Ordered, durable cross-partition distribution of partition-0
//! configuration records — cluster variables and global task listeners
//! (#3606).
//!
//! Partition 0 is the authority for both. Every authoritative write there is
//! stamped with a monotonic revision and records a *pending distribution* in
//! the SAME proposal (engine-core `distribution_guard`). The node that writes
//! partition 0 drains that pending set: for each pending record it builds the
//! copy from partition 0's CURRENT state ([`Engine::pending_distributions`]),
//! applies it on every other partition, and only then commits an
//! acknowledgement on partition 0, which clears the record from the pending
//! set. Two properties follow:
//!
//! * **Ordering.** A copy carries its revision and a partition applies it
//!   only when it is newer than the one it holds (tombstones included), so
//!   copies racing from concurrent writes, from two gateways, or from a
//!   resumed and a live distribution can arrive in any order and every
//!   partition still converges on partition 0's latest record. A stale
//!   update can never resurrect a deleted record.
//! * **Durability.** A fan-out interrupted by a crash, a leader change or an
//!   unreachable partition leaves the record pending in partition 0's
//!   replicated state; [`ServerImpl::spawn_distribution_resumer`] re-drives it
//!   on whichever node writes partition 0 next, until it is acknowledged.
//!
//! There is one distributor ([`ServerImpl::distribute_pending`]); the write
//! path and the resumer share it, so they cannot drift apart.
//!
//! [`Engine::pending_distributions`]: nanobpmn_engine_core::Engine::pending_distributions
use nanobpmn_engine_core::{Command, PendingDistribution};

use crate::ServerImpl;

/// The boxed future of [`ServerImpl::distribute_pending`].
pub(crate) type DistributionFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<usize, (u16, String)>> + Send + 'a>>;

/// How often the resumer re-drives partition 0's pending distributions.
pub(crate) const DISTRIBUTION_RESUME_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(5);

/// Upper bound on one distribution step: applying a copy on one partition,
/// or committing its acknowledgement on partition 0. A stalled recipient
/// (a local engine actor or durability wait that never answers) must not
/// hold the per-node distribution lock forever. Abandoning the wait is safe:
/// an already-enqueued apply still settles (copies are revisioned and
/// idempotent), and the record is acknowledged only after every copy
/// returned success, so a timed-out copy leaves it pending for the resumer.
pub(crate) const DISTRIBUTION_STEP_BOUND: std::time::Duration = std::time::Duration::from_secs(30);

/// Upper bound on the distribution an authoritative write drains before it
/// answers. Past it the write still succeeds and answers success (#3778):
/// the record stays pending on partition 0 for the resumer. Bounding it lets a forwarded write's deadline
/// ([`authoritative_forward_deadline`]) be derived rather than guessed.
pub(crate) const AUTHORITATIVE_DRAIN_BOUND: std::time::Duration =
    std::time::Duration::from_secs(10);

/// How many pending records one distributor page reads inside the
/// partition-0 actor: a backlog behind an unavailable recipient is copied
/// at most a page at a time, never whole in one synchronous actor turn.
pub(crate) const DISTRIBUTION_PAGE: usize = 32;

/// Upper bound on the pages one drain reads, so a stream of concurrent
/// writes cannot keep a drain running indefinitely; what is left stays
/// pending for the next drain or the resumer.
pub(crate) const DISTRIBUTION_MAX_PAGES: usize = 64;

/// The deadline for forwarding a command on partition `p` to its leader.
/// An authoritative partition-0 write answers only after its distribution
/// drained (bounded by [`AUTHORITATIVE_DRAIN_BOUND`]), so the plain write
/// forward deadline would report a committed write as failed, and a
/// retried CREATE would then answer 409 (PR #3702 review). Everything else
/// keeps the plain deadline.
pub(crate) fn forward_deadline(p: u64, command: &Command) -> std::time::Duration {
    let base = nano_server_raft::peer::fast_forward_timeout();
    if p == 0 && is_authoritative_config_write(command) {
        authoritative_forward_deadline(base)
    } else {
        base
    }
}

/// `base` plus the drain an authoritative write waits for.
pub(crate) fn authoritative_forward_deadline(base: std::time::Duration) -> std::time::Duration {
    base.saturating_add(AUTHORITATIVE_DRAIN_BOUND)
}

/// The capability verdict for sending a revisioned copy of partition `p` to
/// `node`: an incompatible recipient is a retryable 503 that leaves the
/// distribution pending.
pub(crate) fn distribution_capability(
    p: u64,
    node: impl std::fmt::Display,
    supported: bool,
) -> Result<(), (u16, String)> {
    if supported {
        Ok(())
    } else {
        Err((
            503,
            format!(
                "partition {p}'s leader {node} does not support configuration distribution \
                 yet (rolling upgrade in progress); the distribution stays pending"
            ),
        ))
    }
}

/// Drains the pending distribution an authoritative write just committed
/// on partition 0, under `bound`, and NEVER fails the write (#3778).
///
/// Once partition 0 has committed, the write is durable and its
/// distribution is recorded as pending, so the resumer converges every
/// partition (copies are revisioned, deletes tombstoned). Turning a slow or
/// failed fan-out into a 503 here would report a committed write as failed:
/// a retried CREATE then gets 409 and a retried DELETE 404. So a drain that
/// times out or fails is logged and left to the resumer, and the write
/// answers success.
///
/// The drain outcome is deliberately NOT a `Result`: a caller cannot `?` it
/// back into the write's reply, so the 503-after-commit defect cannot be
/// reintroduced by an error-propagating caller. Write paths go through
/// [`commit_then_drain`], which owns the whole commit-then-drain sequence.
pub(crate) async fn drain_after_commit<F>(bound: std::time::Duration, drain: F) -> DrainAfterCommit
where
    F: std::future::Future<Output = Result<usize, (u16, String)>>,
{
    use futures_util::FutureExt as _;
    // A panicking drain (e.g. a recipient actor that died mid read-back)
    // must not unwind the request after partition 0 committed: it is a
    // deferred drain like any other failure (PR #3967 review).
    let guarded = async move {
        match std::panic::AssertUnwindSafe(drain).catch_unwind().await {
            Ok(result) => result,
            Err(_) => Err((503, "the configuration distribution panicked".to_string())),
        }
    };
    match bounded_step(bound, "the configuration distribution", guarded).await {
        Ok(n) => DrainAfterCommit::Distributed(n),
        Err((status, detail)) => {
            tracing::warn!(
                "configuration write committed on partition 0; its distribution is deferred to the resumer ({status}: {detail})"
            );
            DrainAfterCommit::Deferred(status)
        }
    }
}

/// What a post-commit drain did; never an error for the write (#3778).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DrainAfterCommit {
    /// The pending distribution was acknowledged by this many recipients.
    Distributed(usize),
    /// The drain stalled or failed with this status; the record stays
    /// pending for the resumer.
    Deferred(u16),
}

/// The single commit-then-drain sequence of an authoritative configuration
/// write (#3778). The commit's result is the write's reply; the drain runs
/// only after a successful commit (when `authoritative`), under `bound`, and
/// can never change that reply.
pub(crate) async fn commit_then_drain<T, C, D>(
    authoritative: bool,
    bound: std::time::Duration,
    commit: C,
    drain: impl FnOnce() -> D,
) -> Result<T, (u16, String)>
where
    C: std::future::Future<Output = Result<T, (u16, String)>>,
    D: std::future::Future<Output = Result<usize, (u16, String)>>,
{
    let record = commit.await?;
    if authoritative {
        // Building the drain future can panic too; it is equally post-commit.
        let _outcome: DrainAfterCommit = match std::panic::catch_unwind(
            std::panic::AssertUnwindSafe(drain),
        ) {
            Ok(fut) => drain_after_commit(bound, fut).await,
            Err(_) => {
                tracing::warn!(
                    "configuration write committed on partition 0; building its distribution panicked, deferred to the resumer"
                );
                DrainAfterCommit::Deferred(503)
            }
        };
    }
    Ok(record)
}

/// Runs one distribution step under `bound`; a timeout is a retryable 503.
pub(crate) async fn bounded_step<T>(
    bound: std::time::Duration,
    what: &str,
    step: impl std::future::Future<Output = Result<T, (u16, String)>>,
) -> Result<T, (u16, String)> {
    match tokio::time::timeout(bound, step).await {
        Ok(result) => result,
        Err(_) => Err((503, format!("{what} did not complete within {bound:?}"))),
    }
}

/// The outcome of one supervised distribution attempt: a panicked or
/// cancelled attempt is a retryable 503, so the resumer keeps running.
pub(crate) async fn supervised_attempt<T>(
    attempt: tokio::task::JoinHandle<Result<T, (u16, String)>>,
) -> Result<T, (u16, String)> {
    match attempt.await {
        Ok(result) => result,
        Err(e) => Err((503, format!("the distribution attempt failed: {e}"))),
    }
}

/// Whether forwarding `command` to a remote partition leader requires that
/// leader to advertise
/// [`crate::falcon::cluster_join::FEATURE_CONFIG_DISTRIBUTION`]: a
/// revisioned distributed copy does, because a previous-release binary
/// answers 200 but discards the revision and tombstone, and so does an
/// authoritative partition-0 write, which an older leader would commit
/// without recording its pending distribution. Checked on the EXACT
/// link the copy is sent on (PR #3702 review), so a recipient that reconnects
/// on an older binary between a separate check and the send cannot slip in.
pub(crate) fn requires_distribution_capability(command: &Command) -> bool {
    match command {
        Command::CreateClusterVariable { .. }
        | Command::DeleteClusterVariable { .. }
        | Command::CreateGlobalTaskListener { .. }
        | Command::DeleteGlobalTaskListener { .. } => true,
        // An authoritative partition-0 write too (PR #3702 review): a
        // partition-0 leader that reconnected on the previous binary would
        // commit it without recording a pending distribution.
        Command::UpdateClusterVariable { .. } | Command::UpdateGlobalTaskListener { .. } => true,
        _ => false,
    }
}

/// Whether `command` is an AUTHORITATIVE partition-0 configuration write —
/// one that records a pending distribution which must then be drained.
/// Distributed copies and acknowledgements are not.
pub(crate) fn is_authoritative_config_write(command: &Command) -> bool {
    match command {
        Command::CreateClusterVariable { distributed, .. }
        | Command::DeleteClusterVariable { distributed, .. }
        | Command::CreateGlobalTaskListener { distributed, .. }
        | Command::DeleteGlobalTaskListener { distributed, .. } => !distributed,
        Command::UpdateClusterVariable { .. } | Command::UpdateGlobalTaskListener { .. } => true,
        _ => false,
    }
}

/// The largest distributed copy an AUTHORITATIVE create/update of
/// configuration can produce on partition 0 (PR #3702 review): the copy adds
/// `distributed: true` and a revision to the record, and an update's copy is a
/// full create carrying the record's kind. Sized with the maximal revision and
/// the longest kind, so a write whose copy could never fit a recipient's
/// replicated command limit is refused BEFORE partition 0 commits it (else
/// the copy is rejected for size forever and the key stays pending, blocking
/// the records queued behind it). Deletes are sized too (PR #3702 review):
/// their copy also gains a revision, so after the RPC cap is lowered a delete
/// near the limit could commit while its copy is refused forever. `None` for
/// anything that produces no copy (copies, acknowledgements, other commands).
pub(crate) fn worst_case_distributed_copy(command: &Command) -> Option<Command> {
    match command {
        Command::CreateClusterVariable {
            tenant_id,
            name,
            value,
            metadata,
            distributed: false,
            ..
        }
        | Command::UpdateClusterVariable {
            tenant_id,
            name,
            value,
            metadata,
        } => Some(Command::CreateClusterVariable {
            tenant_id: tenant_id.clone(),
            name: name.clone(),
            value: value.clone(),
            kind: nanobpmn_engine_core::ClusterVariableKind::SecretReference,
            metadata: metadata.clone(),
            distributed: true,
            revision: u64::MAX,
        }),
        Command::CreateGlobalTaskListener {
            listener,
            distributed: false,
            ..
        }
        | Command::UpdateGlobalTaskListener { listener } => {
            Some(Command::CreateGlobalTaskListener {
                listener: listener.clone(),
                distributed: true,
                revision: u64::MAX,
            })
        }
        Command::DeleteClusterVariable {
            tenant_id,
            name,
            distributed: false,
            ..
        } => Some(Command::DeleteClusterVariable {
            tenant_id: tenant_id.clone(),
            name: name.clone(),
            distributed: true,
            revision: u64::MAX,
        }),
        Command::DeleteGlobalTaskListener {
            id,
            distributed: false,
            ..
        } => Some(Command::DeleteGlobalTaskListener {
            id: id.clone(),
            distributed: true,
            revision: u64::MAX,
        }),
        _ => None,
    }
}

/// Refuses (413) an authoritative configuration write whose distributed copy
/// would exceed `limit`, the replicated command limit, when there is any
/// other partition to copy it to. See [`worst_case_distributed_copy`].
pub(crate) fn check_distributed_copy_fits(
    command: &Command,
    partition_count: u64,
    caller: Option<nanobpmn_engine_core::CallerClaims>,
    limit: u64,
) -> Result<(), (u16, String)> {
    if partition_count <= 1 {
        return Ok(());
    }
    let Some(copy) = worst_case_distributed_copy(command) else {
        return Ok(());
    };
    match crate::raft::oversized_replicated_command(&copy, caller, limit) {
        Some(need) => Err((
            413,
            format!(
                "the configuration record's distributed copy (~{need} bytes) exceeds the \
                 replicated command limit of {limit} bytes (derived from \
                 NANOBPMN_RAFT_MAX_RPC_BYTES)"
            ),
        )),
        None => Ok(()),
    }
}

impl ServerImpl {
    /// [`check_distributed_copy_fits`] against THIS node's partition count and
    /// replicated command limit. Run both at the originating gateway (fail
    /// fast) and on the partition-0 leader that commits the write, so a
    /// forwarded write is sized against the committing leader's own limit.
    pub(crate) fn check_authoritative_copy_fits(
        &self,
        command: &Command,
    ) -> Result<(), (u16, String)> {
        check_distributed_copy_fits(
            command,
            self.engine.partition_count() as u64,
            nano_server_raft::caller::current(),
            crate::raft::replicated_command_limit_bytes(),
        )
    }

    /// Drains partition 0's pending distributions (see the module docs):
    /// applies each pending copy on every other partition, then acknowledges
    /// it on partition 0. Serialized per node, so a write and the resumer do
    /// not fan out the same record concurrently (harmless — copies are
    /// revisioned — but wasteful). `Ok(n)` with the number acknowledged;
    /// `Err` on the first partition that cannot take a copy, leaving that
    /// record (and the rest) pending for the resumer.
    ///
    /// Boxed: the write path reaches it from inside the per-partition apply
    /// it also drives (`apply_*_local` on partition 0), a recursive async
    /// call the compiler cannot size without the indirection.
    pub(crate) fn distribute_pending(&self) -> DistributionFuture<'_> {
        Box::pin(async move {
            let _serial = self.config_distribution.lock().await;
            let Some(handle) = self.engine_handle_for(0) else {
                return Err((
                    503,
                    "partition 0 is not hosted here; its pending distributions cannot be read"
                        .to_string(),
                ));
            };
            // The journal applies an entry to engine state before its write
            // is durable, so the snapshot may hold a concurrent authoritative
            // write whose persistence is still pending, failed or timed out.
            // Take a durability barrier in the same critical section (as
            // `drain_resource_deletion_release_outbox_pass` does): it
            // resolves only once every write enqueued before the snapshot is
            // durable, and fails closed when the writer is gone. Nothing is
            // distributed unless it does, so no recipient ever persists a
            // revision partition 0 could lose on restart.
            let partitions = self.engine.partition_count() as u64;
            let mut acknowledged = 0;
            let mut drained = false;
            // Page by page (PR #3702 review): each actor turn copies at most
            // `DISTRIBUTION_PAGE` records; acknowledging a page clears it, so
            // the next read sees what is still pending.
            // One extra read past the last distributing page (PR #3702
            // review): a backlog the final page cleared exactly is drained,
            // not misreported as unfinished.
            for page in 0..=DISTRIBUTION_MAX_PAGES {
                let Some((pending, barrier)) = tokio::time::timeout(
                    crate::ENGINE_HEALTH_PROBE_BOUND,
                    handle.try_with(|j| {
                        let pending = j.engine().pending_distributions_page(DISTRIBUTION_PAGE);
                        let barrier = (!pending.is_empty()).then(|| j.barrier());
                        (pending, barrier)
                    }),
                )
                .await
                .ok()
                .flatten() else {
                    return Err((
                        503,
                        "partition 0's pending distributions could not be read".to_string(),
                    ));
                };
                let barrier = match drain_page_step(page, barrier) {
                    DrainPageStep::Drained => {
                        drained = true;
                        break;
                    }
                    DrainPageStep::Exhausted(barrier) => {
                        // Check-only read: nothing is distributed, so its
                        // durability is not observed (PR #3702 review).
                        barrier.detach();
                        break;
                    }
                    DrainPageStep::Distribute(barrier) => barrier,
                };
                let durable =
                    tokio::time::timeout(crate::ENGINE_HEALTH_PROBE_BOUND, barrier.wait_durable())
                        .await
                        .unwrap_or(false);
                if !durable {
                    return Err((
                        503,
                        "partition 0's pending configuration writes are not yet durable; \
                         the distribution stays pending and will be resumed"
                            .to_string(),
                    ));
                }
                for distribution in pending {
                    self.distribute_one(&distribution, partitions).await?;
                    acknowledged += 1;
                }
            }
            drain_outcome(drained, acknowledged)
        })
    }

    /// Applies one pending copy on partitions `1..partitions`, then commits
    /// its acknowledgement on partition 0.
    async fn distribute_one(
        &self,
        distribution: &PendingDistribution,
        partitions: u64,
    ) -> Result<(), (u16, String)> {
        let is_listener = matches!(
            distribution.copy,
            Command::CreateGlobalTaskListener { .. } | Command::DeleteGlobalTaskListener { .. }
        );
        for p in 1..partitions {
            // A remote recipient must understand revisioned copies: the
            // forward (`apply_*_on`) checks the capability on the exact link
            // it sends the copy on (`requires_distribution_capability`), so
            // an incompatible recipient fails this step and the record stays
            // pending (PR #3702 review).
            let copy = distribution.copy.clone();
            let applied = bounded_step(DISTRIBUTION_STEP_BOUND, "the copy", async {
                if is_listener {
                    self.apply_global_task_listener_on(p, copy)
                        .await
                        .map(|_| ())
                } else {
                    self.apply_cluster_variable_on(p, copy).await.map(|_| ())
                }
            })
            .await;
            if let Err((status, detail)) = applied {
                tracing::warn!(
                    partition = p,
                    target = ?distribution.target,
                    revision = distribution.revision,
                    error = %detail,
                    "configuration distribution incomplete; it stays pending on partition 0 \
                     and is resumed"
                );
                return Err((
                    status,
                    format!(
                        "committed on partition 0, but partition {p} has not received it yet \
                         ({detail}); the distribution is pending and will be resumed"
                    ),
                ));
            }
        }
        let key = nanobpmn_engine_core::compose_key(0, 0);
        bounded_step(
            DISTRIBUTION_STEP_BOUND,
            "the partition-0 acknowledgement",
            async {
                self.apply_partition_command(key, distribution.acknowledgement())
                    .await
                    .map(|_| ())
            },
        )
        .await
    }

    /// Re-drives partition 0's pending distributions in the background on
    /// whichever node writes partition 0 (#3606), so a fan-out interrupted
    /// by a crash, restart, failover or unreachable partition converges
    /// without a client re-issuing the write.
    pub(crate) fn spawn_distribution_resumer(&self) {
        let server = self.clone();
        tokio::spawn(async move {
            let mut warned = false;
            loop {
                tokio::time::sleep(DISTRIBUTION_RESUME_INTERVAL).await;
                if !server.writes_partition0() {
                    continue;
                }
                // Each attempt runs supervised in its own task: a recipient
                // actor that dies mid-copy or mid-read-back panics its
                // `DeepthiHandle::with` call, and that must fail only this
                // attempt, never end the resumer (#3606).
                let attempt = server.clone();
                let outcome =
                    supervised_attempt(tokio::spawn(
                        async move { attempt.distribute_pending().await },
                    ))
                    .await;
                match outcome {
                    Ok(0) => {}
                    Ok(n) => {
                        tracing::info!(acknowledged = n, "resumed configuration distribution");
                        warned = false;
                    }
                    Err((_, detail)) => {
                        if !warned {
                            tracing::warn!(%detail, "configuration distribution not done yet; retrying");
                            warned = true;
                        }
                    }
                }
            }
        });
    }
}

/// What one page read of the drain does next (PR #3702 review). Page
/// `DISTRIBUTION_MAX_PAGES` is a check-only read: an empty backlog there
/// means the earlier pages drained it; anything still pending is left to
/// the resumer. `Exhausted` hands the unused barrier back rather than
/// dropping it: a pending journal `Commit` must be explicitly detached
/// (dropping it is a debug drop bomb, #1855).
#[derive(Debug, PartialEq, Eq)]
enum DrainPageStep<B> {
    Drained,
    Exhausted(B),
    Distribute(B),
}

fn drain_page_step<B>(page: usize, barrier: Option<B>) -> DrainPageStep<B> {
    match barrier {
        None => DrainPageStep::Drained,
        Some(barrier) if page >= DISTRIBUTION_MAX_PAGES => DrainPageStep::Exhausted(barrier),
        Some(barrier) => DrainPageStep::Distribute(barrier),
    }
}

/// The result of a page-bounded drain (PR #3702 review). Success means the
/// backlog is empty: a drain that stopped at `DISTRIBUTION_MAX_PAGES` with
/// records still pending may not have reached the requesting write (it can
/// sort after the drained pages), so it fails closed with 503 and the
/// resumer finishes the rest, rather than reporting an undistributed write
/// as done.
fn drain_outcome(drained: bool, acknowledged: usize) -> Result<usize, (u16, String)> {
    if drained {
        Ok(acknowledged)
    } else {
        Err((
            503,
            format!(
                "configuration distribution acknowledged {acknowledged} records but more \
                 remain pending; the rest stays pending and will be resumed"
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn var_create(value: &str) -> Command {
        Command::CreateClusterVariable {
            tenant_id: None,
            name: "v".into(),
            value: nanobpmn_engine_core::Value::Str(value.into()),
            kind: Default::default(),
            metadata: Default::default(),
            distributed: false,
            revision: 0,
        }
    }

    /// PR #3702 review: an authoritative create that itself fits the command
    /// limit exactly is refused when its distributed copy (revision + flag)
    /// would not, so partition 0 never commits a record it cannot distribute.
    #[test]
    fn create_whose_copy_exceeds_the_limit_is_refused_at_the_boundary() {
        let command = var_create(&"x".repeat(4000));
        let own = crate::raft::oversized_replicated_command(&command, None, 0).unwrap();
        let copy = worst_case_distributed_copy(&command).unwrap();
        let need = crate::raft::oversized_replicated_command(&copy, None, 0).unwrap();
        assert!(
            need > own,
            "the copy is larger than the authoritative write"
        );
        // The write alone fits; its copy does not: refused.
        let err = check_distributed_copy_fits(&command, 2, None, own).unwrap_err();
        assert_eq!(err.0, 413);
        assert_eq!(
            check_distributed_copy_fits(&command, 2, None, need - 1)
                .unwrap_err()
                .0,
            413
        );
        assert!(check_distributed_copy_fits(&command, 2, None, need).is_ok());
        // A single partition has nothing to copy to.
        assert!(check_distributed_copy_fits(&command, 1, None, own).is_ok());
    }

    /// PR #3702 review: a delete whose distributed copy exceeds a lowered
    /// limit is refused before partition 0 commits it.
    #[test]
    fn delete_whose_copy_exceeds_the_limit_is_refused() {
        let command = Command::DeleteClusterVariable {
            tenant_id: Some("t".into()),
            name: "n".repeat(4000),
            distributed: false,
            revision: 0,
        };
        let own = crate::raft::oversized_replicated_command(&command, None, 0).unwrap();
        let copy = worst_case_distributed_copy(&command).unwrap();
        let need = crate::raft::oversized_replicated_command(&copy, None, 0).unwrap();
        assert!(need > own);
        assert_eq!(
            check_distributed_copy_fits(&command, 2, None, own)
                .unwrap_err()
                .0,
            413
        );
        assert!(check_distributed_copy_fits(&command, 2, None, need).is_ok());
    }

    /// Every authoritative write shape (create, update, delete) sizes a
    /// copy; distributed copies do not.
    #[test]
    fn worst_case_copy_covers_every_authoritative_create_and_update() {
        assert!(worst_case_distributed_copy(&var_create("a")).is_some());
        let update = Command::UpdateClusterVariable {
            tenant_id: Some("t".into()),
            name: "v".into(),
            value: nanobpmn_engine_core::Value::Null,
            metadata: Default::default(),
        };
        assert!(matches!(
            worst_case_distributed_copy(&update),
            Some(Command::CreateClusterVariable {
                distributed: true,
                revision: u64::MAX,
                ..
            })
        ));
        let listener = nanobpmn_engine_core::GlobalTaskListener {
            id: "l".into(),
            job_type: "j".into(),
            event_types: Vec::new(),
            retries: 3,
            after_non_global: false,
            priority: 0,
            source: Default::default(),
        };
        let listener_copy = listener.clone();
        let create = Command::CreateGlobalTaskListener {
            listener: listener.clone(),
            distributed: false,
            revision: 0,
        };
        assert!(worst_case_distributed_copy(&create).is_some());
        assert!(
            worst_case_distributed_copy(&Command::UpdateGlobalTaskListener { listener }).is_some()
        );
        let copy = Command::CreateGlobalTaskListener {
            listener: listener_copy,
            distributed: true,
            revision: 3,
        };
        assert!(worst_case_distributed_copy(&copy).is_none());
        // PR #3702 review: authoritative deletes are sized as well.
        let delete = Command::DeleteClusterVariable {
            tenant_id: None,
            name: "v".into(),
            distributed: false,
            revision: 0,
        };
        assert!(matches!(
            worst_case_distributed_copy(&delete),
            Some(Command::DeleteClusterVariable {
                distributed: true,
                revision: u64::MAX,
                ..
            })
        ));
        let listener_delete = Command::DeleteGlobalTaskListener {
            id: "l".into(),
            distributed: false,
            revision: 0,
        };
        assert!(matches!(
            worst_case_distributed_copy(&listener_delete),
            Some(Command::DeleteGlobalTaskListener {
                distributed: true,
                revision: u64::MAX,
                ..
            })
        ));
        let delete_copy = Command::DeleteClusterVariable {
            tenant_id: None,
            name: "v".into(),
            distributed: true,
            revision: 3,
        };
        assert!(worst_case_distributed_copy(&delete_copy).is_none());
        // Class guard: every authoritative config write is sized.
        for command in [var_create("a"), update, delete, listener_delete] {
            assert!(is_authoritative_config_write(&command));
            assert!(worst_case_distributed_copy(&command).is_some());
        }
    }

    /// PR #3702 review: a backlog the last distributing page cleared exactly
    /// is drained (the check-only read finds it empty), not a 503.
    #[test]
    fn last_page_clearing_the_backlog_is_drained() {
        let last = DISTRIBUTION_MAX_PAGES - 1;
        assert_eq!(
            drain_page_step(last, Some(())),
            DrainPageStep::Distribute(())
        );
        assert_eq!(
            drain_page_step::<()>(DISTRIBUTION_MAX_PAGES, None),
            DrainPageStep::Drained
        );
        assert_eq!(
            drain_page_step(DISTRIBUTION_MAX_PAGES, Some(())),
            DrainPageStep::Exhausted(())
        );
        assert_eq!(drain_page_step::<()>(0, None), DrainPageStep::Drained);
    }

    /// PR #3702 review: no step may drop the barrier it was given (a pending
    /// journal `Commit` is a debug drop bomb); every non-empty read hands it
    /// back so the caller waits on or detaches it.
    #[test]
    fn drain_step_never_drops_a_pending_barrier() {
        struct Bomb(bool);
        impl Drop for Bomb {
            fn drop(&mut self) {
                assert!(self.0, "barrier dropped without being handled");
            }
        }
        for page in [0, DISTRIBUTION_MAX_PAGES - 1, DISTRIBUTION_MAX_PAGES] {
            match drain_page_step(page, Some(Bomb(false))) {
                DrainPageStep::Drained => panic!("non-empty read reported drained"),
                DrainPageStep::Exhausted(mut b) | DrainPageStep::Distribute(mut b) => b.0 = true,
            }
        }
    }

    #[test]
    fn unfinished_drain_fails_closed() {
        assert_eq!(drain_outcome(true, 3), Ok(3));
        assert_eq!(drain_outcome(true, 0), Ok(0));
        let err = drain_outcome(false, DISTRIBUTION_MAX_PAGES * DISTRIBUTION_PAGE);
        assert!(matches!(err, Err((503, _))));
    }

    /// A recipient that never answers must not hold the distribution lock
    /// forever: the step times out as a retryable 503.
    #[tokio::test(start_paused = true)]
    async fn stalled_step_times_out() {
        let r: Result<(), _> =
            bounded_step(DISTRIBUTION_STEP_BOUND, "the copy", std::future::pending()).await;
        assert_eq!(r.map_err(|(s, _)| s), Err(503));
    }

    /// A recipient actor dying mid-copy panics the attempt; supervision
    /// turns that into a retryable failure so the resumer loop survives
    /// and a later attempt still runs.
    #[tokio::test]
    async fn panicked_attempt_is_retryable_and_the_next_attempt_runs() {
        let r: Result<u64, _> =
            supervised_attempt(tokio::spawn(async { panic!("recipient actor is gone") })).await;
        assert_eq!(r.map_err(|(s, _)| s), Err(503));
        let next = supervised_attempt(tokio::spawn(async { Ok::<u64, (u16, String)>(1) })).await;
        assert_eq!(next, Ok(1));
    }

    /// PR #3702 review: a recipient leader on a previous release must not
    /// receive a copy it would accept and silently strip of its revision.
    #[test]
    fn incapable_recipient_leaves_the_distribution_pending() {
        assert_eq!(distribution_capability(1, 7, true), Ok(()));
        let err = distribution_capability(2, 7, false).unwrap_err();
        assert_eq!(err.0, 503);
        assert!(err.1.contains("stays pending"), "{}", err.1);
    }

    /// PR #3702 review: a forwarded authoritative write waits for its
    /// distribution drain, so its deadline covers the drain bound; every
    /// other forward keeps the plain deadline.
    #[test]
    fn authoritative_forward_deadline_covers_the_drain() {
        let base = std::time::Duration::from_millis(2500);
        let deadline = authoritative_forward_deadline(base);
        assert!(deadline >= base + AUTHORITATIVE_DRAIN_BOUND);
        let write = Command::DeleteClusterVariable {
            tenant_id: None,
            name: "a".into(),
            distributed: false,
            revision: 0,
        };
        let copy = Command::DeleteClusterVariable {
            tenant_id: None,
            name: "a".into(),
            distributed: true,
            revision: 3,
        };
        let plain = nano_server_raft::peer::fast_forward_timeout();
        assert_eq!(
            forward_deadline(0, &write),
            authoritative_forward_deadline(plain)
        );
        assert_eq!(forward_deadline(1, &write), plain);
        assert_eq!(forward_deadline(0, &copy), plain);
        assert_eq!(
            authoritative_forward_deadline(std::time::Duration::MAX),
            std::time::Duration::MAX
        );
    }

    /// PR #3702 review: every distributed copy AND every authoritative
    /// partition-0 write (create, update and delete, for both configuration
    /// kinds) is gated on the receiving leader's capability at the forward
    /// itself, so a leader that reconnected on the previous binary can
    /// neither discard a copy's revision nor commit a write without
    /// recording its pending distribution.
    #[test]
    fn config_writes_require_the_capability_on_the_send_link() {
        for distributed in [false, true] {
            let commands = [
                Command::DeleteClusterVariable {
                    tenant_id: None,
                    name: "a".into(),
                    distributed,
                    revision: 1,
                },
                Command::DeleteGlobalTaskListener {
                    id: "l".into(),
                    distributed,
                    revision: 1,
                },
            ];
            for c in &commands {
                assert!(requires_distribution_capability(c), "{c:?}");
            }
        }
        let update = Command::UpdateClusterVariable {
            tenant_id: None,
            name: "a".into(),
            value: nanobpmn_engine_core::Value::Null,
            metadata: Default::default(),
        };
        assert!(requires_distribution_capability(&update));
    }

    #[tokio::test]
    async fn completed_step_passes_through() {
        let r = bounded_step(DISTRIBUTION_STEP_BOUND, "x", async {
            Ok::<_, (u16, String)>(7)
        })
        .await;
        assert_eq!(r, Ok(7));
    }

    /// #3778: a stalled recipient partition must not turn a committed
    /// write into a 503 (a retry would then see 409 / 404). The drain is
    /// bounded and its failure is reported only to the caller's log.
    #[tokio::test(start_paused = true)]
    async fn stalled_fan_out_after_commit_never_fails_the_write() {
        let bound = std::time::Duration::from_millis(50);
        let stalled = drain_after_commit(bound, std::future::pending()).await;
        assert_eq!(
            stalled,
            DrainAfterCommit::Deferred(503),
            "deferred, not hidden"
        );
        let failed = drain_after_commit(bound, async { Err((503, "incapable".to_string())) }).await;
        assert_eq!(failed, DrainAfterCommit::Deferred(503));
        assert_eq!(
            drain_after_commit(bound, async { Ok(2) }).await,
            DrainAfterCommit::Distributed(2)
        );
    }

    /// #3778 (PR review): the write path itself answers the committed record
    /// when the fan-out stalls or fails, and still fails when the COMMIT
    /// fails (without draining). Both cluster-variable and global-listener
    /// writes go through `commit_then_drain`, so this pins both callers.
    #[tokio::test(start_paused = true)]
    async fn write_path_answers_committed_record_despite_drain_failure() {
        let bound = std::time::Duration::from_millis(50);
        let stalled =
            commit_then_drain(true, bound, async { Ok::<_, (u16, String)>("rec") }, || {
                std::future::pending()
            })
            .await;
        assert_eq!(stalled, Ok("rec"));
        let failed = commit_then_drain(
            true,
            bound,
            async { Ok::<_, (u16, String)>("rec") },
            || async { Err((503, "incapable".to_string())) },
        )
        .await;
        assert_eq!(failed, Ok("rec"));
        let drained = std::cell::Cell::new(false);
        let commit_err = commit_then_drain(
            true,
            bound,
            async { Err::<&str, _>((409, "exists".to_string())) },
            || {
                drained.set(true);
                async { Ok(1) }
            },
        )
        .await;
        assert_eq!(commit_err, Err((409, "exists".to_string())));
        assert!(!drained.get(), "no drain after a failed commit");
        let non_auth = commit_then_drain(
            false,
            bound,
            async { Ok::<_, (u16, String)>("rec") },
            || {
                drained.set(true);
                async { Ok(1) }
            },
        )
        .await;
        assert_eq!(non_auth, Ok("rec"));
        assert!(!drained.get(), "non-authoritative writes do not drain");
    }

    /// PR #3967 review: a drain that panics (while polled, or while being
    /// built) after the commit still answers the committed record.
    #[tokio::test(start_paused = true)]
    async fn write_path_answers_committed_record_despite_drain_panic() {
        let bound = std::time::Duration::from_millis(50);
        let polled = commit_then_drain(
            true,
            bound,
            async { Ok::<_, (u16, String)>("rec") },
            || async {
                if true {
                    panic!("recipient actor died");
                }
                Ok(1)
            },
        )
        .await;
        assert_eq!(polled, Ok("rec"));
        let built = commit_then_drain(
            true,
            bound,
            async { Ok::<_, (u16, String)>("rec") },
            || -> std::future::Ready<Result<usize, (u16, String)>> {
                panic!("recipient actor died")
            },
        )
        .await;
        assert_eq!(built, Ok("rec"));
        assert_eq!(
            drain_after_commit(bound, async {
                if true {
                    panic!("boom");
                }
                Ok(1)
            })
            .await,
            DrainAfterCommit::Deferred(503)
        );
    }
}
