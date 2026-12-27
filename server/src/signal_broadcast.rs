//! The cluster-wide signal broadcast fan-out and its background continuation
//! (#2168, #4575). Moved out of `main.rs` (#3380, ADR 0064) to keep it under
//! its line ratchet.

use crate::*;

impl ServerImpl {
    /// The rest of a broadcast a peer asked this node to apply (#4575). The
    /// originator never re-sends a partition whose outcome this node reported
    /// as unknown, so this node owns finishing it.
    ///
    /// A broadcast that still has no key applied nowhere else, and the
    /// originator stops at the first unknown outcome without a key, so every
    /// other partition is owed by this node too. With a key, the originator
    /// keeps delivering the others and only the late partitions are.
    pub(crate) fn continue_peer_signal_broadcast(
        &self,
        signal_name: String,
        variables: Option<serde_json::Map<String, serde_json::Value>>,
        operation_reference: Option<i64>,
        signal_key: Option<u64>,
        late: Vec<(u64, LateApply)>,
    ) {
        let indeterminate: std::collections::BTreeSet<u64> = late.iter().map(|(p, _)| *p).collect();
        let completed = match signal_key {
            Some(_) => (0..self.engine.topology().num_partitions)
                .filter(|p| !indeterminate.contains(p))
                .collect(),
            None => Default::default(),
        };
        self.continue_signal_broadcast(SignalFanout {
            signal_name,
            variables,
            operation_reference,
            signal_key,
            accepted: false,
            completed,
            indeterminate,
            rejected: None,
            late,
        });
    }

    /// Finishes a broadcast in the background after its client was answered
    /// (#4575). Without this, one partition whose commit outlasts the
    /// observation bound silently cost every other partition the signal: no
    /// key was known, so nothing more was sent and nothing ever resumed.
    ///
    /// Each late outcome settles its partition: applied yields the key the
    /// other partitions were waiting for, and a proposal that never entered
    /// the log is owed again. Partitions that provably applied, or may have,
    /// are never re-sent, so no signal is delivered twice. Does nothing for a
    /// broadcast that is complete, refused, or confirmed undelivered (its
    /// client is told to retry). Lives in memory: a restart of this node
    /// ends it.
    pub(crate) fn continue_signal_broadcast(&self, mut fanout: SignalFanout) {
        /// About a minute, to ride out an election or a member restart.
        const ATTEMPTS: u32 = 120;
        const PAUSE: std::time::Duration = std::time::Duration::from_millis(500);
        let all: Vec<u64> = (0..self.engine.topology().num_partitions).collect();
        if fanout.rejected.is_some()
            || (fanout.late.is_empty()
                && (fanout.signal_key.is_none() || fanout.owed(&all).is_empty()))
        {
            return;
        }
        let server = self.clone();
        // Carries the caller: until a partition accepted the broadcast it is
        // still the client's command (#2801, #2828).
        nano_server_storage::caller_scope::spawn(async move {
            use futures_util::StreamExt as _;
            let mut pending = futures_util::stream::FuturesUnordered::new();
            loop {
                if fanout.rejected.is_none() && !fanout.owed(&all).is_empty() {
                    let accepted = fanout.accepted;
                    continue_if_accepted(
                        accepted,
                        server.signal_fanout_rounds(&mut fanout, ATTEMPTS, PAUSE),
                    )
                    .await;
                    server.signal_jobs_available();
                }
                for (p, late) in fanout.late.drain(..) {
                    pending.push(async move { (p, late.outcome().await) });
                }
                let Some((p, outcome)) = pending.next().await else {
                    break;
                };
                fanout.absorb_late(p, outcome);
                server.signal_jobs_available();
            }
            let owed = fanout.owed(&all);
            if owed.is_empty() && fanout.indeterminate.is_empty() {
                tracing::info!(
                    signal_name = %fanout.signal_name,
                    "signal broadcast completed after its client was answered"
                );
            } else {
                tracing::error!(
                    signal_name = %fanout.signal_name,
                    unknown = ?fanout.indeterminate,
                    undelivered = ?owed,
                    "signal broadcast ended incomplete"
                );
            }
        });
    }

    /// Up to `max_attempts` rounds of the cluster fan-out of
    /// [`Self::broadcast_signal_cluster`], `pause` apart.
    pub(crate) async fn signal_fanout_rounds(
        &self,
        fanout: &mut SignalFanout,
        max_attempts: u32,
        pause: std::time::Duration,
    ) {
        if fanout.rejected.is_some() {
            return;
        }
        let topology = self.engine.topology();
        let all: Vec<u64> = (0..topology.num_partitions).collect();
        let mut attempt: u32 = 0;
        loop {
            attempt += 1;
            // The partitions each write node still owes this attempt.
            let mut sends: std::collections::BTreeMap<u32, Vec<u64>> =
                std::collections::BTreeMap::new();
            for p in fanout.owed(&all) {
                // Rotates through `p`'s replicas when this node hosts none, so
                // retries reach a re-elected leader (#1582).
                let node = self.route_forward_candidate(p, attempt - 1);
                if node != topology.node_id {
                    sends.entry(node).or_default().push(p);
                }
            }
            for (node, partitions) in &sends {
                if fanout.rejected.is_some()
                    || !publish_fanout_may_send(fanout.signal_key, !fanout.indeterminate.is_empty())
                {
                    break;
                }
                match self.peers.link(*node).await {
                    Ok(link) => match link
                        .broadcast_signal(
                            fanout.signal_name.clone(),
                            fanout.variables.clone(),
                            partitions.clone(),
                            fanout.operation_reference,
                            fanout.signal_key,
                        )
                        .await
                    {
                        Ok(res) => {
                            if absorb_signal_fanout_reply(
                                res.status,
                                res.body.as_ref(),
                                partitions,
                                &mut fanout.signal_key,
                                &mut fanout.completed,
                                &mut fanout.indeterminate,
                                &mut fanout.rejected,
                            ) {
                                tracing::warn!(
                                    "signal fan-out to node {node}: status {}",
                                    res.status
                                )
                            }
                        }
                        Err(e) => {
                            // A pre-send failure (`NotSent`) never reached the
                            // peer, so it is safe to retry; only an outcome
                            // that may have committed is ambiguous.
                            if e.outcome_unknown() {
                                mark_indeterminate(
                                    partitions,
                                    &fanout.completed,
                                    &mut fanout.indeterminate,
                                );
                            }
                            tracing::warn!("signal fan-out to node {node} failed: {e}")
                        }
                    },
                    Err(e) => {
                        tracing::warn!("signal fan-out: node {node} unreachable: {e}")
                    }
                }
            }
            // A partition this node writes itself but did not apply (a
            // leadership gap) is owed too: retry until every partition is
            // applied somewhere, the fan-out turns ambiguous with no key
            // known, or attempts run out (the caller then decides whether
            // the broadcast continues in the background, #4575).
            let owed = fanout.owed(&all);
            let ambiguous = !fanout.indeterminate.is_empty();
            if fanout.rejected.is_some()
                || !signal_fanout_should_retry(
                    owed.len(),
                    fanout.signal_key.is_some(),
                    ambiguous,
                    attempt,
                    max_attempts,
                )
            {
                if !owed.is_empty() {
                    tracing::warn!(
                        signal_name = %fanout.signal_name,
                        "signal broadcast did not reach partitions {owed:?} in {attempt} round(s)"
                    );
                }
                break;
            }
            for &node in sends.keys() {
                self.peers.drop_link(node).await;
            }
            tokio::time::sleep(pause).await;
            // Owed partitions this node now leads apply locally, keyed.
            let local: Vec<u64> = owed
                .iter()
                .copied()
                .filter(|p| self.partition_write_node(*p) == topology.node_id)
                .collect();
            if !local.is_empty() && publish_fanout_may_send(fanout.signal_key, ambiguous) {
                let out = self
                    .broadcast_signal_local(
                        fanout.signal_name.clone(),
                        falcon::to_engine_vars(fanout.variables.clone()),
                        local,
                        fanout.operation_reference,
                        fanout.signal_key,
                    )
                    .await;
                fanout.absorb_local(out);
            }
        }
    }
}

/// The progress of one cluster-wide signal broadcast (#2168, #4575).
#[derive(Debug)]
pub(crate) struct SignalFanout {
    pub(crate) signal_name: String,
    pub(crate) variables: Option<serde_json::Map<String, serde_json::Value>>,
    pub(crate) operation_reference: Option<i64>,
    /// The broadcast's one key, once any partition confirmed applying it.
    pub(crate) signal_key: Option<u64>,
    /// Whether a partition of THIS node provably applied it, so the rest
    /// continues an accepted request (see [`continue_if_accepted`]).
    pub(crate) accepted: bool,
    /// The partitions that provably applied: never re-sent.
    pub(crate) completed: std::collections::BTreeSet<u64>,
    /// The partitions whose outcome is unknown: never re-sent.
    pub(crate) indeterminate: std::collections::BTreeSet<u64>,
    /// The first definite refusal (a 4xx) anywhere (#2609): the same command
    /// would be refused on every partition, so the fan-out stops.
    pub(crate) rejected: Option<(u16, String)>,
    /// The indeterminate partitions whose outcome is still to come.
    pub(crate) late: Vec<(u64, LateApply)>,
}

impl SignalFanout {
    /// The partitions of `all` still owed the broadcast.
    pub(crate) fn owed(&self, all: &[u64]) -> Vec<u64> {
        all.iter()
            .copied()
            .filter(|p| signal_partition_owed(*p, &self.completed, &self.indeterminate))
            .collect()
    }

    /// Folds in one local apply.
    pub(crate) fn absorb_local(&mut self, out: KeyedApply) {
        if self.signal_key.is_none() {
            self.signal_key = signal_key_of(&out.events);
        }
        self.accepted |= !out.applied.is_empty();
        self.completed.extend(out.applied);
        self.indeterminate.extend(out.failed);
        self.late.extend(out.late);
        if self.rejected.is_none() {
            self.rejected = out.rejected;
        }
    }

    /// Settles indeterminate partition `p` with its late outcome (#4575).
    pub(crate) fn absorb_late(&mut self, p: u64, outcome: RoutedApply) {
        match outcome {
            RoutedApply::Applied(events) => {
                self.indeterminate.remove(&p);
                self.absorb_local(KeyedApply {
                    events,
                    applied: vec![p],
                    ..Default::default()
                });
            }
            // It never committed, and never will: owed again.
            RoutedApply::NotHere => {
                self.indeterminate.remove(&p);
            }
            RoutedApply::Failed(status, message) if is_definite_rejection(status) => {
                self.indeterminate.remove(&p);
                self.rejected.get_or_insert((status, message));
            }
            // Unknown for good: it may have committed, so it stays unsent.
            RoutedApply::Failed(status, message) => {
                tracing::warn!("signal broadcast on partition {p} failed ({status}): {message}");
            }
            RoutedApply::Unobserved(_, late) => self.late.push((p, late)),
        }
    }
}
