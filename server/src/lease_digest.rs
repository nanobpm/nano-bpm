//! The soft state behind lease recovery after a failover: the lease digests a
//! partition's followers keep, and the activations this node released, which a
//! digest must not bring back (#4902).

/// The latest lease digest received from a partition's leader: the leases it held,
/// each job's deadline by its key. Keyed, because releases and recovery look jobs
/// up one by one under a node-wide lock (#4902). Held in the soft lease table and consumed by a
/// newly-promoted leader to recover in-flight leases.
#[derive(Clone, Debug)]
pub(crate) struct ReceivedDigest {
    pub(crate) leases: std::collections::BTreeMap<u64, u64>,
    /// `(job_key, worker)` attribution for the leases (#963); empty from an
    /// older sender.
    pub(crate) workers: std::collections::HashMap<u64, String>,
    /// `(job_key, activated_at)` of the leases (#4902); empty from an older
    /// sender.
    pub(crate) activated_at: std::collections::HashMap<u64, u64>,
}

impl ReceivedDigest {
    /// The deadline of the lease `activation` holds on `job_key` in this digest.
    /// An older sender's digest does not tell activations apart, so it has none.
    pub(crate) fn lease_until(
        &self,
        job_key: u64,
        activation: &nanobpmn_engine_core::ActivationIdentity,
    ) -> Option<u64> {
        let same = activation.lease_token.is_none()
            && self.activated_at.get(&job_key) == Some(&activation.activated_at)
            && self
                .workers
                .get(&job_key)
                .is_none_or(|worker| *worker == activation.worker);
        if !same {
            return None;
        }
        self.leases.get(&job_key).copied()
    }
}

/// The activations of one partition this node released (#4902), each kept until
/// its lock would have ended. A digest of the former leader can still name one,
/// even a digest that arrives after the release, and must not bring it back.
#[derive(Debug, Default)]
pub(crate) struct ReleasedLeases(
    pub(crate) std::collections::HashMap<u64, Vec<(nanobpmn_engine_core::ActivationIdentity, u64)>>,
);

impl ReleasedLeases {
    /// Remembers the release of `activation` until `until`. Returns whether it is
    /// new.
    pub(crate) fn add(
        &mut self,
        job_key: u64,
        activation: &nanobpmn_engine_core::ActivationIdentity,
        until: u64,
    ) -> bool {
        let released = self.0.entry(job_key).or_default();
        if let Some((_, kept)) = released.iter_mut().find(|(a, _)| a == activation) {
            *kept = until.max(*kept);
            return false;
        }
        released.push((activation.clone(), until));
        true
    }

    /// The leases of `digest` that were not released. A released one is kept at
    /// least until the digest's deadline for it.
    pub(crate) fn unreleased(&mut self, digest: &ReceivedDigest) -> Vec<(u64, u64)> {
        let mut open = Vec::with_capacity(digest.leases.len());
        for (&job_key, &deadline) in &digest.leases {
            let released = self.0.get_mut(&job_key).and_then(|released| {
                released
                    .iter_mut()
                    .find(|(activation, _)| digest.lease_until(job_key, activation).is_some())
            });
            match released {
                Some((_, until)) => *until = deadline.max(*until),
                None => open.push((job_key, deadline)),
            }
        }
        open
    }

    /// Drops the releases no digest can undo any more.
    pub(crate) fn prune(&mut self, now: u64) {
        self.0.retain(|_, released| {
            released.retain(|(_, until)| *until > now);
            !released.is_empty()
        });
    }
}

/// Runs `recover(job_key, deadline, worker, activated_at)` for every lease of
/// `digest` that was not released. It must run in the partition's engine turn, as
/// a release does, so neither comes in between the other. No lock is held while
/// `recover` runs: it may page a cold instance in from storage, and `released` is
/// shared by all partitions of the node.
pub(crate) fn recover_digest_leases(
    released: &std::sync::Mutex<std::collections::HashMap<u64, ReleasedLeases>>,
    partition: u64,
    digest: &ReceivedDigest,
    mut recover: impl FnMut(u64, u64, Option<&str>, Option<u64>),
) {
    let open = match released
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_mut(&partition)
    {
        Some(released) => released.unreleased(digest),
        None => digest.leases.iter().map(|(k, d)| (*k, *d)).collect(),
    };
    for (job_key, deadline) in open {
        let worker = digest.workers.get(&job_key).map(String::as_str);
        let activated_at = digest.activated_at.get(&job_key).copied();
        recover(job_key, deadline, worker, activated_at);
    }
}
