//! A job activated for a worker together with the identity of its activation, and
//! how both travel between peers (#4902).

use super::{ActivatedJobWithIdentity, activated_job_result, decode_peer_vec, models};

/// A job activated for a worker, with the instant its leader granted the lock.
/// That instant identifies the activation (#4902). It is carried from the leader
/// and never derived from the job's deadline, which `UpdateJob` can move before
/// the job reaches the gateway.
#[derive(Debug, Clone)]
pub(crate) struct GrantedJob {
    pub(crate) job: models::ActivatedJobResult,
    /// `None` when the lock had already ended when the job was read, or from an
    /// older peer: there is no known activation to give up then.
    pub(crate) activated_at: Option<u64>,
}

impl GrantedJob {
    pub(crate) fn project(
        activated: ActivatedJobWithIdentity,
        fetch_variable: Option<&[String]>,
    ) -> Self {
        Self {
            activated_at: activated.job.activated_at,
            job: activated_job_result(activated, fetch_variable),
        }
    }

    /// The answer to a peer's `ActivateJobs`. `backlog` is this node's count of
    /// active instances, by which the gateway weights later activations.
    pub(crate) fn peer_body(jobs: &[Self], backlog: i64) -> serde_json::Value {
        let activated_at: std::collections::BTreeMap<&str, u64> = jobs
            .iter()
            .filter_map(|granted| Some((granted.job.job_key.0.as_str(), granted.activated_at?)))
            .collect();
        serde_json::json!({
            "jobs": jobs.iter().map(|granted| &granted.job).collect::<Vec<_>>(),
            "activatedAt": activated_at,
            "backlog": backlog,
        })
    }

    /// The jobs of a [`Self::peer_body`], or of a bare jobs array.
    pub(crate) fn from_peer_body(mut body: serde_json::Value) -> Vec<Self> {
        let activated_at = body.get_mut("activatedAt").map(serde_json::Value::take);
        let jobs = body.get_mut("jobs").map(serde_json::Value::take);
        decode_peer_vec::<models::ActivatedJobResult>(jobs.unwrap_or(body))
            .unwrap_or_default()
            .into_iter()
            .map(|job| Self {
                activated_at: activated_at
                    .as_ref()
                    .and_then(|by_key| by_key.get(&job.job_key.0)?.as_u64()),
                job,
            })
            .collect()
    }
}
