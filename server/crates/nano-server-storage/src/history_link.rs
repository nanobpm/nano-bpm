//! The history sink contract over HTTP (ADR 0075 section 4): the paths and
//! answers nano-exporter serves, and the client a partition's leader sends
//! with. The rules of the contract are in [`nanobpmn_read_model::sink`].

use std::time::Duration;

use nanobpmn_read_model::sink::{
    BackfillSubmission, PartitionState, Refusal, Submission, Writer,
};
use serde::{Deserialize, Serialize};

use crate::remote_sink::{EXPORTER_SECRET_HEADER, build_exporter_client, redact_endpoint};

pub const STATE_PATH: &str = "/history/state";
pub const RESERVE_PATH: &str = "/history/reserve";
pub const RECORDS_PATH: &str = "/history/records";
pub const BACKFILL_PATH: &str = "/history/backfill";

/// Longer than nano-exporter takes to give a request up.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(70);

/// Asks for a partition's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateRequest {
    pub partition: u64,
}

/// Makes `writer` the only sender of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReserveRequest {
    pub partition: u64,
    pub writer: Writer,
}

/// The HTTP status of a refusal. No refusal is a success, so a sender that
/// does not read the body still never takes one for an acknowledgement.
pub fn refusal_status(refusal: &Refusal) -> u16 {
    match refusal {
        Refusal::Fenced { .. } | Refusal::OutOfOrder { .. } => 409,
        Refusal::Rejected { .. } => 422,
        Refusal::Unavailable { .. } => 503,
    }
}

/// A target behind nano-exporter.
pub struct HistoryLink {
    client: reqwest::Client,
    endpoint: String,
    secret: Option<String>,
}

impl HistoryLink {
    /// `endpoint` is the base URL of nano-exporter.
    pub fn new(endpoint: &str, secret: Option<String>) -> reqwest::Result<Self> {
        Ok(Self {
            client: build_exporter_client()?,
            endpoint: endpoint.trim_end_matches('/').to_string(),
            secret,
        })
    }

    pub async fn state(&self, partition: u64) -> Result<PartitionState, Refusal> {
        self.post(STATE_PATH, &StateRequest { partition }).await
    }

    pub async fn reserve(&self, partition: u64, writer: Writer) -> Result<PartitionState, Refusal> {
        self.post(RESERVE_PATH, &ReserveRequest { partition, writer })
            .await
    }

    pub async fn submit(&self, batch: &Submission) -> Result<PartitionState, Refusal> {
        self.post(RECORDS_PATH, batch).await
    }

    pub async fn backfill(&self, page: &BackfillSubmission) -> Result<PartitionState, Refusal> {
        self.post(BACKFILL_PATH, page).await
    }

    async fn post(&self, path: &str, body: &impl Serialize) -> Result<PartitionState, Refusal> {
        let unavailable = |reason: String| Refusal::Unavailable { reason };
        let body = serde_json::to_vec(body).map_err(|e| unavailable(e.to_string()))?;
        let mut request = self
            .client
            .post(format!("{}{path}", self.endpoint))
            .timeout(REQUEST_TIMEOUT)
            .header("content-type", "application/json")
            .body(body);
        if let Some(secret) = &self.secret {
            request = request.header(EXPORTER_SECRET_HEADER, secret);
        }
        let response = request
            .send()
            .await
            .map_err(|e| unavailable(e.without_url().to_string()))?;
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|e| unavailable(e.without_url().to_string()))?;
        if status == reqwest::StatusCode::OK {
            return serde_json::from_slice(&bytes)
                .map_err(|e| unavailable(format!("its answer cannot be read: {e}")));
        }
        // Any other answer, e.g. a 401 or a proxy's 404, acknowledges nothing:
        // the stream stays where it is until the answer changes.
        Err(serde_json::from_slice(&bytes).unwrap_or_else(|_| {
            unavailable(format!(
                "{}{path} answered {status}",
                redact_endpoint(&self.endpoint)
            ))
        }))
    }
}
