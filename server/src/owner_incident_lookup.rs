//! Finds the job parked by a `JobNoRetries` incident, asking the partition's
//! static owner when this node does not project the incident (#4661).

use nanobpmn_engine_core::IncidentKind;

use crate::{ResolveIncidentOutcome, ServerImpl, engine_forbidden, models};

impl ServerImpl {
    /// The job parked by a `JobNoRetries` incident, or `None` for any other
    /// incident (or one not found). Only the static owner projects a partition
    /// (#4661), so when this node does not have the incident it is read from the
    /// owner through the by-key read routing (`read_route` + `forward_get`).
    ///
    /// A failed owner lookup (anything but 200 or 404) is an `Err` carrying the
    /// outcome to surface: `Unavailable` for a 503, `Forbidden` for a denial,
    /// `Internal` otherwise, never a silent `None`.
    pub(crate) async fn parked_job_of_incident(
        &self,
        incident_key: u64,
    ) -> Result<Option<u64>, ResolveIncidentOutcome> {
        if let Some(i) = self.store.incident(incident_key) {
            return Ok(i
                .job_key
                .filter(|_| matches!(i.kind, IncidentKind::JobNoRetries)));
        }
        let Some(node) = self.read_route(incident_key) else {
            return Ok(None);
        };
        let (status, body) = self
            .forward_get(node, crate::falcon::ReadKind::Incident, incident_key)
            .await;
        Self::classify_owner_incident_lookup(status, body.as_ref())
    }

    /// Classify an owner's by-key incident read (#4661): 200 → the parked job
    /// (if any), 404 → genuinely absent, any other status → an outcome to
    /// propagate instead of the engine's refusal.
    pub(crate) fn classify_owner_incident_lookup(
        status: u16,
        body: Option<&serde_json::Value>,
    ) -> Result<Option<u64>, ResolveIncidentOutcome> {
        use ResolveIncidentOutcome as Out;
        let detail =
            || format!("incident lookup on the partition owner failed with status {status}");
        match (status, body) {
            (200, Some(body)) => Ok(Self::parked_job_from_incident_body(body)),
            (404, _) => Ok(None),
            (503, _) => Err(Out::Unavailable(detail())),
            (s, _) if engine_forbidden::is_forbidden_status(s) => Err(Out::Forbidden(detail())),
            _ => Err(Out::Internal(detail())),
        }
    }

    /// The parked job key of a peer's incident body (an `IncidentResult`, as
    /// projected by `incident_result`), when the incident is a job exhaustion.
    fn parked_job_from_incident_body(body: &serde_json::Value) -> Option<u64> {
        let expected = serde_json::to_value(models::IncidentErrorTypeEnum::JobNoRetries).ok()?;
        if body.get("errorType")? != &expected {
            return None;
        }
        body.get("jobKey")?.as_str()?.parse().ok()
    }
}
