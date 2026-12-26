//! The wire shape of a forwarded identity command's reply (#2702): the
//! partition-0 leader answers `ApplyIdentityCommand` with the committed
//! events, or a rejection whose engine class survives the hop, so a
//! non-leader gateway answers exactly what the leader would have.

use nanobpmn_engine_core::{Event, ProblemKind};
use serde_json::Value;

use crate::Refusal;

/// The `CommandResult` body of a refused identity command.
pub(crate) fn refusal_body((_, detail, kind): &Refusal) -> Value {
    let mut body = serde_json::json!({ "detail": detail });
    if let Some(kind) = kind {
        body["title"] = Value::from(kind.title());
    }
    body
}

/// Decodes the leader's reply. A final rejection (an engine class that is
/// not retryable) is `Ok(Err(refusal))`, which ends the probe; any other
/// failure is `Err` so the probe may try the next replica.
#[allow(clippy::type_complexity, reason = "the probe's nested outcome")]
pub(crate) fn decode_reply(
    status: u16,
    body: Option<Value>,
) -> Result<Result<std::sync::Arc<Vec<Event>>, Refusal>, (u16, String)> {
    if status == 200 {
        let body = body.ok_or((502u16, "owner returned no identity events".to_string()))?;
        return serde_json::from_value::<Vec<Event>>(body)
            .map(|events| Ok(std::sync::Arc::new(events)))
            .map_err(|e| (502, format!("malformed identity forward response: {e}")));
    }
    let body = body.unwrap_or(Value::Null);
    let detail = body
        .get("detail")
        .and_then(Value::as_str)
        .or_else(|| body.as_str())
        .unwrap_or("identity command rejected by owner")
        .to_string();
    let kind = body
        .get("title")
        .and_then(Value::as_str)
        .and_then(ProblemKind::from_title)
        .filter(|kind| kind.status() == status);
    match kind {
        Some(kind) if !kind.retryable() => Ok(Err((status, detail, Some(kind)))),
        _ => Err((status, detail)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every engine rejection class round-trips through the hop: final ones
    /// end the probe with their class, a retryable one stays retryable.
    #[test]
    fn rejection_classes_survive_the_forward() {
        for kind in ProblemKind::ALL {
            let refusal: Refusal = (kind.status(), "why".to_string(), Some(kind));
            let got = decode_reply(kind.status(), Some(refusal_body(&refusal)));
            if kind.retryable() {
                assert_eq!(got, Err((kind.status(), "why".to_string())), "{kind:?}");
            } else {
                assert_eq!(got, Ok(Err(refusal)), "{kind:?}");
            }
        }
    }

    /// A classless refusal (e.g. "not the leader") lets the probe move on;
    /// a forged class that disagrees with the status is ignored.
    #[test]
    fn classless_and_mismatched_refusals_are_retryable() {
        let classless = refusal_body(&(503, "not here".to_string(), None));
        assert_eq!(
            decode_reply(503, Some(classless)),
            Err((503, "not here".to_string()))
        );
        let forged = serde_json::json!({"detail": "x", "title": "NOT_FOUND"});
        assert_eq!(decode_reply(409, Some(forged)), Err((409, "x".to_string())));
        assert_eq!(
            decode_reply(500, Some(Value::String("plain".into()))),
            Err((500, "plain".to_string()))
        );
    }

    /// An owner-side unknown outcome (proposal timeout, non-durable write)
    /// ends the probe on that owner: retrying on another replica after a
    /// failover could apply the command again over an intervening change.
    /// A pre-submission refusal (classless 503) still moves on.
    #[tokio::test]
    async fn owner_timeout_is_not_retried_on_another_replica() {
        let mut hops = Vec::new();
        let out = crate::deploy_leader_probe::probe_forward(&[0, 1, 2], |n| {
            hops.push(n);
            async move {
                let status = if n == 0 {
                    503
                } else {
                    crate::IDENTITY_AMBIGUOUS_STATUS
                };
                let body = refusal_body(&(status, "proposal exceeded 5s".to_string(), None));
                decode_reply(status, Some(body))
            }
        })
        .await;
        assert_eq!(hops, vec![0, 1]);
        assert_eq!(
            out,
            Err((
                crate::IDENTITY_AMBIGUOUS_STATUS,
                "proposal exceeded 5s".to_string()
            ))
        );
    }

    #[test]
    fn committed_events_round_trip() {
        let events = vec![Event::IdentityChanged {
            revision: 0,
            record: nanobpmn_engine_core::identity::IdentityRecord::Initialized,
        }];
        let body = serde_json::to_value(&events).expect("encodes");
        assert_eq!(
            decode_reply(200, Some(body)),
            Ok(Ok(std::sync::Arc::new(events)))
        );
        assert!(decode_reply(200, None).is_err());
    }
}
