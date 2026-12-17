//! The owner's `deleteHistory` cleanup disposition of a forwarded resource
//! deletion (#3476).
//!
//! Whether a `deleteHistory` deletion of a process definition defers its
//! history cleanup (drained, scheduled once every partition finalized the
//! drain) or runs it as an immediate batch is decided by the deploy-partition
//! owner, whose partition-0 state holds the deferral. A gateway must not
//! guess it: a lagging partition-0 replica can answer "not deferred" before
//! applying the deferral, and a capability prediction stays true after the
//! cleanup finished. So the owner returns the disposition with the deletion
//! result.
//!
//! Wire compatibility (rolling upgrade, ADR 0066): a gateway asks for the
//! disposition with the additive `historyDisposition` flag on the
//! `DeleteResource` forward frame. An older owner ignores the flag and
//! answers the bare `DeletedResourceKind`; an upgraded owner answers the
//! bare kind unless asked, so an older gateway still decodes its reply.
//! [`decode_forwarded_deletion`] accepts both shapes and reports `None` for
//! the disposition of an older owner, the one case the gateway falls back to
//! its local view.

use nanobpmn_engine_core::DeletedResourceKind;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// What the owner did with a deletion's history cleanup.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ResourceDeletionOutcome {
    /// The authoritative classification of the deleted resource.
    pub(crate) kind: DeletedResourceKind,
    /// `true` when the owner's partition 0 holds a pending deferred history
    /// cleanup of the resource: no batch may be minted now.
    pub(crate) history_cleanup_deferred: bool,
}

/// The owner's 200 reply body: the outcome when the gateway asked for the
/// disposition, else the legacy bare kind.
pub(crate) fn encode_forwarded_deletion(
    outcome: ResourceDeletionOutcome,
    history_disposition: bool,
) -> Option<Value> {
    if history_disposition {
        serde_json::to_value(outcome).ok()
    } else {
        serde_json::to_value(outcome.kind).ok()
    }
}

/// Decodes an owner's 200 reply body: the kind, and the owner's disposition
/// (`None` from an older owner that answered the bare kind).
pub(crate) fn decode_forwarded_deletion(
    body: Value,
) -> Result<(DeletedResourceKind, Option<bool>), serde_json::Error> {
    if body.is_object() {
        let outcome: ResourceDeletionOutcome = serde_json::from_value(body)?;
        return Ok((outcome.kind, Some(outcome.history_cleanup_deferred)));
    }
    Ok((serde_json::from_value(body)?, None))
}

/// The gateway's decision whether a `deleteHistory` deletion of a process
/// definition defers its history cleanup (no batch now). The owner's
/// disposition always wins; only an older owner's reply (`owner == None`)
/// falls back to this node's view: its partition-0 replica's state
/// (`replica`, `None` when it does not replicate partition 0), else the
/// drain stamp it `predicted`.
pub(crate) fn history_cleanup_deferred(
    owner: Option<bool>,
    replica: Option<bool>,
    predicted: bool,
) -> bool {
    match owner {
        Some(deferred) => deferred,
        None => replica.unwrap_or(predicted),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KINDS: [DeletedResourceKind; 2] = [
        DeletedResourceKind::Process,
        DeletedResourceKind::DecisionRequirements,
    ];

    /// Every (asked, kind, deferred) round-trips, and an unasked reply is
    /// exactly the legacy bare kind an older gateway decodes.
    #[test]
    fn round_trips_both_shapes() {
        for kind in KINDS {
            for deferred in [false, true] {
                let outcome = ResourceDeletionOutcome {
                    kind,
                    history_cleanup_deferred: deferred,
                };
                let asked = encode_forwarded_deletion(outcome, true).unwrap();
                assert_eq!(
                    decode_forwarded_deletion(asked).unwrap(),
                    (kind, Some(deferred))
                );
                let legacy = encode_forwarded_deletion(outcome, false).unwrap();
                // An older gateway decodes the bare kind.
                let old: DeletedResourceKind = serde_json::from_value(legacy.clone()).unwrap();
                assert_eq!(old, kind);
                assert_eq!(decode_forwarded_deletion(legacy).unwrap(), (kind, None));
            }
        }
    }

    /// The exact wire shape of the disposition reply.
    #[test]
    fn disposition_wire_shape() {
        let body = encode_forwarded_deletion(
            ResourceDeletionOutcome {
                kind: DeletedResourceKind::Process,
                history_cleanup_deferred: true,
            },
            true,
        )
        .unwrap();
        assert_eq!(
            body,
            serde_json::json!({"kind": "Process", "historyCleanupDeferred": true})
        );
        assert!(decode_forwarded_deletion(serde_json::json!({"kind": "Process"})).is_err());
    }

    /// #3476: the owner's disposition overrides every local view.
    #[test]
    fn owner_disposition_is_authoritative() {
        // A lagging partition-0 replica has not applied the deferral yet
        // ("not deferred"), but the owner deferred: no batch during the drain.
        assert!(history_cleanup_deferred(Some(true), Some(false), false));
        assert!(history_cleanup_deferred(Some(true), Some(false), true));
        // A non-replica gateway still predicts a stamp after the cleanup
        // finished; the owner says it is not deferred: the batch runs.
        assert!(!history_cleanup_deferred(Some(false), None, true));
        // Exhaustively, a present owner disposition is the answer.
        for owner in [false, true] {
            for replica in [None, Some(false), Some(true)] {
                for predicted in [false, true] {
                    assert_eq!(
                        history_cleanup_deferred(Some(owner), replica, predicted),
                        owner
                    );
                }
            }
        }
        // An older owner (bare kind): the legacy local fallback.
        assert!(history_cleanup_deferred(None, Some(true), false));
        assert!(!history_cleanup_deferred(None, Some(false), true));
        assert!(history_cleanup_deferred(None, None, true));
        assert!(!history_cleanup_deferred(None, None, false));
    }
}
