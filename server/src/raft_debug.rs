//! The `GET /debug/raft` diagnostic body.

use axum::body::Body;
use axum::response::Response;
use http::StatusCode;
use openraft::async_runtime::WatchReceiver as _;

/// Read-on-demand diagnostic dump of every hosted Raft partition's replication
/// indices, for root-causing load-induced commit stalls. Deliberately reads the
/// live openraft metrics watch (no sampler) so it's accurate even when the
/// engine actor is wedged. Compare across nodes to classify a stall:
///   - leader `last_log` flat            → propose/append stall (nothing enters the log)
///   - follower `last_log` lags leader's → replication stall (followers not appending)
///   - `applied` lags `last_log`         → state-machine/apply (engine-actor) stall
///
/// `lineage_epoch` is the promotion epoch at which the node ranks its copy, from
/// `epoch_of`; -1 until it knows whose lineage it holds.
#[allow(
    clippy::expect_used,
    reason = "infallible by construction: builds an http::Response from validated parts; the builder only errs on invalid header/status inputs, none of which occur here"
)]
pub(crate) fn raft_debug_body(
    reg: &crate::raft::RaftRegistry,
    epoch_of: impl Fn(u64) -> Option<u64>,
    held: &str,
) -> Response {
    use std::fmt::Write as _;
    let mut body = String::new();
    for part in reg.all() {
        let m = part.raft.metrics().borrow_watched().clone();
        let last_log = m.last_log_index.map(|i| i as i128).unwrap_or(-1);
        let applied = m.last_applied.map(|l| l.index as i128).unwrap_or(-1);
        let snapshot = m.snapshot.map(|l| l.index as i128).unwrap_or(-1);
        let purged = m.purged.map(|l| l.index as i128).unwrap_or(-1);
        let leader = part.current_leader().map(|n| n as i128).unwrap_or(-1);
        let _ = writeln!(
            body,
            "partition={} node={} state={:?} term={} leader={} last_log={} applied={} apply_lag={} snapshot={} purged={} lineage_epoch={}",
            part.partition_id,
            part.node_id,
            m.state,
            m.current_term,
            leader,
            last_log,
            applied,
            last_log - applied,
            snapshot,
            purged,
            epoch_of(part.partition_id).map_or(-1, i128::from),
        );
    }
    body.push_str(held);
    Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(body))
        .expect("raft debug response builds")
}
