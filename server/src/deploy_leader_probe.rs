//! Bounded leader discovery for deploy-partition forwarding (#2245).
//!
//! A gateway outside partition 0's replica set hosts no Raft member of it, so
//! it cannot read the current leader and falls back to partition 0's static
//! owner. After a failover that node is a follower: it answers 503 and never
//! re-forwards (the no-forwarding-loop contract, #2179). The gateway instead
//! probes partition 0's replicas itself, at most once each, preferred node
//! first, and stops at the first answer that is not a "not here" 503.
//!
//! Pure kernels (no `Server`, no I/O): the collector in `main.rs` gathers the
//! replica set and drives the forwards.

/// The ordered nodes to try: `preferred` first, then the remaining `replicas`
/// in their order, each at most once. Bounded by `replicas.len() + 1`.
pub(crate) fn probe_order(preferred: u32, replicas: &[u32]) -> Vec<u32> {
    let mut out: Vec<u32> = Vec::with_capacity(replicas.len().saturating_add(1));
    out.push(preferred);
    let mut i = 0;
    while i < replicas.len() {
        let node = replicas[i];
        if !out.contains(&node) {
            out.push(node);
        }
        i += 1;
    }
    out
}

/// Whether a forward's failure status means "this target cannot take it now —
/// try the next replica": 503 (not the leader, unreachable, or shed). Any
/// other outcome (success, a 4xx rejection, a 5xx fault) is final.
pub(crate) fn try_next_replica(status: u16) -> bool {
    status == 503
}

/// Prefix of the 503 detail a non-leader replica answers. Shared with the
/// handlers in `main.rs` so the probe can tell "not here" from a more
/// informative 503 (shed, unreachable).
pub(crate) const NOT_OWNER_DETAIL_PREFIX: &str = "this node does not own the deploy partition";

/// The 503 detail a Raft follower answers when it cannot reach partition
/// `p`'s leader. Single source of truth for the handlers and for
/// [`is_not_here`].
pub(crate) fn leader_unavailable_detail(p: impl std::fmt::Display) -> String {
    format!("partition {p} {LEADER_UNAVAILABLE_SUFFIX}")
}

const LEADER_UNAVAILABLE_SUFFIX: &str = "leader unavailable; retry";

/// Whether a 503 detail is a plain "not here" redirect from a non-leader
/// (static-owner redirect or Raft follower) rather than an informative
/// reason such as the leader shedding load.
pub(crate) fn is_not_here(detail: &str) -> bool {
    detail.starts_with(NOT_OWNER_DETAIL_PREFIX)
        || (detail.starts_with("partition ") && detail.ends_with(LEADER_UNAVAILABLE_SUFFIX))
}

/// Drives `forward` over `order`, one attempt per node, returning the first
/// final outcome (see [`try_next_replica`]) or a 503. The 503's detail is the
/// first one that is not a plain "not the owner" answer (e.g. the leader
/// shedding load), so a retryable reason is never masked by a later
/// follower's redirect; otherwise the last 503. An empty order
/// answers 503. The peer side never re-forwards, so the total number of hops
/// is bounded by `order.len()`.
pub(crate) async fn probe_forward<T, F, Fut>(
    order: &[u32],
    mut forward: F,
) -> Result<T, (u16, String)>
where
    F: FnMut(u32) -> Fut,
    Fut: std::future::Future<Output = Result<T, (u16, String)>>,
{
    let mut last = (503u16, "partition 0 has no reachable replica".to_string());
    let mut informative: Option<(u16, String)> = None;
    for &node in order {
        match forward(node).await {
            Err((status, detail)) if try_next_replica(status) => {
                if informative.is_none() && !is_not_here(&detail) {
                    informative = Some((status, detail));
                } else {
                    last = (status, detail);
                }
            }
            outcome => return outcome,
        }
    }
    Err(informative.unwrap_or(last))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// After failover the static owner (node 0) is a follower that answers 503
    /// without re-forwarding; the gateway reaches the new leader (node 1).
    #[tokio::test]
    async fn failover_reaches_the_new_leader_with_bounded_hops() {
        let order = probe_order(0, &[0, 1, 2]);
        let mut hops = Vec::new();
        let out = probe_forward(&order, |n| {
            hops.push(n);
            async move {
                if n == 1 {
                    Ok(n)
                } else {
                    Err((503, format!("node {n} not leader")))
                }
            }
        })
        .await;
        assert_eq!(out, Ok(1));
        assert_eq!(hops, vec![0, 1]);
    }

    #[tokio::test]
    async fn no_leader_answers_503_after_one_attempt_per_replica() {
        let order = probe_order(0, &[0, 1, 2]);
        let mut hops = 0;
        let out: Result<(), _> = probe_forward(&order, |n| {
            hops += 1;
            async move { Err((503, format!("node {n} not leader"))) }
        })
        .await;
        assert_eq!(out.map_err(|e| e.0), Err(503));
        assert_eq!(hops, 3);
    }

    #[tokio::test]
    async fn a_final_rejection_stops_the_probe() {
        let order = probe_order(0, &[0, 1, 2]);
        let mut hops = 0;
        let out: Result<(), _> = probe_forward(&order, |_| {
            hops += 1;
            async { Err((400, "invalid".to_string())) }
        })
        .await;
        assert_eq!(out, Err((400, "invalid".to_string())));
        assert_eq!(hops, 1);
    }

    /// The leader sheds (retryable overload) and a follower answers "not the
    /// owner": the client must see the shed reason, not the redirect.
    #[tokio::test]
    async fn a_shed_detail_is_not_masked_by_a_later_not_owner() {
        let order = probe_order(1, &[1, 2]);
        let out: Result<(), _> = probe_forward(&order, |n| async move {
            if n == 1 {
                Err((
                    503,
                    "Too many deployments are in flight; retry later".to_string(),
                ))
            } else {
                Err((
                    503,
                    format!("{NOT_OWNER_DETAIL_PREFIX}; the owner is node 1"),
                ))
            }
        })
        .await;
        assert_eq!(
            out,
            Err((
                503,
                "Too many deployments are in flight; retry later".to_string()
            ))
        );
    }

    #[test]
    fn preferred_first_then_replicas_once_each() {
        assert_eq!(probe_order(1, &[1, 2, 0]), vec![1, 2, 0]);
        assert_eq!(probe_order(2, &[0, 1, 2]), vec![2, 0, 1]);
        assert_eq!(probe_order(0, &[]), vec![0]);
        assert_eq!(probe_order(5, &[0, 0, 1]), vec![5, 0, 1]);
    }

    #[test]
    fn probe_is_bounded_by_the_replica_set() {
        for n in 0u32..8 {
            let replicas: Vec<u32> = (0..n).collect();
            for preferred in 0..=n {
                let order = probe_order(preferred, &replicas);
                assert!(order.len() <= replicas.len() + 1);
                let mut dedup = order.clone();
                dedup.sort_unstable();
                dedup.dedup();
                assert_eq!(dedup.len(), order.len(), "no node probed twice");
            }
        }
    }

    #[test]
    fn only_503_advances() {
        assert!(try_next_replica(503));
        for s in [200u16, 400, 404, 409, 500, 502] {
            assert!(!try_next_replica(s));
        }
    }

    /// A Raft follower's "leader unavailable" answer is a redirect too: it
    /// must not mask the leader's shed reason probed after it.
    #[tokio::test]
    async fn a_shed_detail_is_not_masked_by_a_follower_leader_unavailable() {
        let order = probe_order(2, &[1, 2]);
        let shed = "Too many deployments are in flight; retry later".to_string();
        let s2 = shed.clone();
        let out: Result<(), _> = probe_forward(&order, move |n| {
            let s2 = s2.clone();
            async move {
                if n == 1 {
                    Err((503, s2))
                } else {
                    Err((503, leader_unavailable_detail(0)))
                }
            }
        })
        .await;
        assert_eq!(out, Err((503, shed)));
    }

    #[test]
    fn not_here_classifies_both_redirect_shapes_only() {
        assert!(is_not_here(&format!(
            "{NOT_OWNER_DETAIL_PREFIX}; the owner is node 1"
        )));
        assert!(is_not_here(&leader_unavailable_detail(0)));
        assert!(!is_not_here(
            "Too many deployments are in flight; retry later"
        ));
        assert!(!is_not_here("peer node 2 unreachable"));
    }
}
