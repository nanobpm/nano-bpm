use super::skip_routed_retry;

#[test]
fn routed_node_is_retried_unless_its_own_probe_deleted() {
    // Routed probe 404'd (a peer may have succeeded): retry it.
    assert!(!skip_routed_retry(false, true));
    // Routed probe deleted: skip only the routed node.
    assert!(skip_routed_retry(true, true));
    assert!(!skip_routed_retry(true, false));
    assert!(!skip_routed_retry(false, false));
}
