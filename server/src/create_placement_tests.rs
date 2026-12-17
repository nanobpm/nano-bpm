use super::CreatePlacement;

#[test]
fn version_pinned_create_never_forwards() {
    assert!(!CreatePlacement::Cluster.pinned_to(Some(1)).may_forward());
    assert!(!CreatePlacement::Local.pinned_to(Some(2)).may_forward());
    assert!(CreatePlacement::Cluster.pinned_to(None).may_forward());
    assert!(!CreatePlacement::Local.pinned_to(None).may_forward());
}
