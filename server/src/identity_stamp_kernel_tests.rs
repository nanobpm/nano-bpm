use super::identity_stamp_kernel;

#[test]
fn stamping_is_one_way_once_latched() {
    assert_eq!(
        identity_stamp_kernel(true, Some(false), true, false),
        Ok(true)
    );
    assert_eq!(identity_stamp_kernel(true, None, false, false), Ok(true));
    assert_eq!(
        identity_stamp_kernel(false, Some(false), true, false),
        Ok(false)
    );
    // Latched (or unknown) and a peer unreachable: refuse, never revision 0.
    assert_eq!(
        identity_stamp_kernel(false, Some(true), true, false).map_err(|e| e.0),
        Err(503)
    );
    assert_eq!(
        identity_stamp_kernel(false, None, true, false).map_err(|e| e.0),
        Err(503)
    );
}

/// #2805 mixed-version: a delete is refused 503 while any peer lacks
/// identity-revision-v1, and the sync is never sent to a legacy peer,
/// so a delayed unguarded sync cannot resurrect it. Non-removals still
/// proceed unstamped; once every peer supports revisions, deletes stamp.
#[test]
fn mixed_version_delete_and_sync_fail_closed() {
    assert_eq!(
        identity_stamp_kernel(false, Some(false), true, true).map_err(|e| e.0),
        Err(503)
    );
    assert_eq!(
        identity_stamp_kernel(false, Some(false), true, false),
        Ok(false)
    );
    assert_eq!(
        identity_stamp_kernel(true, Some(false), true, true),
        Ok(true)
    );
    assert!(!super::identity_sync_peer_allowed(true, false));
    assert!(!super::identity_sync_peer_allowed(false, true));
    assert!(!super::identity_sync_peer_allowed(false, false));
    assert!(super::identity_sync_peer_allowed(true, true));
}

/// #2805: without Raft the peer startup seed carries no identity record
/// (delivery is left to the guarded pump); under Raft it keeps them.
#[test]
fn peer_seed_excludes_identity_without_raft() {
    let state = nanobpmn_engine_core::State {
        staged_identity_ever_used: true,
        ..Default::default()
    };
    let identity = super::identity_sync_events(&state);
    assert!(!identity.is_empty(), "test needs identity records");
    let is_identity = |e: &super::Event| matches!(e, super::Event::IdentityChanged { .. });
    let without = super::peer_seed_events(&state, false);
    assert!(!without.iter().any(is_identity));
    assert_eq!(
        without.len() + identity.len(),
        super::deployment_replication_events_from_state(&state).len()
    );
    assert!(
        super::peer_seed_events(&state, true)
            .iter()
            .any(is_identity)
    );
}

#[test]
fn removals_are_classified() {
    use nanobpmn_engine_core::identity::IdentityCommand as C;
    let user = || "u".to_string();
    assert!(super::identity_command_removes(&C::DeleteUser {
        username: user()
    }));
    assert!(!super::identity_command_removes(&C::UpdateUser {
        username: user(),
        name: None,
        email: None,
        password_hash: None,
    }));
}

/// #2803 review: an unset latch read by a new partition-0 leader before
/// its read barrier (a committed stamped entry possibly unapplied) is
/// unknown, so it refuses rather than permitting an unstamped change.
#[test]
fn unset_latch_without_read_barrier_fails_closed() {
    assert_eq!(
        identity_stamp_kernel(false, Some(false), false, false).map_err(|e| e.0),
        Err(503)
    );
}
