use super::*;

/// #2828 review: only the first accepting target runs as the caller;
/// every later target continues an accepted publication, so it runs
/// unattributed and is never re-authorized (a policy flip between the
/// two applies cannot refuse a half-delivered publication). A target
/// that is not here or rejects does not count as acceptance.
/// #2828 review: the split publish (hash-partition pre-flight, then a
/// fresh partition-0 apply, then peer sends) carries acceptance across
/// calls through this one helper: before acceptance it runs as the
/// caller, after it unattributed.
#[tokio::test]
async fn continuation_runs_as_caller_until_accepted() {
    let caller = nanobpmn_engine_core::CallerClaims {
        authorized_username: Some("alice".into()),
        ..Default::default()
    };
    let who = || async {
        nano_server_storage::caller_scope::current().and_then(|c| c.authorized_username)
    };
    let (before, after) = nano_server_storage::caller_scope::scope(Some(caller), async {
        (
            continue_if_accepted(false, who()).await,
            continue_if_accepted(true, who()).await,
        )
    })
    .await;
    assert_eq!(before.as_deref(), Some("alice"));
    assert_eq!(after, None);
}

#[tokio::test]
async fn later_targets_continue_unattributed_after_the_first_accepts() {
    let caller = nanobpmn_engine_core::CallerClaims {
        authorized_username: Some("alice".into()),
        ..Default::default()
    };
    let seen = std::sync::Mutex::new(Vec::new());
    let out = nano_server_storage::caller_scope::scope(
        Some(caller),
        apply_keyed_targets(
            vec![3, 1, 0, 2],
            Some(7),
            message_key_of,
            false,
            |target, _| {
                let seen = &seen;
                async move {
                    let who = nano_server_storage::caller_scope::current()
                        .and_then(|c| c.authorized_username);
                    seen.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push((target, who));
                    if target == 3 {
                        RoutedApply::NotHere
                    } else {
                        RoutedApply::Applied(Default::default())
                    }
                }
            },
        ),
    )
    .await;
    assert_eq!(out.applied, vec![1, 0, 2]);
    let alice = Some("alice".to_string());
    assert_eq!(
        seen.into_inner().unwrap_or_else(|e| e.into_inner()),
        vec![(3, alice.clone()), (1, alice), (0, None), (2, None)],
    );
}

/// #4575: a continuation forwarded to a remote leader stays one there. The
/// peer marks the frame `internalWork`, and only the authenticated cluster
/// channel honours the mark; a client claiming it on `/falcon` gets nothing,
/// and a peer's `internalOrigin` alone is not it (R9356).
#[test]
fn only_the_cluster_channel_honours_the_internal_work_mark() {
    use nano_falcon_protocol::{Channel, ClientFrame, encode_forwarded_work};
    let frame = ClientFrame::Heartbeat;
    let marked = encode_forwarded_work(&frame, None, false, true, true).expect("encodes");
    let plain = encode_forwarded_work(&frame, None, false, true, false).expect("encodes");
    assert!(crate::falcon::frame_is_internal_work(
        Channel::Cluster,
        &marked,
        &frame
    ));
    assert!(!crate::falcon::frame_is_internal_work(
        Channel::Client,
        &marked,
        &frame
    ));
    assert!(!crate::falcon::frame_is_internal_work(
        Channel::Cluster,
        &plain,
        &frame
    ));
}

/// A Raft frame never carries the internal-work mark, so the receiver never
/// probes its text: even a Raft frame whose text says `"internalWork":true`
/// on `/cluster` is not internal work, and the probe is not called.
#[test]
fn a_raft_frame_is_never_internal_work_and_is_never_probed() {
    use nano_falcon_protocol::{Channel, ClientFrame};
    let frame = ClientFrame::Raft {
        corr: 1,
        partition: 0,
        rpc: String::new(),
        zip: false,
    };
    let text = r#"{"type":"raft","corr":1,"partition":0,"rpc":"","internalWork":true}"#;
    assert!(!crate::falcon::frame_is_internal_work(
        Channel::Cluster,
        text,
        &frame
    ));
    let mut probed = false;
    assert!(!crate::falcon::frame_is_internal_work_with(
        Channel::Cluster,
        text,
        &frame,
        |_| {
            probed = true;
            true
        }
    ));
    assert!(
        !probed,
        "a Raft frame must not be re-parsed for internalWork"
    );
}
