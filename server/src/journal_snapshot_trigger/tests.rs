use super::*;

#[test]
fn disabled_unless_explicitly_opted_in() {
    assert!(!enabled_by(None));
    for v in ["", "0", "false", "yes", "TRUE1"] {
        assert!(!enabled_by(Some(v)), "{v:?} must not enable");
    }
    assert!(enabled_by(Some("1")));
    assert!(enabled_by(Some("true")));
}

#[tokio::test]
async fn no_loop_is_unavailable() {
    assert_eq!(trigger_on(None).await, Trigger::Unavailable);
}

#[tokio::test]
async fn second_pending_request_is_refused_not_parked() {
    let (tx, mut rx) = mpsc::channel::<Reply>(1);
    let (first, _done) = oneshot::channel();
    tx.try_send(first).unwrap();
    assert_eq!(trigger_on(Some(&tx)).await, Trigger::Busy);
    let pending = rx.recv().await.unwrap();
    let t = tokio::spawn({
        let tx = tx.clone();
        async move { trigger_on(Some(&tx)).await }
    });
    let reply = rx.recv().await.unwrap();
    reply.send(vec![(0, 7)]).unwrap();
    assert_eq!(t.await.unwrap(), Trigger::Covered(vec![(0, 7)]));
    drop(pending);
    drop(rx);
    assert_eq!(trigger_on(Some(&tx)).await, Trigger::Unavailable);
}
