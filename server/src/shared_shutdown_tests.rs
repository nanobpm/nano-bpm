use super::shutdown_wait;

/// One shutdown notification must release every listener waiting on it
/// (the gateway and its loopback companion), so `main` can await both.
#[tokio::test]
async fn one_shutdown_notification_releases_every_waiter() {
    let (tx, rx) = tokio::sync::watch::channel(false);
    let a = tokio::spawn(shutdown_wait(rx.clone()));
    let b = tokio::spawn(shutdown_wait(rx));
    tokio::task::yield_now().await;
    assert!(
        !a.is_finished() && !b.is_finished(),
        "must wait for the signal"
    );
    tx.send(true).expect("receivers alive");
    let both = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        a.await.expect("a");
        b.await.expect("b");
    });
    assert!(both.await.is_ok(), "both halves drain on one notification");
}

/// A dropped sender (the plaintext server panicked/returned) still
/// releases the TLS half instead of wedging shutdown forever.
#[tokio::test]
async fn dropped_sender_releases_waiter() {
    let (tx, rx) = tokio::sync::watch::channel(false);
    drop(tx);
    tokio::time::timeout(std::time::Duration::from_secs(5), shutdown_wait(rx))
        .await
        .expect("released");
}
