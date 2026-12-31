use super::*;

/// #3740 review: a local replica read is bounded like the remote one: a
/// stalled actor (never answers) and a dead one (`None`) are both 503.
#[tokio::test(start_paused = true)]
async fn stalled_or_dead_local_read_is_503() {
    let bound = std::time::Duration::from_millis(50);
    let stalled = bounded_exporting_read::<u8, _>(
        0,
        bound,
        std::future::pending::<Option<Result<u8, (u16, String)>>>(),
    )
    .await
    .expect_err("a stalled actor must not hang the read");
    assert_eq!(stalled.0, 503);
    let dead = bounded_exporting_read::<u8, _>(0, bound, async { None })
        .await
        .expect_err("dead actor");
    assert_eq!(dead.0, 503);
    let ok = bounded_exporting_read(0, bound, async { Some(Ok(7u8)) }).await;
    assert_eq!(ok, Ok(7));
}
