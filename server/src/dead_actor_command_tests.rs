//! #3850: the non-Raft by-key command funnel answers a retryable `503` when
//! the partition's engine actor is dead, instead of unwinding the request
//! task on the infallible `with`'s dead-actor `expect`.

use super::*;

async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..3000 {
        if ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for: {what}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_raft_command_on_a_dead_actor_returns_503() {
    let server = ServerImpl::default();
    assert!(!server.raft_replicated(), "this pins the non-Raft path");
    let handle = server.engine_handle_for(0).expect("partition 0 is local");
    handle.spawn_job(|_journal| panic!("boom: actor dies"));
    eventually("actor dies", || !handle.is_alive()).await;
    // A key that routes to partition 0 (the partition id lives in the high
    // bits; 1 is on partition 0).
    let key: Key = 1;
    for durable in [false, true] {
        let result = server
            .apply_partition_command_inner(
                key,
                Command::cancel_instance_including_suspended(key),
                None,
                durable,
            )
            .await;
        assert!(
            matches!(result, Err((503, _))),
            "durable={durable}: got {:?}",
            result.map(|_| ())
        );
    }
}
