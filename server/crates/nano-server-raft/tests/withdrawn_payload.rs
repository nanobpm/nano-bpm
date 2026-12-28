//! #4043: a client command withdrawn at its queue deadline must be freed by the
//! time its caller gets the `Overloaded` answer, wherever the propose batcher
//! holds it, because the caller then releases the command's byte accounting. A
//! copy kept across a stalled batch gate would be memory nobody accounts for.
//!
//! The live heap is measured process-wide, so this file holds ONE test. MSVC
//! builds have no jemalloc statistics to measure it with.

#![cfg(not(target_env = "msvc"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::BTreeMap;
use std::time::Duration;

use nano_server_raft::raft::{ProposeError, RaftPartition};
use nano_server_runtime::command_admission::DEFAULT_MAX_QUEUE_WAIT;
use nano_server_runtime::deepthi::DeepthiHandle;
use nano_server_storage::journal::Journal;
use nanobpmn_engine_core::{Command, Value};

/// Bytes the process has allocated and not freed.
fn live() -> i64 {
    nano_server_storage::memory::stats()
        .expect("jemalloc statistics")
        .allocated as i64
}

/// Far above the test's background allocations, below the command limit.
const PAYLOAD: usize = 4 * 1024 * 1024;

#[tokio::test]
async fn a_command_withdrawn_behind_a_stalled_gate_is_freed_with_its_answer() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
        .await
        .expect("bootstrap single-voter raft");
    // The batcher is idle, so it takes the command off its lane at once and
    // then stalls in the batch's first gate, which reads the engine.
    let (release, stalled) = std::sync::mpsc::channel::<()>();
    engine.spawn_job(move |_| {
        let _ = stalled.recv();
    });

    let before = live();
    let create = Command::CreateInstance {
        process_id: "missing".into(),
        variables: BTreeMap::from([("v".to_string(), Value::Str("x".repeat(PAYLOAD)))]),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: None,
        version: None,
    };
    let answer = tokio::time::timeout(
        DEFAULT_MAX_QUEUE_WAIT * 3,
        nano_server_storage::caller_scope::ingress(None, async {
            let proposed = part.propose_result(create, 1);
            tokio::pin!(proposed);
            tokio::select! {
                early = &mut proposed => panic!("answered before the deadline: {early:?}"),
                () = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
            let held = live() - before;
            assert!(held >= PAYLOAD as i64, "the queued command is live: {held}");
            proposed.await
        }),
    )
    .await
    .expect("answered while the gate is still stalled");
    let left = live() - before;
    assert!(
        matches!(answer, Err(ProposeError::Overloaded)),
        "{answer:?}"
    );
    assert!(
        left < PAYLOAD as i64 / 2,
        "{left} bytes are still held for a withdrawn {PAYLOAD}-byte command"
    );
    release.send(()).expect("release the engine");
}
