//! #4891: a Raft core task that panics must fail the test, even a test that
//! never uses that partition again. The test runs itself in a child process,
//! because the failure is an abort.

use super::*;

const CHILD: &str = "NANO_TEST_CORE_PANIC_CHILD";
const NAME: &str = "raft::tests::core_panic::a_core_panic_fails_a_test_that_does_not_notice_it";

#[tokio::test]
async fn a_core_panic_fails_a_test_that_does_not_notice_it() {
    if std::env::var_os(CHILD).is_some() {
        let part = RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            Arc::new(crate::raft_net::LocalCluster::default()),
            None,
        )
        .await
        .expect("boot member");
        // Runs in the core task. The error is ignored, like in the test that
        // hid the panic.
        let _ = part
            .raft
            .with_raft_state(|_| panic!("deliberate core panic"))
            .await;
        return;
    }

    let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([NAME, "--exact"])
        .env(CHILD, "1")
        .output()
        .expect("run the child");
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert!(!child.status.success(), "the child passed: {stderr}");
    assert!(
        stderr.contains("the RaftCore task panicked: deliberate core panic"),
        "{stderr}"
    );
}
