use tracing_test::traced_test;

/// Configured peer credentials never reach the captured log line.
#[traced_test]
#[test]
fn loopback_warning_redacts_peer_credentials() {
    let addr: std::net::SocketAddr = "127.0.0.1:9080".parse().unwrap();
    let peers = ["http://alice:hunter2@10.0.0.2:8080/?token=s3cr3t"];
    let msg = super::loopback_peers_warning(addr, &peers);
    tracing::warn!("{msg}");
    assert!(logs_contain("10.0.0.2:8080"));
    assert!(!logs_contain("hunter2"));
    assert!(!logs_contain("alice"));
    assert!(!logs_contain("s3cr3t"));
}
