//! Rotatable cluster secret (epic #2533, phase 5b), against the real binary.
//!
//! `[cluster.secret] file` holds `current` (presented and accepted) and an
//! optional `next` (also accepted). It is hot-reloaded, so an operator rotates
//! the secret without restarting a node:
//!
//! * during a rotation both listed secrets open `/cluster`;
//! * a rewrite dropping the old secret revokes it within the reload period;
//! * the file wins over `NANOBPMN_CLUSTER_SECRET`;
//! * a malformed file refuses startup without echoing its contents.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

use common::server_command;

const OLD: &str = "rotation-old-cluster-secret";
const NEW: &str = "rotation-new-cluster-secret";

struct Gateway {
    child: Child,
}

impl Drop for Gateway {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            let _ = std::process::Command::new("kill")
                .args(["-KILL", &format!("-{}", self.child.id())])
                .status();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn reserve_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn command(data: &std::path::Path, config: &std::path::Path, port: u16) -> std::process::Command {
    let nodes = format!(
        "http://127.0.0.1:{port},http://127.0.0.1:{}",
        reserve_port()
    );
    let mut cmd = server_command();
    cmd.stdout(Stdio::null())
        .env("NANOBPMN_DATA_DIR", data)
        .env("PORT", port.to_string())
        .env("NANOBPMN_NODES", nodes)
        .env("NANOBPMN_NODE_ID", "0")
        .env("NANOBPM_CONFIG", config)
        .env("NANOBPMN_CLUSTER_SECRET", "env-cluster-secret-ignored")
        .env_remove("NANOBPM_API_TOKEN")
        .env_remove("NANOBPMN_INTERNAL_ADDR")
        .env_remove("NANOBPMN_CLUSTER_TLS_CERT")
        .env_remove("NANOBPMN_CLUSTER_TLS_KEY")
        .env_remove("NANOBPMN_CLUSTER_TLS_CA");
    cmd
}

fn status_of(port: u16, request: &str) -> Option<u16> {
    let bound = Duration::from_secs(10);
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let mut stream = TcpStream::connect_timeout(&addr, bound).ok()?;
    stream.set_read_timeout(Some(bound)).unwrap();
    stream.set_write_timeout(Some(bound)).unwrap();
    stream.write_all(request.as_bytes()).ok()?;
    let mut buf = [0u8; 64];
    let n = stream.read(&mut buf).ok()?;
    String::from_utf8_lossy(&buf[..n])
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
}

fn wait_ready(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    let probe = "GET /v2/topology HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    while Instant::now() < deadline {
        if status_of(port, probe) == Some(200) {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("gateway on port {port} never became ready");
}

/// Whether `/cluster` admits a peer presenting `secret`: a full join (with this
/// build's version + features headers) must complete the upgrade (101); a
/// rejected secret must be 401. Any other status fails the test, so a valid
/// secret that is turned away by the join check cannot count as admission.
fn admitted(port: u16, secret: &str) -> bool {
    use nano_falcon_protocol::cluster_join as cj;
    let status = status_of(
        port,
        &format!(
            "GET /cluster HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n\
             Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             {}: {}\r\n{}: {}\r\n\
             x-nano-cluster-secret: {secret}\r\n\r\n",
            cj::CLUSTER_VERSION_HEADER,
            cj::local_version_header(),
            cj::CLUSTER_FEATURES_HEADER,
            cj::local_features_header(),
        ),
    )
    .expect("request /cluster");
    match status {
        101 => true,
        401 => false,
        other => panic!("unexpected /cluster status {other} for a peer join"),
    }
}

fn write_config(dir: &std::path::Path, secret_file: &std::path::Path) -> std::path::PathBuf {
    let config = dir.join("nanobpm.toml");
    std::fs::write(
        &config,
        format!(
            "[cluster.secret]\nfile = {:?}\n",
            secret_file.display().to_string()
        ),
    )
    .unwrap();
    config
}

#[test]
fn two_secrets_are_valid_during_rotation_and_the_old_one_is_revoked_without_restart() {
    let dir = tempfile::tempdir().unwrap();
    let secret_file = dir.path().join("cluster-secret.toml");
    std::fs::write(
        &secret_file,
        format!("current = \"{OLD}\"\nnext = \"{NEW}\"\n"),
    )
    .unwrap();
    let config = write_config(dir.path(), &secret_file);
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let port = reserve_port();
    let child = command(&data, &config, port).spawn().expect("spawn server");
    let _gw = Gateway { child };
    wait_ready(port);

    assert!(admitted(port, OLD), "current secret");
    assert!(admitted(port, NEW), "next secret");
    assert!(!admitted(port, "wrong"), "unlisted secret");
    assert!(
        !admitted(port, "env-cluster-secret-ignored"),
        "the file wins over NANOBPMN_CLUSTER_SECRET"
    );

    // Finish the rotation: only the new secret remains. Picked up live.
    std::fs::write(&secret_file, format!("current = \"{NEW}\"\n")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while admitted(port, OLD) {
        assert!(Instant::now() < deadline, "old secret never revoked");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(admitted(port, NEW));
}

#[test]
fn malformed_secret_file_refuses_startup_without_echoing_it() {
    let dir = tempfile::tempdir().unwrap();
    let secret_file = dir.path().join("cluster-secret.toml");
    std::fs::write(&secret_file, "current = unquoted-top-secret-value\n").unwrap();
    let config = write_config(dir.path(), &secret_file);
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    // Bounded: if the server wrongly starts instead of refusing, `output()`
    // would block forever; poll for exit and kill it at the deadline instead.
    let child = command(&data, &config, reserve_port())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn server");
    let mut gw = Gateway { child };
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = gw.child.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "server did not refuse a malformed secret file"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(!status.success());
    let mut stdout = String::new();
    let mut stderr = String::new();
    if let Some(mut out) = gw.child.stdout.take() {
        std::io::Read::read_to_string(&mut out, &mut stdout).unwrap();
    }
    if let Some(mut err) = gw.child.stderr.take() {
        std::io::Read::read_to_string(&mut err, &mut stderr).unwrap();
    }
    let all = format!("{}{}", stdout, stderr);
    assert!(!all.contains("unquoted-top-secret-value"), "{all}");
    assert!(all.contains("cluster-secret.toml"), "{all}");
}
