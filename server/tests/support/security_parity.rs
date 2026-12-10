//! REST/Falcon security parity (epic #2533): the same credentials must get the
//! same authentication decision over REST and over the Falcon WebSocket
//! upgrade, because both go through the single gateway choke point.
//!
//! [`assert_rest_falcon_same_decision`] boots the real gateway binary, sends
//! the credentials (any `Authorization` value: Bearer token, Bearer JWT,
//! Basic) as a REST call and as a Falcon upgrade, and asserts both decisions
//! equal `expected`.

#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "shared integration-test support: not every harness uses every helper, and \
clippy.toml allow-unwrap-in-tests does not cover non-#[test] code under tests/"
)]

#[path = "../common/mod.rs"]
mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::Child;
use std::time::{Duration, Instant};

/// The gateway binary (nextest-archive aware).
pub use common::server_bin;
#[allow(unused_imports, reason = "used by some harnesses only")]
pub use common::server_command;

/// How the gateway under test is configured.
#[derive(Debug, Clone, Default)]
pub struct ServerCfg {
    /// Extra environment (e.g. `NANOBPM_API_TOKEN`). The security variables
    /// are cleared first, so only what is listed here applies.
    pub env: Vec<(String, String)>,
    /// A security config file (TOML), passed as `NANOBPM_CONFIG`.
    pub config_toml: Option<String>,
}

impl ServerCfg {
    pub fn with_token(token: &str) -> Self {
        Self {
            env: vec![("NANOBPM_API_TOKEN".into(), token.into())],
            config_toml: None,
        }
    }
}

/// The credentials a request presents.
#[derive(Debug, Clone, Default)]
pub struct RequestCredentials {
    /// The `Authorization` header value, if any.
    pub authorization: Option<String>,
    /// `true` = the request looks remote (it carries `X-Forwarded-For`, so the
    /// loopback provider abstains); `false` = a plain loopback request.
    pub remote: bool,
}

impl RequestCredentials {
    pub fn loopback() -> Self {
        Self::default()
    }

    pub fn remote(authorization: Option<&str>) -> Self {
        Self {
            authorization: authorization.map(str::to_string),
            remote: true,
        }
    }

    fn headers(&self) -> String {
        let mut h = String::new();
        if let Some(a) = &self.authorization {
            h.push_str(&format!("Authorization: {a}\r\n"));
        }
        if self.remote {
            h.push_str("X-Forwarded-For: 203.0.113.7\r\n");
        }
        h
    }
}

/// The expected gate decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expected {
    /// Admitted (REST answers non-401/403; Falcon upgrades with 101).
    Allow,
    /// Refused with 401.
    Unauthorized,
    /// Refused with 403.
    Forbidden,
}

fn classify(status: u16, allow_status: fn(u16) -> bool) -> Expected {
    match status {
        401 => Expected::Unauthorized,
        403 => Expected::Forbidden,
        s if allow_status(s) => Expected::Allow,
        s => panic!("unexpected status {s}"),
    }
}

/// A running gateway, killed on drop.
pub struct Gateway {
    child: Child,
    pub port: u16,
    stdout: Option<std::thread::JoinHandle<()>>,
    dir: PathBuf,
}

impl Gateway {
    pub fn boot(cfg: &ServerCfg) -> Self {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "nano-security-parity-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut command = common::server_command();
        for var in [
            "NANOBPM_API_TOKEN",
            "NANOBPM_CONFIG",
            "NANOBPMN_CLUSTER_SECRET",
            "NANOBPM_LISTEN",
        ] {
            command.env_remove(var);
        }
        command
            .env("NANOBPMN_JOURNAL", dir.join("journal"))
            .env("NANOBPMN_DATA_DIR", &dir)
            .env("PORT", "0");
        if let Some(toml) = &cfg.config_toml {
            let path = dir.join("security.toml");
            std::fs::write(&path, toml).unwrap();
            command.env("NANOBPM_CONFIG", path);
        }
        for (k, v) in &cfg.env {
            command.env(k, v);
        }
        let mut child = command.spawn().expect("spawn gateway");
        let stdout = child.stdout.take().expect("piped stdout");
        let (tx, rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if let Some(p) = line.trim().strip_prefix("LISTENING_PORT=")
                            && let Ok(p) = p.parse::<u16>()
                        {
                            let _ = tx.send(p);
                        }
                    }
                }
            }
        });
        // Own the child (and its kill-on-drop) before any wait that can
        // panic, so a gateway that never reports its port is still killed.
        let mut gw = Self {
            child,
            port: 0,
            stdout: Some(thread),
            dir,
        };
        gw.port = rx
            .recv_timeout(Duration::from_secs(30))
            .expect("gateway reported its port");
        gw.wait_ready();
        gw
    }

    fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if self
                .raw("GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .is_some()
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("gateway never became ready");
    }

    /// Sends a raw request; returns the status code.
    fn raw(&self, request: &str) -> Option<u16> {
        let mut s = TcpStream::connect(("127.0.0.1", self.port)).ok()?;
        s.set_read_timeout(Some(Duration::from_secs(10))).ok()?;
        s.write_all(request.as_bytes()).ok()?;
        let mut buf = [0u8; 64];
        let mut got = Vec::new();
        while !got.windows(2).any(|w| w == b"\r\n") {
            let n = s.read(&mut buf).ok()?;
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
        }
        let line = String::from_utf8_lossy(&got);
        line.split_whitespace().nth(1)?.parse().ok()
    }

    /// Sends `method path` with `creds` and an optional JSON body; returns the
    /// status code and the whole raw response (headers and body).
    pub fn request(
        &self,
        method: &str,
        path: &str,
        creds: &RequestCredentials,
        body: Option<&str>,
    ) -> (u16, String) {
        let body = body.unwrap_or("");
        let req = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{}Content-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            creds.headers(),
            body.len()
        );
        let mut s = TcpStream::connect(("127.0.0.1", self.port)).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        s.write_all(req.as_bytes()).unwrap();
        let mut got = Vec::new();
        s.read_to_end(&mut got).expect("response");
        let text = String::from_utf8_lossy(&got).into_owned();
        let status = text
            .split_whitespace()
            .nth(1)
            .and_then(|c| c.parse().ok())
            .expect("status line");
        (status, text)
    }

    /// The REST decision for `creds` (`GET /v2/topology`).
    pub fn rest_decision(&self, creds: &RequestCredentials) -> Expected {
        let req = format!(
            "GET /v2/topology HTTP/1.1\r\nHost: localhost\r\n{}Connection: close\r\n\r\n",
            creds.headers()
        );
        classify(self.raw(&req).expect("REST answered"), |s| s < 400)
    }

    /// The Falcon decision for `creds` (the `/falcon` WebSocket upgrade).
    pub fn falcon_decision(&self, creds: &RequestCredentials) -> Expected {
        let req = format!(
            "GET /falcon HTTP/1.1\r\nHost: localhost\r\n{}Upgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
            creds.headers()
        );
        classify(self.raw(&req).expect("Falcon answered"), |s| s == 101)
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        #[cfg(unix)]
        // SAFETY: the gateway is spawned as a process-group leader.
        unsafe {
            libc::kill(-(self.child.id() as i32), libc::SIGKILL);
        }
        #[cfg(not(unix))]
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(t) = self.stdout.take() {
            let _ = t.join();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Boots the gateway with `server_cfg`, presents `request_credentials` over
/// REST and over Falcon, and asserts both decisions equal `expected`.
pub fn assert_rest_falcon_same_decision(
    server_cfg: &ServerCfg,
    request_credentials: &RequestCredentials,
    expected: Expected,
) {
    let gw = Gateway::boot(server_cfg);
    assert_decision(&gw, request_credentials, expected);
}

/// [`assert_rest_falcon_same_decision`] against an already running gateway.
pub fn assert_decision(gw: &Gateway, request_credentials: &RequestCredentials, expected: Expected) {
    let rest = gw.rest_decision(request_credentials);
    let falcon = gw.falcon_decision(request_credentials);
    assert_eq!(
        rest, falcon,
        "REST and Falcon disagree for {request_credentials:?}"
    );
    assert_eq!(
        rest, expected,
        "unexpected decision for {request_credentials:?}"
    );
}
