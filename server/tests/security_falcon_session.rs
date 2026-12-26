//! Per-frame Falcon authorization through a REAL WebSocket session (epic
//! #2533): the gateway binary is booted with grants enabled, a remote
//! principal opens `/falcon` with its credential, and every frame it sends is
//! authorized against the principal admitted on the upgrade.
//!
//! For each authentication mode the epic adds (static tokens from a file, OIDC,
//! basic), a principal granted only `READ` on `SYSTEM` (the upgrade) and `WORK`
//! on `JOB` (subscribe/complete):
//!
//! * gets a correlated `403` `commandResult` for `createInstance`, keeps a
//!   usable socket, and the denied create changes no engine state (no instance,
//!   so no job, appears);
//! * completes a job (an allowed frame) on that same socket;
//! * cannot upgrade without a credential (`401`).
//!
//! Session lifetime: the principal is resolved once, on the upgrade, and kept
//! for the session (documented in `docs/security/static-tokens.md`, rotation
//! runbook step 4). Grants are read once at startup, so they cannot change
//! mid-session. [`revoked_token_is_refused_on_new_upgrades_but_open_session_keeps_its_principal`]
//! pins that documented behaviour.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests)"
)]

#[allow(
    unused_imports,
    reason = "support re-exports helpers this harness does not use"
)]
mod support;

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::time::{Duration, Instant};

use base64::Engine as _;
use nano_server_net::security::basic::hash_secret;
use serde_json::{Value, json};
use support::mock_idp::MockIdp;
use support::security_parity::{Expected, Gateway, RequestCredentials, ServerCfg};

/// The seeded demo process is `start -> service_task("demo-work") -> end`.
const DEMO_JOB_TYPE: &str = "demo-work";

const ALPHA: &str = "falcon-session-alpha-0123456789abcdef";
const BETA: &str = "falcon-session-beta-0123456789abcdef0";

/// Grants: the loopback caller (the test's "admin" socket) may create
/// instances; `worker` may only upgrade (`SYSTEM` `READ`) and work jobs.
fn grants(worker: &str) -> String {
    format!(
        r#"
[security.authorizations]
enabled = true

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "loopback"
resource-type = "SYSTEM"
permissions = ["READ"]

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "loopback"
resource-type = "PROCESS_INSTANCE"
permissions = ["CREATE_PROCESS_INSTANCE", "READ"]

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "{worker}"
resource-type = "SYSTEM"
permissions = ["READ"]

[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "{worker}"
resource-type = "JOB"
permissions = ["WORK"]
"#
    )
}

fn cfg(toml: String) -> ServerCfg {
    ServerCfg {
        env: Vec::new(),
        config_toml: Some(toml),
    }
}

fn publish(path: &Path, contents: &str) {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, contents).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

fn token_entry(name: &str, token: &str) -> String {
    format!(
        "[[token]]\nname = \"{name}\"\nhash = \"{}\"\n",
        hash_secret(token).unwrap()
    )
}

/// Outcome of a `/falcon` upgrade attempt.
enum Upgrade {
    Open(Ws),
    Refused(u16),
}

/// A minimal blocking RFC 6455 client (zero-mask client frames).
struct Ws {
    stream: TcpStream,
    buffered: VecDeque<Value>,
}

impl Ws {
    fn upgrade(port: u16, creds: &RequestCredentials) -> Upgrade {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut headers = String::new();
        if let Some(a) = &creds.authorization {
            headers.push_str(&format!("Authorization: {a}\r\n"));
        }
        if creds.remote {
            headers.push_str("X-Forwarded-For: 203.0.113.7\r\n");
        }
        let req = format!(
            "GET /falcon HTTP/1.1\r\nHost: localhost\r\n{headers}Upgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head).to_string();
        let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        if status != 101 {
            return Upgrade::Refused(status);
        }
        let mut ws = Ws {
            stream,
            buffered: VecDeque::new(),
        };
        ws.recv_until(&["welcome"]);
        Upgrade::Open(ws)
    }

    fn open(port: u16, creds: &RequestCredentials) -> Ws {
        match Self::upgrade(port, creds) {
            Upgrade::Open(ws) => ws,
            Upgrade::Refused(s) => panic!("upgrade refused with {s} for {creds:?}"),
        }
    }

    fn send(&mut self, value: &Value) {
        let payload = serde_json::to_vec(value).unwrap();
        let mut frame = vec![0x81u8];
        let len = payload.len();
        if len < 126 {
            frame.push(0x80 | len as u8);
        } else {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&(len as u16).to_be_bytes());
        }
        frame.extend_from_slice(&[0, 0, 0, 0]);
        frame.extend_from_slice(&payload);
        self.stream.write_all(&frame).unwrap();
    }

    /// The next text frame, `None` on timeout. Panics on close.
    fn next_text(&mut self) -> Option<Value> {
        loop {
            let mut h = [0u8; 2];
            match self.stream.read_exact(&mut h) {
                Ok(()) => {}
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    return None;
                }
                Err(e) => panic!("socket closed: {e}"),
            }
            let opcode = h[0] & 0x0F;
            let mut len = (h[1] & 0x7F) as usize;
            if len == 126 {
                let mut e = [0u8; 2];
                self.stream.read_exact(&mut e).unwrap();
                len = u16::from_be_bytes(e) as usize;
            } else if len == 127 {
                let mut e = [0u8; 8];
                self.stream.read_exact(&mut e).unwrap();
                len = u64::from_be_bytes(e) as usize;
            }
            let mut payload = vec![0u8; len];
            self.stream.read_exact(&mut payload).unwrap();
            match opcode {
                0x1 => return Some(serde_json::from_slice(&payload).unwrap()),
                0x8 => panic!("server closed the session"),
                _ => {}
            }
        }
    }

    fn recv_until(&mut self, wanted: &[&str]) -> Value {
        let is = |v: &Value| wanted.contains(&v["type"].as_str().unwrap_or(""));
        if let Some(i) = self.buffered.iter().position(is) {
            return self.buffered.remove(i).unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(v) = self.next_text() {
                if is(&v) {
                    return v;
                }
                self.buffered.push_back(v);
            }
        }
        panic!("timed out awaiting {wanted:?}");
    }

    /// The `commandResult` for `corr`.
    fn result(&mut self, corr: u64) -> Value {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            assert!(Instant::now() < deadline, "no commandResult for {corr}");
            let v = self.recv_until(&["commandResult"]);
            if v["corr"].as_u64() == Some(corr) {
                return v;
            }
        }
    }

    /// Any `job` frame arriving within `within`.
    fn job_within(&mut self, within: Duration) -> Option<Value> {
        if let Some(i) = self
            .buffered
            .iter()
            .position(|v| v["type"].as_str() == Some("job"))
        {
            return self.buffered.remove(i);
        }
        self.stream
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let deadline = Instant::now() + within;
        let mut found = None;
        while found.is_none() && Instant::now() < deadline {
            if let Some(v) = self.next_text() {
                if v["type"].as_str() == Some("job") {
                    found = Some(v);
                } else {
                    self.buffered.push_back(v);
                }
            }
        }
        self.stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        found
    }
}

fn create(corr: u64) -> Value {
    json!({"type": "createInstance", "corr": corr, "processDefinitionId": "demo"})
}

/// The full per-frame scenario for one authenticated `worker` credential.
fn assert_per_frame_authorization(gw: &Gateway, worker: &RequestCredentials) {
    // An unauthenticated remote upgrade is refused.
    match Ws::upgrade(gw.port, &RequestCredentials::remote(None)) {
        Upgrade::Refused(s) => assert_eq!(s, 401),
        Upgrade::Open(_) => panic!("unauthenticated upgrade was admitted"),
    }

    let mut w = Ws::open(gw.port, worker);
    w.send(&json!({"type": "subscribe", "jobType": DEMO_JOB_TYPE, "jobCredits": 10}));

    // Denied frame: correlated 403, socket stays open.
    w.send(&create(11));
    let denied = w.result(11);
    assert_eq!(denied["status"].as_u64(), Some(403), "{denied}");
    // ... and the denial created nothing: no instance means no job.
    assert!(
        w.job_within(Duration::from_millis(1500)).is_none(),
        "a denied create still created an instance"
    );
    // A second denied create on the same socket is answered too (the denied
    // create's submission credit came back, so it does not hang).
    w.send(&create(12));
    assert_eq!(w.result(12)["status"].as_u64(), Some(403));

    // The admin (loopback) creates exactly one instance.
    let mut admin = Ws::open(gw.port, &RequestCredentials::loopback());
    admin.send(&create(1));
    let created = admin.result(1);
    assert_eq!(created["status"].as_u64(), Some(200), "{created}");

    // Allowed frames on the same, still usable socket: the job is pushed to
    // the subscription and completed.
    let job = w
        .job_within(Duration::from_secs(10))
        .expect("job pushed to the worker");
    let key = job["job"]["jobKey"].as_str().unwrap().to_string();
    w.send(&json!({"type": "completeJob", "corr": 13, "jobKey": key}));
    let done = w.result(13);
    assert_eq!(done["status"].as_u64(), Some(200), "{done}");

    // Exactly one instance existed: no second job ever arrives.
    assert!(
        w.job_within(Duration::from_millis(1500)).is_none(),
        "more instances than the admin created"
    );
}

#[test]
fn static_token_file_session_is_authorized_per_frame() {
    let dir = tempfile::tempdir().unwrap();
    let tokens = dir.path().join("tokens.toml");
    publish(&tokens, &token_entry("alpha", ALPHA));
    let gw = Gateway::boot(&cfg(format!(
        "[security.static-tokens]\nfile = {:?}\n{}",
        tokens.display().to_string(),
        grants("static:alpha")
    )));
    assert_per_frame_authorization(
        &gw,
        &RequestCredentials::remote(Some(&format!("Bearer {ALPHA}"))),
    );
}

#[test]
fn oidc_session_is_authorized_per_frame() {
    let idp = MockIdp::start("nano-api", &[]);
    let gw = Gateway::boot(&cfg(format!(
        "[security]\nproviders = [\"loopback\", \"oidc\"]\n{}{}",
        idp.oidc_toml("idp", ""),
        grants("oidc:idp:orders-worker")
    )));
    let jwt = idp.mint(&idp.claims_for("orders-worker"));
    assert_per_frame_authorization(
        &gw,
        &RequestCredentials::remote(Some(&format!("Bearer {jwt}"))),
    );
}

#[test]
fn basic_session_is_authorized_per_frame() {
    let dir = tempfile::tempdir().unwrap();
    let users = dir.path().join("users.toml");
    publish(
        &users,
        &format!(
            "[[user]]\nusername = \"alice\"\nhash = \"{}\"\n",
            hash_secret("alice-password").unwrap()
        ),
    );
    let gw = Gateway::boot(&cfg(format!(
        "[security]\nproviders = [\"loopback\", \"basic\"]\n\n[security.basic]\nfile = {:?}\n{}",
        users.display().to_string(),
        grants("basic:alice")
    )));
    let b = base64::engine::general_purpose::STANDARD.encode("alice:alice-password");
    assert_per_frame_authorization(
        &gw,
        &RequestCredentials::remote(Some(&format!("Basic {b}"))),
    );
}

/// Documented design: the principal is resolved on the upgrade and kept for
/// the session. Revoking the token refuses every NEW upgrade, while an
/// already open session keeps its principal (and its grants) — the runbook
/// tells operators to close such sessions. Pinned so a change to either half
/// is a deliberate, reviewed decision.
#[test]
fn revoked_token_is_refused_on_new_upgrades_but_open_session_keeps_its_principal() {
    let dir = tempfile::tempdir().unwrap();
    let tokens = dir.path().join("tokens.toml");
    publish(
        &tokens,
        &format!(
            "{}{}",
            token_entry("alpha", ALPHA),
            token_entry("beta", BETA)
        ),
    );
    let gw = Gateway::boot(&cfg(format!(
        "[security.static-tokens]\nfile = {:?}\n{}",
        tokens.display().to_string(),
        grants("static:beta")
    )));
    let beta = RequestCredentials::remote(Some(&format!("Bearer {BETA}")));
    let mut w = Ws::open(gw.port, &beta);

    // Revoke beta and wait for the reload to refuse it.
    publish(&tokens, &token_entry("alpha", ALPHA));
    let deadline = Instant::now() + Duration::from_secs(20);
    while gw.falcon_decision(&beta) != Expected::Unauthorized {
        assert!(Instant::now() < deadline, "revocation not applied in time");
        std::thread::sleep(Duration::from_millis(100));
    }

    // The open session still runs as `static:beta`: an allowed frame is not
    // refused (unknown job -> not 403), a denied frame still gets 403.
    w.send(&json!({"type": "completeJob", "corr": 21, "jobKey": "999999"}));
    let r = w.result(21);
    assert_ne!(r["status"].as_u64(), Some(403), "{r}");
    assert_ne!(r["status"].as_u64(), Some(401), "{r}");
    w.send(&create(22));
    assert_eq!(w.result(22)["status"].as_u64(), Some(403));
}
