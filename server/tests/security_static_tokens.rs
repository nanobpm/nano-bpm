//! `static-tokens` with a hashed, hot-reloaded tokens file (epic #2533,
//! phase 2), over the real gateway: several tokens valid at once, removing
//! one takes effect within the poll period without a restart, the others are
//! unaffected, and REST and Falcon always decide the same way.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests)"
)]

mod support;

use std::io::Write as _;
use std::time::{Duration, Instant};

use support::security_parity::{
    Expected, Gateway, RequestCredentials, ServerCfg, assert_decision,
    assert_rest_falcon_same_decision,
};

const ALPHA: &str = "static-tokens-alpha-0123456789abcdef";
const BETA: &str = "static-tokens-beta-0123456789abcdef0";

/// Hashes `token` through the real `security hash --kind token` CLI.
fn cli_hash(token: &str) -> String {
    let mut child = std::process::Command::new(support::security_parity::server_bin())
        .args(["security", "hash", "--kind", "token"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(format!("{token}\n").as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let hash = String::from_utf8(out.stdout).unwrap().trim().to_string();
    assert!(
        hash.starts_with("sha256:") && !hash.contains(token),
        "{hash}"
    );
    hash
}

fn entry(name: &str, token: &str) -> String {
    format!(
        "[[token]]\nname = \"{name}\"\nhash = \"{}\"\n",
        cli_hash(token)
    )
}

fn bearer(token: &str) -> RequestCredentials {
    RequestCredentials::remote(Some(&format!("Bearer {token}")))
}

/// Publishes a complete fixture by atomic replacement (write a sibling temp
/// file, then rename), so the file watcher never observes a truncated,
/// half-written file.
fn publish(path: &std::path::Path, contents: impl AsRef<[u8]>) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, contents)?;
    std::fs::rename(&tmp, path)
}

struct TokensFile {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
}

impl TokensFile {
    fn new(contents: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tokens.toml");
        publish(&path, contents).unwrap();
        Self { _dir: dir, path }
    }

    fn cfg(&self) -> ServerCfg {
        ServerCfg {
            env: Vec::new(),
            config_toml: Some(format!(
                "[security.static-tokens]\nfile = {:?}\n",
                self.path.display().to_string()
            )),
        }
    }
}

#[test]
fn two_tokens_valid_over_rest_and_falcon() {
    let file = TokensFile::new(&format!("{}{}", entry("alpha", ALPHA), entry("beta", BETA)));
    let cfg = file.cfg();
    assert_rest_falcon_same_decision(&cfg, &bearer(ALPHA), Expected::Allow);
    let gw = Gateway::boot(&cfg);
    assert_decision(&gw, &bearer(ALPHA), Expected::Allow);
    assert_decision(&gw, &bearer(BETA), Expected::Allow);
    assert_decision(
        &gw,
        &bearer("static-tokens-unknown-0123456789abcd"),
        Expected::Unauthorized,
    );
    assert_decision(
        &gw,
        &RequestCredentials::remote(None),
        Expected::Unauthorized,
    );
}

#[test]
fn removing_a_token_takes_effect_without_restart_and_others_are_unaffected() {
    let file = TokensFile::new(&format!("{}{}", entry("alpha", ALPHA), entry("beta", BETA)));
    let gw = Gateway::boot(&file.cfg());
    assert_decision(&gw, &bearer(BETA), Expected::Allow);

    // Revoke beta. The default poll period is 2s; allow generous headroom.
    publish(&file.path, entry("alpha", ALPHA)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while gw.rest_decision(&bearer(BETA)) == Expected::Allow {
        assert!(Instant::now() < deadline, "revocation not applied in time");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_decision(&gw, &bearer(BETA), Expected::Unauthorized);
    assert_decision(&gw, &bearer(ALPHA), Expected::Allow);

    // A malformed reload keeps the last good set.
    publish(&file.path, "[[token]]\nname = \"broken\"\n").unwrap();
    std::thread::sleep(Duration::from_secs(3));
    assert_decision(&gw, &bearer(ALPHA), Expected::Allow);
    assert_decision(&gw, &bearer(BETA), Expected::Unauthorized);
}

/// `NANOBPM_API_TOKEN` stays the shorthand for token `default`.
#[test]
fn env_token_remains_the_default_shorthand() {
    assert_rest_falcon_same_decision(
        &ServerCfg::with_token(ALPHA),
        &bearer(ALPHA),
        Expected::Allow,
    );
}

/// The file wins over `NANOBPM_API_TOKEN`.
#[test]
fn file_wins_over_env_token() {
    let file = TokensFile::new(&entry("alpha", ALPHA));
    let mut cfg = file.cfg();
    cfg.env.push(("NANOBPM_API_TOKEN".into(), BETA.into()));
    let gw = Gateway::boot(&cfg);
    assert_decision(&gw, &bearer(ALPHA), Expected::Allow);
    assert_decision(&gw, &bearer(BETA), Expected::Unauthorized);
}

/// A malformed file at startup refuses to start, without echoing contents.
#[test]
fn malformed_file_refuses_startup_without_echoing_contents() {
    let secret = "plaintext-secret-should-never-be-echoed";
    let file = TokensFile::new(&format!("[[token]]\nname = \"a\"\nhash = \"{secret}\"\n"));
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("security.toml");
    std::fs::write(&cfg_path, file.cfg().config_toml.unwrap()).unwrap();
    let out = std::process::Command::new(support::security_parity::server_bin())
        .env_remove("NANOBPM_API_TOKEN")
        .env("NANOBPM_CONFIG", &cfg_path)
        .env("NANOBPMN_JOURNAL", dir.path().join("journal"))
        .env("NANOBPMN_DATA_DIR", dir.path())
        .env("PORT", "0")
        .output()
        .unwrap();
    assert!(!out.status.success());
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(all.contains("tokens.toml"), "{all}");
    assert!(!all.contains(secret), "contents leaked: {all}");
}
