//! The `basic` provider over the real gateway (epic #2533): Basic users from a
//! hot-reloaded file get the same decision over REST and Falcon.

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

use std::path::Path;
use std::time::{Duration, Instant};

use base64::Engine as _;
use nano_server_net::security::basic::hash_secret;
use support::security_parity::{
    Expected, Gateway, RequestCredentials, ServerCfg, assert_decision,
    assert_rest_falcon_same_decision,
};

fn basic(user: &str, password: &str) -> String {
    let b = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
    format!("Basic {b}")
}

fn write_users(path: &Path, alice_password: &str) {
    let users = format!(
        "[[user]]\nusername = \"alice\"\nhash = \"{}\"\ngroups = [\"ops\"]\n\n\
         [[user]]\nusername = \"bob\"\nhash = \"{}\"\n",
        hash_secret(alice_password).unwrap(),
        hash_secret("bob-password").unwrap(),
    );
    // Write-then-rename, so the watcher never sees a half-written file.
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, users).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

fn cfg(users: &Path) -> ServerCfg {
    ServerCfg {
        env: Vec::new(),
        config_toml: Some(format!(
            "[security]\nproviders = [\"loopback\", \"basic\"]\n\n[security.basic]\nfile = {:?}\n",
            users.display().to_string()
        )),
    }
}

fn remote(auth: &str) -> RequestCredentials {
    RequestCredentials::remote(Some(auth))
}

#[test]
fn basic_decisions_match_over_rest_and_falcon() {
    let dir = tempfile::tempdir().unwrap();
    let users = dir.path().join("users.toml");
    write_users(&users, "alice-password");
    let gw = Gateway::boot(&cfg(&users));
    assert_decision(
        &gw,
        &remote(&basic("alice", "alice-password")),
        Expected::Allow,
    );
    assert_decision(&gw, &remote(&basic("bob", "bob-password")), Expected::Allow);
    assert_decision(
        &gw,
        &remote(&basic("alice", "wrong-password")),
        Expected::Unauthorized,
    );
    assert_decision(
        &gw,
        &remote(&basic("mallory", "alice-password")),
        Expected::Unauthorized,
    );
    assert_decision(&gw, &remote("Basic !!not-base64!!"), Expected::Unauthorized);
    // Another scheme: basic abstains, nobody else accepts it.
    assert_decision(&gw, &remote("Bearer some-token"), Expected::Unauthorized);
    assert_decision(
        &gw,
        &RequestCredentials::remote(None),
        Expected::Unauthorized,
    );
    assert_decision(&gw, &RequestCredentials::loopback(), Expected::Allow);
}

#[test]
fn valid_user_is_admitted_via_the_parity_helper() {
    let dir = tempfile::tempdir().unwrap();
    let users = dir.path().join("users.toml");
    write_users(&users, "alice-password");
    assert_rest_falcon_same_decision(
        &cfg(&users),
        &remote(&basic("alice", "alice-password")),
        Expected::Allow,
    );
}

/// A password change in the users file applies without a restart.
#[test]
fn password_change_is_hot_reloaded() {
    let dir = tempfile::tempdir().unwrap();
    let users = dir.path().join("users.toml");
    write_users(&users, "first-password");
    let gw = Gateway::boot(&cfg(&users));
    assert_decision(
        &gw,
        &remote(&basic("alice", "first-password")),
        Expected::Allow,
    );

    write_users(&users, "second-password");
    let deadline = Instant::now() + Duration::from_secs(20);
    while gw.rest_decision(&remote(&basic("alice", "second-password"))) != Expected::Allow {
        assert!(Instant::now() < deadline, "password change not picked up");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_decision(
        &gw,
        &remote(&basic("alice", "second-password")),
        Expected::Allow,
    );
    assert_decision(
        &gw,
        &remote(&basic("alice", "first-password")),
        Expected::Unauthorized,
    );
    // Other users are unaffected.
    assert_decision(&gw, &remote(&basic("bob", "bob-password")), Expected::Allow);
}

/// A malformed users file refuses startup, naming the path but never quoting
/// the file (which holds hashes).
#[test]
fn malformed_users_file_refuses_startup_without_quoting_it() {
    let dir = tempfile::tempdir().unwrap();
    let users = dir.path().join("users.toml");
    std::fs::write(
        &users,
        "[[user]]\nusername = \"alice\"\nhash = \"plaintext-secret-password\"\n",
    )
    .unwrap();
    let config = dir.path().join("security.toml");
    std::fs::write(&config, cfg(&users).config_toml.unwrap()).unwrap();
    let out = std::process::Command::new(support::security_parity::server_bin())
        .env("NANOBPM_CONFIG", &config)
        .env("NANOBPMN_JOURNAL", dir.path().join("journal"))
        .env("NANOBPMN_DATA_DIR", dir.path())
        .env("PORT", "0")
        .env_remove("NANOBPM_API_TOKEN")
        .output()
        .expect("run gateway");
    assert!(!out.status.success(), "gateway must refuse to start");
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(all.contains("users.toml"), "{all}");
    assert!(!all.contains("plaintext-secret-password"), "{all}");
}

/// #2702: users are keyed by the bare username, as in Camunda
/// (`BasicCamundaUserService` resolves `/me` by the authenticated username).
/// A user created over REST as `alice` is the Basic caller `alice`: `/me`
/// answers with her name and the roles she was given over REST.
#[test]
fn rest_created_user_is_the_basic_caller() {
    let dir = tempfile::tempdir().unwrap();
    let users = dir.path().join("users.toml");
    write_users(&users, "alice-password");
    let gw = Gateway::boot(&cfg(&users));
    let admin = RequestCredentials::loopback();
    let (status, body) = gw.request(
        "POST",
        "/v2/users",
        &admin,
        Some(r#"{"username":"alice","password":"s3cret","name":"Alice","email":"alice@example.com"}"#),
    );
    assert!(status < 300, "create user: {body}");
    let (status, body) = gw.request(
        "POST",
        "/v2/roles",
        &admin,
        Some(r#"{"roleId":"auditor","name":"Auditor"}"#),
    );
    assert!(status < 300, "create role: {body}");
    let (status, body) = gw.request("PUT", "/v2/roles/auditor/users/alice", &admin, None);
    assert!(status < 300, "assign role: {body}");

    let (status, body) = gw.request(
        "GET",
        "/v2/authentication/me",
        &remote(&basic("alice", "alice-password")),
        None,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.contains(r#""username":"alice""#), "{body}");
    assert!(body.contains(r#""displayName":"Alice""#), "{body}");
    assert!(body.contains(r#""email":"alice@example.com""#), "{body}");
    assert!(body.contains(r#""roles":["auditor"]"#), "{body}");
    assert!(!body.contains("basic:alice"), "{body}");
}
