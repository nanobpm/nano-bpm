//! The provider chain over the real gateway (epic #2533): the same
//! credentials get the same decision over REST and Falcon.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests)"
)]

mod support;

use support::security_parity::{
    Expected, Gateway, RequestCredentials, ServerCfg, assert_decision,
    assert_rest_falcon_same_decision,
};

const TOKEN: &str = "security-chain-test-token-0123456789";

#[test]
fn loopback_is_admitted_without_credentials() {
    assert_rest_falcon_same_decision(
        &ServerCfg::default(),
        &RequestCredentials::loopback(),
        Expected::Allow,
    );
}

#[test]
fn token_decisions_match_over_rest_and_falcon() {
    let gw = Gateway::boot(&ServerCfg::with_token(TOKEN));
    assert_decision(&gw, &RequestCredentials::loopback(), Expected::Allow);
    assert_decision(
        &gw,
        &RequestCredentials::remote(Some(&format!("Bearer {TOKEN}"))),
        Expected::Allow,
    );
    assert_decision(
        &gw,
        &RequestCredentials::remote(Some("Bearer wrong-token-wrong-token-wrong-token")),
        Expected::Unauthorized,
    );
    assert_decision(
        &gw,
        &RequestCredentials::remote(None),
        Expected::Unauthorized,
    );
    assert_decision(
        &gw,
        &RequestCredentials::remote(Some("Basic dXNlcjpwYXNz")),
        Expected::Unauthorized,
    );
}

/// A present-but-unsupported section refuses startup and names its key.
#[test]
fn unsupported_section_refuses_startup_naming_the_key() {
    // Each sibling drops its own row when it enables its section.
    let cases: &[(&str, &str)] = &[("[cluster.mtls]\nenabled = true\n", "cluster.mtls")];
    for &(toml, key) in cases {
        let dir =
            std::env::temp_dir().join(format!("nano-sec-chain-{}-{}", std::process::id(), key));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = dir.join("security.toml");
        std::fs::write(&cfg, toml).unwrap();
        let out = std::process::Command::new(support::security_parity::server_bin())
            .env("NANOBPM_CONFIG", &cfg)
            .env("NANOBPMN_JOURNAL", dir.join("journal"))
            .env("PORT", "0")
            .env_remove("NANOBPM_API_TOKEN")
            .output()
            .expect("run gateway");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!out.status.success(), "{key}: gateway must refuse to start");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("refusing to start") && stderr.contains(key),
            "{key}: {stderr}"
        );
    }
}

/// `security hash --kind ...` dispatches to the owning module.
#[test]
fn security_hash_cli_dispatches() {
    use std::io::Write as _;
    for kind in ["token", "password"] {
        let mut child = std::process::Command::new(support::security_parity::server_bin())
            .args(["security", "hash", "--kind", kind])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"a-secret\n")
            .unwrap();
        let out = child.wait_with_output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(!stderr.contains("a-secret"), "secret leaked: {stderr}");
        assert!(!stdout.contains("a-secret"), "secret leaked: {stdout}");
        if kind == "password" {
            // `basic` (phase 4): an argon2id PHC hash of the trimmed secret.
            assert!(out.status.success(), "{kind}: {stderr}");
            let hash = stdout.trim();
            assert!(hash.starts_with("$argon2id$"), "{hash}");
            use nano_server_net::security::basic::{BasicProvider, UsersFile};
            use nano_server_net::security::{AuthProvider as _, RequestParts};
            let users = format!("[[user]]\nusername = \"u\"\nhash = \"{hash}\"\n");
            let users = UsersFile::parse(users.as_bytes()).unwrap();
            let provider = BasicProvider::new(std::sync::Arc::new(users)).unwrap();
            let mut headers = axum::http::HeaderMap::new();
            // base64("u:a-secret")
            headers.insert("authorization", "Basic dTphLXNlY3JldA==".parse().unwrap());
            let req = RequestParts::new(&headers, None, "/", None);
            assert!(provider.authenticate(&req).unwrap().is_ok());
        } else {
            // Still a stub in the scaffold: it names itself.
            assert!(!out.status.success(), "{kind}");
            assert!(stderr.contains("security hash"), "{kind}: {stderr}");
        }
    }
}
