//! The grants authorizer over the real gateway (epic #2533, phase 5a): the
//! same grants give the same decision over REST (`GET /v2/topology`) and the
//! Falcon upgrade, both of which map to `READ` on `SYSTEM`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests)"
)]

#[allow(
    unused_imports,
    reason = "support::security_parity re-exports `server_bin`, which this harness does not use"
)]
mod support;

use support::security_parity::{
    Expected, RequestCredentials, ServerCfg, assert_rest_falcon_same_decision,
};

const TOKEN: &str = "security-authorizer-test-token-0123456789";

/// The env token authenticates as principal `default` (no groups/tenants).
fn cfg(authorizations: &str) -> ServerCfg {
    let mut c = ServerCfg::with_token(TOKEN);
    c.config_toml = Some(authorizations.to_string());
    c
}

fn bearer() -> RequestCredentials {
    RequestCredentials::remote(Some(&format!("Bearer {TOKEN}")))
}

#[test]
fn granted_principal_is_allowed() {
    assert_rest_falcon_same_decision(
        &cfg(r#"
[security.authorizations]
enabled = true
[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "default"
resource-type = "SYSTEM"
resource-ids = ["*"]
permissions = ["READ"]
"#),
        &bearer(),
        Expected::Allow,
    );
}

#[test]
fn ungranted_principal_is_forbidden() {
    assert_rest_falcon_same_decision(
        &cfg(r#"
[security.authorizations]
enabled = true
[[security.authorizations.grants]]
owner-type = "principal"
owner-id = "default"
resource-type = "PROCESS_INSTANCE"
permissions = ["READ"]
"#),
        &bearer(),
        Expected::Forbidden,
    );
}

#[test]
fn grant_to_another_tenant_is_forbidden() {
    assert_rest_falcon_same_decision(
        &cfg(r#"
[security.authorizations]
enabled = true
multi-tenancy-checks-enabled = true
[[security.authorizations.grants]]
owner-type = "tenant"
owner-id = "acme"
resource-type = "SYSTEM"
permissions = ["READ"]
"#),
        &bearer(),
        Expected::Forbidden,
    );
}

#[test]
fn default_without_authorizations_is_unchanged() {
    assert_rest_falcon_same_decision(&ServerCfg::with_token(TOKEN), &bearer(), Expected::Allow);
    assert_rest_falcon_same_decision(
        &cfg("[security.authorizations]\nenabled = false\n"),
        &bearer(),
        Expected::Allow,
    );
}
