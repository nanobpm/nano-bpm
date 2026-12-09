//! Authorization-migration baseline (ADR 0071, slice F; PR review on
//! https://github.com/nanobpm/nano-bpm/pull/2740).
//!
//! ADR 0071 migrates the previous release's `[security.authorizations]` grants
//! into replicated engine identity state. The migration must preserve
//! permissions *exactly*: no existing grant lost, no previously denied
//! operation newly allowed. This test pins the contract before the migration
//! exists: it loads a previous-release authorization state
//! (`fixtures/authz-migration/previous-release.toml`: basic, OIDC and
//! static-token principals, principal / group / tenant grants, id-restricted
//! grants, tenant checks), evaluates the allow/deny decision for every
//! principal x resource x operation, and compares it with the checked-in
//! table `decisions.golden`. The migration test in slice F evaluates the same
//! table through the migrated engine state and must equal the same golden
//! file. Regenerate (only for a deliberate fixture change) with
//! `UPDATE_GOLDEN=1 cargo test --test authz_migration_baseline`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::Path;

use nano_server_net::security::authorizer::GrantsAuthorizer;
use nano_server_net::security::authz::{Action, Authorizer, Decision, Resource, ResourceType};
use nano_server_net::security::config::AuthorizationsSection;
use nano_server_net::security::{Principal, PrincipalKind};

fn fixture_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/authz-migration")
}

/// The principals of the previous release, one per identity kind, plus
/// principals that must be denied (an unrelated user, and an identity whose
/// bare name collides with a granted one under another provider).
fn principals() -> Vec<(&'static str, Principal)> {
    let mut alice = Principal::new("alice", PrincipalKind::User, "basic");
    alice.tenants = vec!["acme".into()];
    let mut bob = Principal::new("bob", PrincipalKind::User, "oidc:corp");
    bob.groups = vec!["workers".into()];
    bob.tenants = vec!["acme".into()];
    let ci = Principal::new("ci", PrincipalKind::Client, "static");
    let mut worker = Principal::new("worker-1", PrincipalKind::Client, "static");
    worker.groups = vec!["workers".into()];
    worker.tenants = vec!["globex".into()];
    let mut ops = Principal::new("carol", PrincipalKind::User, "basic");
    ops.groups = vec!["ops".into()];
    let mallory = Principal::new("mallory", PrincipalKind::User, "basic");
    // Same bare id as the OIDC user, different provider: must not inherit.
    let bob_basic = Principal::new("bob", PrincipalKind::User, "basic");
    vec![
        ("basic:alice", alice),
        ("oidc:corp:bob", bob),
        ("static:ci", ci),
        ("static:worker-1", worker),
        ("basic:carol", ops),
        ("basic:mallory", mallory),
        ("basic:bob", bob_basic),
    ]
}

/// Resources: every type unscoped, plus id- and tenant-scoped variants that
/// exercise id restrictions and the tenant check.
fn resources() -> Vec<Resource> {
    let mut out: Vec<Resource> = ResourceType::ALL.iter().map(|k| Resource::of(*k)).collect();
    for kind in ResourceType::ALL {
        for (id, tenant) in [
            (Some("invoice"), None),
            (Some("payroll"), None),
            (Some("invoice"), Some("acme")),
            (None, Some("acme")),
            (None, Some("globex")),
        ] {
            out.push(Resource {
                kind,
                id: id.map(str::to_string),
                tenant: tenant.map(str::to_string),
            });
        }
    }
    out
}

fn table() -> String {
    let src = std::fs::read_to_string(fixture_dir().join("previous-release.toml")).unwrap();
    let section: AuthorizationsSection = toml::from_str(&src).unwrap();
    assert!(section.enabled, "fixture must enable authorizations");
    let authz = GrantsAuthorizer::new(&section);
    let mut out = String::from("# principal\tresource-type\tid\ttenant\taction\tdecision\n");
    for (name, p) in principals() {
        assert_eq!(p.qualified_id(), name, "principal identity must be stable");
        for r in resources() {
            for a in Action::ALL {
                let d = match authz.authorize(&p, &a, &r) {
                    Decision::Allow => "ALLOW",
                    Decision::Deny => "DENY",
                };
                out.push_str(&format!(
                    "{name}\t{:?}\t{}\t{}\t{a:?}\t{d}\n",
                    r.kind,
                    r.id.as_deref().unwrap_or("-"),
                    r.tenant.as_deref().unwrap_or("-"),
                ));
            }
        }
    }
    out
}

#[test]
fn previous_release_decision_table_matches_golden() {
    let actual = table();
    let golden = fixture_dir().join("decisions.golden");
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::write(&golden, &actual).unwrap();
    }
    let expected = std::fs::read_to_string(&golden).unwrap();
    assert!(
        actual == expected,
        "previous-release authorization decisions drifted from {}; the ADR 0071 \
         migration contract requires an identical table",
        golden.display()
    );
}

/// The table is not vacuous: every principal that holds a grant has at least
/// one ALLOW, the ungranted and provider-colliding principals have none, and
/// the tenant check denies a granted operation on a foreign tenant.
#[test]
fn baseline_is_not_vacuous() {
    let t = table();
    let allowed = |who: &str| {
        t.lines()
            .any(|l| l.starts_with(&format!("{who}\t")) && l.ends_with("\tALLOW"))
    };
    for who in [
        "basic:alice",
        "oidc:corp:bob",
        "static:ci",
        "static:worker-1",
        "basic:carol",
    ] {
        assert!(allowed(who), "{who} must keep its grants");
    }
    assert!(!allowed("basic:mallory"));
    assert!(!allowed("basic:bob"), "OIDC grant leaked to basic:bob");
    assert!(t.contains("static:worker-1\tJob\t-\t-\tWork\tALLOW"));
    assert!(t.contains("static:worker-1\tJob\t-\tacme\tWork\tDENY"));
    assert!(t.contains("basic:alice\tProcessInstance\tinvoice\t-\tCancelProcessInstance\tALLOW"));
    assert!(t.contains("basic:alice\tProcessInstance\tpayroll\t-\tCancelProcessInstance\tDENY"));
}
