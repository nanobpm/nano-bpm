//! Authorization-migration baseline (ADR 0071, slice F; PR review on
//! https://github.com/nanobpm/nano-bpm/pull/2740).
//!
//! ADR 0071 migrates the previous release's `[security.authorizations]` grants
//! into replicated engine identity state. The migration must preserve
//! permissions *exactly*: no existing grant lost, no previously denied
//! operation newly allowed. This test pins the contract before the migration
//! exists: it loads a previous-release authorization state
//! (`fixtures/authz-migration/previous-release.toml`: basic, OIDC and
//! static-token principals, principal / group / tenant grants, an
//! id-restricted grant), builds it through the production constructor
//! `authorizer::from_config` (so it is a configuration the previous release
//! could boot), evaluates the allow/deny decision for every principal x
//! resource x operation, and compares it with the checked-in table
//! `decisions.golden`. The migration test in slice F evaluates the same table
//! through the migrated engine state and must equal the same golden file.
//! Regenerate (only for a deliberate fixture change) with
//! `UPDATE_GOLDEN=1 cargo test --test authz_migration_baseline`.
//!
//! Resources are the shape the previous release's REST/Falcon mappings
//! actually produce: `Resource::of(kind)`, with no id and no tenant
//! (`server/src/security_mapping.rs`). So the table records the decisions
//! requests really got, and an id-restricted grant shows as inert (DENY). A
//! migration that activates such a grant would widen access and turn a DENY
//! row into ALLOW.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::Path;

use nano_server_net::security::authorizer;
use nano_server_net::security::authz::{Action, Authorizer, Decision, Resource, ResourceType};
use nano_server_net::security::config::AuthorizationsSection;
use nano_server_net::security::{Principal, PrincipalKind, WatchedFileFactory};

fn fixture_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/authz-migration")
}

/// The principals of the previous release, one per identity kind, plus
/// principals that must be denied (an unrelated user, and an identity whose
/// bare name collides with a granted one under another provider). The OIDC
/// id `bob` appears as both a user and a client token: a legacy grant keyed on
/// the qualified id covers both kinds.
fn principals() -> Vec<Principal> {
    let mut alice = Principal::new("alice", PrincipalKind::User, "basic");
    alice.tenants = vec!["acme".into()];
    let mut bob = Principal::new("bob", PrincipalKind::User, "oidc:corp");
    // The OIDC provider sets groups from `groups-claim` but never tenants
    // (`security/oidc.rs`), so an OIDC principal carries no tenant here.
    bob.groups = vec!["workers".into()];
    let bob_client = Principal::new("bob", PrincipalKind::Client, "oidc:corp");
    let ci = Principal::new("ci", PrincipalKind::Client, "static");
    let mut worker = Principal::new("worker-1", PrincipalKind::Client, "static");
    worker.groups = vec!["workers".into()];
    worker.tenants = vec!["globex".into()];
    let mut ops = Principal::new("carol", PrincipalKind::User, "basic");
    ops.groups = vec!["ops".into()];
    let mallory = Principal::new("mallory", PrincipalKind::User, "basic");
    // Same bare id as the OIDC user, different provider: must not inherit.
    let bob_basic = Principal::new("bob", PrincipalKind::User, "basic");
    vec![alice, bob, bob_client, ci, worker, ops, mallory, bob_basic]
}

fn table() -> String {
    let src = std::fs::read_to_string(fixture_dir().join("previous-release.toml")).unwrap();
    let section: AuthorizationsSection = toml::from_str(&src).unwrap();
    let authz = authorizer::from_config(&section, &WatchedFileFactory::default())
        .expect("fixture must be a configuration the previous release boots")
        .expect("fixture must enable authorizations");
    let mut out = String::from("# principal\tkind\tresource-type\taction\tdecision\n");
    for p in principals() {
        for kind in ResourceType::ALL {
            let r = Resource::of(kind);
            for a in Action::ALL {
                let d = match authz.authorize(&p, &a, &r) {
                    Decision::Allow => "ALLOW",
                    Decision::Deny => "DENY",
                };
                out.push_str(&format!(
                    "{}\t{:?}\t{kind:?}\t{a:?}\t{d}\n",
                    p.qualified_id(),
                    p.kind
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

/// The table is not vacuous: every principal that holds an effective grant has
/// at least one ALLOW (both kinds of the OIDC id), the ungranted and
/// provider-colliding principals have none, and the id-restricted grant is
/// pinned as inert.
#[test]
fn baseline_is_not_vacuous() {
    let t = table();
    let allowed = |who: &str| {
        t.lines()
            .any(|l| l.starts_with(&format!("{who}\t")) && l.ends_with("\tALLOW"))
    };
    for who in [
        "oidc:corp:bob\tUser",
        "oidc:corp:bob\tClient",
        "static:ci",
        "static:worker-1",
        "basic:carol",
    ] {
        assert!(allowed(who), "{who} must keep its grants");
    }
    assert!(t.contains("oidc:corp:bob\tUser\tProcessDefinition\tRead\tALLOW"));
    assert!(t.contains("oidc:corp:bob\tClient\tProcessDefinition\tRead\tALLOW"));
    assert!(!allowed("basic:mallory"));
    assert!(!allowed("basic:bob"), "OIDC grant leaked to basic:bob");
    assert!(t.contains("static:worker-1\tClient\tJob\tWork\tALLOW"));
    // OIDC principals carry no tenants, so the `acme` tenant grant gives them nothing.
    assert!(t.contains("oidc:corp:bob\tUser\tUserTask\tRead\tDENY"));
    // Alice's process-instance grant is id-restricted, so no request reaches
    // it; her only ALLOWs come from the `acme` tenant grant on user tasks.
    assert!(
        !allowed("basic:alice\tUser\tProcessInstance"),
        "inert id-restricted grant became effective"
    );
    assert!(t.contains("basic:alice\tUser\tUserTask\tRead\tALLOW"));
    assert!(t.contains("basic:alice\tUser\tProcessInstance\tCancelProcessInstance\tDENY"));
}

/// The previous release cannot boot with tenant checks on, so they are not
/// part of the migration contract: the production constructor refuses them.
#[test]
fn tenant_checks_are_not_bootable() {
    let src = std::fs::read_to_string(fixture_dir().join("previous-release.toml")).unwrap();
    let mut section: AuthorizationsSection = toml::from_str(&src).unwrap();
    section.multi_tenancy_checks_enabled = true;
    assert!(authorizer::from_config(&section, &WatchedFileFactory::default()).is_err());
}
