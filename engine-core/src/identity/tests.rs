//! The permission table and default-role grants (#2701).
use super::*;

#[test]
fn every_resource_type_has_a_permission_set_and_wire_names_round_trip() {
    for rt in AuthorizationResourceType::ALL {
        assert!(!rt.supported().is_empty(), "{rt:?}");
        assert_eq!(AuthorizationResourceType::parse(rt.as_str()), Some(rt));
        for p in rt.supported() {
            assert_eq!(PermissionType::parse(p.as_str()), Some(*p));
        }
    }
}

#[test]
fn default_role_grants_only_use_supported_permissions() {
    for cmd in default_role_commands() {
        if let IdentityCommand::CreateAuthorization(spec) = cmd {
            for p in &spec.permissions {
                assert!(
                    spec.resource_type.supported().contains(p),
                    "{:?} on {:?}",
                    p,
                    spec.resource_type
                );
            }
        }
    }
}

/// The non-admin default roles' exact grant sets, pinned against upstream
/// `PlatformDefaultEntities` (camunda/camunda@2dd529bc): an extra grant is an
/// over-privilege and a missing one breaks the role, both seeded once only.
#[test]
fn default_role_grant_sets_match_upstream_exactly() {
    use std::collections::BTreeSet;
    let grants = |role: &str| -> BTreeSet<(String, String, Vec<&'static str>)> {
        default_role_commands()
            .into_iter()
            .filter_map(|c| match c {
                IdentityCommand::CreateAuthorization(s) if s.owner_id == role => {
                    let m = match &s.resource {
                        ResourceMatcher::Any => "*".to_string(),
                        ResourceMatcher::Id(i) => format!("id:{i}"),
                        ResourceMatcher::Property(p) => format!("prop:{p}"),
                    };
                    let mut ps: Vec<_> = s.permissions.iter().map(|p| p.as_str()).collect();
                    ps.sort();
                    Some((s.resource_type.as_str().to_string(), m, ps))
                }
                _ => None,
            })
            .collect()
    };
    let set = |v: &[(&str, &str, &[&'static str])]| -> BTreeSet<_> {
        v.iter()
            .map(|(r, m, p)| {
                let mut p = p.to_vec();
                p.sort();
                (r.to_string(), m.to_string(), p)
            })
            .collect()
    };
    assert_eq!(
        grants(CONNECTORS_ROLE_ID),
        set(&[
            (
                "PROCESS_DEFINITION",
                "*",
                &[
                    "READ_PROCESS_INSTANCE",
                    "READ_PROCESS_DEFINITION",
                    "CREATE_PROCESS_INSTANCE",
                    "UPDATE_PROCESS_INSTANCE"
                ]
            ),
            ("MESSAGE", "*", &["CREATE"]),
            ("DOCUMENT", "*", &["CREATE", "READ", "DELETE"]),
            ("CLUSTER_VARIABLE", "*", &["READ"]),
            ("EXPRESSION", "*", &["EVALUATE"]),
            ("RESOURCE", "*", &["READ"]),
            ("SECRET", "*", &["REVEAL"]),
            ("PROBE", "*", &["ANSWER"]),
        ])
    );
    assert_eq!(
        grants(APP_INTEGRATIONS_ROLE_ID),
        set(&[
            (
                "PROCESS_DEFINITION",
                "*",
                &[
                    "READ_PROCESS_DEFINITION",
                    "CREATE_PROCESS_INSTANCE",
                    "READ_PROCESS_INSTANCE",
                    "UPDATE_PROCESS_INSTANCE",
                    "READ_USER_TASK",
                    "UPDATE_USER_TASK"
                ]
            ),
            ("DOCUMENT", "*", &["CREATE"]),
        ])
    );
    assert_eq!(
        grants(RPA_ROLE_ID),
        set(&[
            ("RESOURCE", "*", &["READ"]),
            ("PROCESS_DEFINITION", "*", &["UPDATE_PROCESS_INSTANCE"]),
        ])
    );
    let tw: &[&'static str] = &["READ", "CLAIM", "COMPLETE"];
    assert_eq!(
        grants(TASK_WORKER_ROLE_ID),
        set(&[
            ("USER_TASK", "prop:assignee", tw),
            ("USER_TASK", "prop:candidateUsers", tw),
            ("USER_TASK", "prop:candidateGroups", tw),
        ])
    );
}

/// #2805: a synced identity state decodes when it is buffered by an
/// internally tagged envelope (the falcon `installDeployment` frame), where
/// serde hands the JSON object keys of `authorizations` over as strings.
/// Before the fix every non-Raft seed or sync carrying an authorization was
/// refused by the receiving peer as a malformed frame.
#[cfg(feature = "serde")]
#[test]
fn identity_state_decodes_inside_an_internally_tagged_envelope() {
    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(tag = "type")]
    enum Envelope {
        Install { records: Vec<IdentityRecord> },
    }
    let mut state = IdentityState::default();
    state.authorizations.insert(
        5,
        Authorization {
            key: 5,
            owner_type: OwnerType::Role,
            owner_id: "admin".into(),
            resource_type: AuthorizationResourceType::ALL[0],
            resource: ResourceMatcher::Any,
            permissions: BTreeSet::new(),
        },
    );
    let wire = serde_json::to_string(&Envelope::Install {
        records: state.sync_records(),
    })
    .expect("encodes");
    let Envelope::Install { records } = serde_json::from_str(&wire).expect("decodes");
    match records.first() {
        Some(IdentityRecord::Synced(decoded)) => {
            assert_eq!(decoded.authorizations, state.authorizations)
        }
        other => panic!("expected a sync, got {other:?}"),
    }
}

/// #3207: the shared multi-tenancy-disabled rule.
#[test]
fn multi_tenancy_disabled_rejection_rule() {
    use super::multi_tenancy_disabled_rejection as r;
    let mut state = IdentityState::default();
    assert_eq!(r(&state, None, "X"), None);
    assert_eq!(r(&state, Some(crate::DEFAULT_TENANT), "X"), None);
    let detail = r(&state, Some("acme"), "Deploy Resources").expect("rejected");
    assert!(detail.contains("multi-tenancy is disabled"), "{detail}");
    assert!(detail.contains("'acme'"), "{detail}");
    state.enforcement.multi_tenancy_checks_enabled = true;
    assert_eq!(r(&state, Some("acme"), "X"), None);
}

/// #3169: `project` folds a command's records into a copy without touching
/// the original, and a rejected command projects nothing.
#[test]
fn project_previews_the_post_command_state_without_committing() {
    let state = IdentityState::default();
    let create = IdentityCommand::CreateGroup {
        group_id: "g".into(),
        name: "G".into(),
        description: "d".repeat(100),
    };
    let projected = state.project(&create, false).expect("accepted");
    assert!(state.groups.is_empty(), "the original is untouched");
    assert_eq!(projected.groups.get("g").map(|g| g.key), Some(Key::MAX));
    assert!(projected.approx_bytes() > state.approx_bytes());
    // A duplicate is rejected exactly as `decide` would reject it.
    assert!(projected.project(&create, false).is_err());
}
