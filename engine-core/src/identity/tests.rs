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
