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
