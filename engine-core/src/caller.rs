//! The authenticated caller of an engine command (#2700, ADR 0071 section 1).
//!
//! The gateway admits a `Principal` through its provider chain and converts it
//! into [`CallerClaims`], the claims map equivalent to Camunda's command
//! authorization (`zeebe/auth/.../Authorization.java`: `authorized_username`,
//! `authorized_client_id`, `authorized_anonymous_user`, `authorized_tenants`,
//! `user_token_claims`, `user_groups_claims`). The claims travel next to the
//! command's `operationReference` through every transport (the local funnel,
//! the Raft envelope, the peer protocol) into the engine, which records them
//! ONCE per command as the command's lead record,
//! [`Event::CallerAttributed`](crate::Event::CallerAttributed), never on the
//! follow-up records. Exporters see that record like any other, which is what
//! the audit log consumes.
//!
//! Nothing here authorizes: this is attribution only. A command without a
//! caller (engine- or cluster-generated, or one journaled before #2700) records
//! nothing, and an old journal decodes unchanged.

use std::collections::BTreeMap;

/// The compact claims map of one command's authenticated caller.
///
/// Every field is optional on the wire (`serde` feature): an empty list, an
/// unset id and a `false` flag are omitted, so a typical caller serializes as
/// one or two short members. The member names are Camunda's claim names, so
/// an exported record reads the same as a Zeebe record's authorization.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CallerClaims {
    /// `authorized_username`: the provider-qualified id of a user principal.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub authorized_username: Option<String>,
    /// `authorized_client_id`: the provider-qualified id of a client principal
    /// (including `loopback` and `anonymous`, ADR 0071).
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub authorized_client_id: Option<String>,
    /// `authorized_anonymous_user`. Nano never sets it (ADR 0071); it exists
    /// so the map is Camunda's, and decodes if a future producer sets it.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub authorized_anonymous_user: bool,
    /// `authorized_tenants`.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub authorized_tenants: Vec<String>,
    /// `user_token_claims`: the verified token claims, already filtered to the
    /// configured allow-list before they reach the engine. Values are the
    /// claims' JSON text, so the engine stays independent of a JSON type.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "BTreeMap::is_empty")
    )]
    pub user_token_claims: BTreeMap<String, String>,
    /// `user_groups_claims`: the token's groups claim.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    pub user_groups_claims: Vec<String>,
    /// Whether the token carried a groups claim at all (#2829). Camunda's
    /// `MembershipStateAdapter.groupIds` uses a present groups claim even when
    /// it is empty and falls back to stored memberships only when it is
    /// absent. An empty `user_groups_claims` alone cannot tell the two apart.
    /// Additive: records written before this field decode as `false`, and a
    /// non-empty `user_groups_claims` always counts as present.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "std::ops::Not::not")
    )]
    pub user_groups_claim_present: bool,
}

impl CallerClaims {
    /// Whether the groups claim was present on the token: flagged present, or
    /// non-empty (a record from before the flag existed).
    pub fn has_groups_claim(&self) -> bool {
        self.user_groups_claim_present || !self.user_groups_claims.is_empty()
    }

    /// A user caller (`authorized_username`).
    pub fn user(id: impl Into<String>) -> Self {
        Self {
            authorized_username: Some(id.into()),
            ..Self::default()
        }
    }

    /// A client caller (`authorized_client_id`).
    pub fn client(id: impl Into<String>) -> Self {
        Self {
            authorized_client_id: Some(id.into()),
            ..Self::default()
        }
    }
}
