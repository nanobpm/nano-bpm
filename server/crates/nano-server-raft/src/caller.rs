//! The authenticated caller of a command (#2700, ADR 0071): the admitted
//! [`Principal`] converted into the engine's [`CallerClaims`] ([`claims_of`]),
//! and the ambient-caller scope (re-exported from
//! [`nano_server_storage::caller_scope`], which documents how the caller
//! reaches the Raft propose, the peer forward and the local engine apply).
//!
//! Across nodes the caller travels explicitly: on the Raft envelope
//! ([`ReplicatedCommand::caller`](crate::raft::ReplicatedCommand::caller)) and
//! on every forwarded peer frame (the
//! [`nano_falcon_protocol::CALLER_MEMBER`]), honoured only on the
//! authenticated cluster channel.

use nano_server_net::security::loopback::EXEMPT_NAME;
use nano_server_net::security::{Principal, PrincipalKind};
pub use nano_server_storage::caller_scope::{
    current, forwarded, ingress, ingress_as, scope, spawn,
};
use nanobpmn_engine_core::CallerClaims;

tokio::task_local! {
    /// Set while a trusted operator action of this node runs (#4092).
    static OPERATOR_ORIGIN: ();
}

/// Runs `f` as a trusted operator action of this node (#4092: a console or
/// debug-endpoint cancellation), so a frame it forwards to a peer carries
/// [`nano_falcon_protocol::OPERATOR_MEMBER`] and the owner exempts it from
/// strict engine enforcement exactly as this node did.
pub async fn operator_origin<F: std::future::Future>(f: F) -> F::Output {
    OPERATOR_ORIGIN.scope((), f).await
}

/// Whether the current task runs inside [`operator_origin`].
pub fn is_operator_origin() -> bool {
    OPERATOR_ORIGIN.try_with(|_| ()).is_ok()
}

/// The token-claim allow-list (`[security.caller-claims] token-claims`).
/// Token claims are persisted in the replicated log, snapshots and exports,
/// so only the claims named here are recorded; the default records none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TokenClaimAllowList(Vec<String>);

impl TokenClaimAllowList {
    pub fn new(names: impl IntoIterator<Item = String>) -> Self {
        Self(names.into_iter().collect())
    }

    /// The forwarded claim names.
    pub fn names(&self) -> &[String] {
        &self.0
    }

    /// Whether the claim `name` is forwarded to the engine.
    pub fn forwards(&self, name: &str) -> bool {
        self.0.iter().any(|n| n == name)
    }
}

/// The provider name of a principal admitted by the cluster secret (a peer
/// node): it is node-to-node admission, never a caller.
const CLUSTER_PROVIDER: &str = nano_server_net::secret::CLUSTER_PROVIDER_NAME;

/// Converts the principal the gateway admitted into the engine's claims map
/// (ADR 0071 section 1). Exactly one identity claim is set, from the
/// principal's kind, and its value is the principal's engine identity id
/// ([`Principal::engine_id`]: the bare username for `basic`, else the
/// provider-qualified id):
///
/// * a `User` gets `authorized_username`;
/// * a `Client` and the `loopback` principal get `authorized_client_id`;
/// * the `none` provider's `anonymous` principal gets the client id
///   `anonymous` (never `authorized_anonymous_user`, which in Camunda bypasses
///   authorization);
/// * the exempt-path, metrics and cluster-peer principals are not callers:
///   `None` (the cluster channel carries the original caller on the frame).
///
/// `user_groups_claims` is the OIDC groups claim only, and
/// `user_token_claims` is the OIDC token's claims filtered to `allow`.
/// `authorized_tenants` stays empty: ADR 0071 resolves tenant memberships
/// from engine state, never from the principal.
pub fn claims_of(principal: &Principal, allow: &TokenClaimAllowList) -> Option<CallerClaims> {
    if principal.provider == EXEMPT_NAME
        || principal.provider == CLUSTER_PROVIDER
        || principal.id == "metrics"
    {
        return None;
    }
    let id = principal.engine_id();
    let mut claims = match principal.kind {
        PrincipalKind::User => CallerClaims::user(id),
        PrincipalKind::Client | PrincipalKind::Loopback => CallerClaims::client(id),
        PrincipalKind::Anonymous if principal.id == "anonymous" => CallerClaims::client(id),
        PrincipalKind::Anonymous => return None,
    };
    let is_oidc = principal
        .namespace
        .as_deref()
        .is_some_and(|ns| ns.starts_with("oidc"));
    if is_oidc {
        claims.user_groups_claims = principal.groups.clone();
        claims.user_groups_claim_present = principal.groups_claim_present;
        for name in &allow.0 {
            if let Some(value) = principal.claims.get(name) {
                claims
                    .user_token_claims
                    .insert(name.clone(), value.to_string());
            }
        }
    }
    Some(claims)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn operator_origin_is_scoped_to_its_future() {
        assert!(!is_operator_origin());
        assert!(operator_origin(async { is_operator_origin() }).await);
        assert!(!is_operator_origin());
    }

    fn oidc_user() -> Principal {
        let mut p =
            Principal::new("alice", PrincipalKind::User, "oidc").with_namespace("oidc:corp");
        p.groups = vec!["ops".into()];
        p.groups_claim_present = true;
        p.tenants = vec!["t1".into()];
        p.claims.insert("dept".into(), serde_json::json!("eng"));
        p.claims.insert("secret".into(), serde_json::json!("x"));
        p
    }

    /// #2829: an explicit empty groups claim stays present, so the
    /// collector does not fall back to stored memberships; an absent one
    /// does not.
    #[test]
    fn an_explicit_empty_groups_claim_stays_present() {
        let mut p = oidc_user();
        p.groups = Vec::new();
        let c = claims_of(&p, &TokenClaimAllowList::default()).unwrap();
        assert!(c.user_groups_claims.is_empty());
        assert!(c.has_groups_claim());
        p.groups_claim_present = false;
        let c = claims_of(&p, &TokenClaimAllowList::default()).unwrap();
        assert!(!c.has_groups_claim());
    }

    #[test]
    fn a_user_gets_only_the_username_claim() {
        let c = claims_of(&oidc_user(), &TokenClaimAllowList::default()).unwrap();
        assert_eq!(c.authorized_username.as_deref(), Some("oidc:corp:alice"));
        assert_eq!(c.authorized_client_id, None);
        assert!(!c.authorized_anonymous_user);
        assert_eq!(c.user_groups_claims, vec!["ops".to_string()]);
        // Tenants come from engine state, never the principal (ADR 0071).
        assert!(c.authorized_tenants.is_empty());
    }

    /// #2702: a Basic user is its bare username, as in Camunda, so a user
    /// created over REST as `alice` is the Basic caller `alice`.
    #[test]
    fn a_basic_user_is_its_bare_username() {
        let p = Principal::new("alice", PrincipalKind::User, "basic");
        let c = claims_of(&p, &TokenClaimAllowList::default()).unwrap();
        assert_eq!(c.authorized_username.as_deref(), Some("alice"));
    }

    #[test]
    fn token_claims_are_filtered_to_the_allow_list() {
        let none = claims_of(&oidc_user(), &TokenClaimAllowList::default()).unwrap();
        assert!(
            none.user_token_claims.is_empty(),
            "default records no claim"
        );
        let allow = TokenClaimAllowList::new(["dept".to_string(), "absent".to_string()]);
        let c = claims_of(&oidc_user(), &allow).unwrap();
        assert_eq!(
            c.user_token_claims.into_iter().collect::<Vec<_>>(),
            vec![("dept".to_string(), "\"eng\"".to_string())]
        );
    }

    #[test]
    fn clients_loopback_and_anonymous_get_a_client_id() {
        let mut st =
            Principal::new("ci", PrincipalKind::Client, "static-tokens").with_namespace("static");
        st.groups = vec!["file-group".into()];
        let c = claims_of(&st, &TokenClaimAllowList::default()).unwrap();
        assert_eq!(c.authorized_client_id.as_deref(), Some("static:ci"));
        assert_eq!(c.authorized_username, None);
        assert!(
            c.user_groups_claims.is_empty(),
            "file groups are not claims"
        );

        let lo = Principal::builtin("loopback", PrincipalKind::Loopback, "loopback");
        let c = claims_of(&lo, &TokenClaimAllowList::default()).unwrap();
        assert_eq!(c.authorized_client_id.as_deref(), Some("loopback"));

        let anon = Principal::builtin("anonymous", PrincipalKind::Anonymous, "none");
        let c = claims_of(&anon, &TokenClaimAllowList::default()).unwrap();
        assert_eq!(c.authorized_client_id.as_deref(), Some("anonymous"));
        assert!(!c.authorized_anonymous_user, "Nano never sets it");
    }

    #[test]
    fn exempt_metrics_and_cluster_peers_are_not_callers() {
        let exempt = Principal::builtin("anonymous", PrincipalKind::Anonymous, EXEMPT_NAME);
        assert_eq!(claims_of(&exempt, &TokenClaimAllowList::default()), None);
        let metrics = Principal::builtin("metrics", PrincipalKind::Anonymous, "metrics-exempt");
        assert_eq!(claims_of(&metrics, &TokenClaimAllowList::default()), None);
        let peer = Principal::new("node-2", PrincipalKind::Client, CLUSTER_PROVIDER);
        assert_eq!(claims_of(&peer, &TokenClaimAllowList::default()), None);
    }
}
