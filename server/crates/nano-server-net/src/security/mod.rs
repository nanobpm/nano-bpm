//! The pluggable security provider layer (epic #2533).
//!
//! Authentication is an ordered chain of [`AuthProvider`]s. Each provider looks
//! at a transport-neutral [`RequestParts`] and either
//!
//! - returns `None`: not its credential type, so the next provider is asked;
//! - returns `Some(Ok(principal))`: authenticated, the chain stops;
//! - returns `Some(Err(e))`: its credential type but invalid, so the request is
//!   rejected and no later provider is asked (no fall-through).
//!
//! The chain decision itself is a pure, total kernel ([`chain::decide`]) over
//! dense verdicts, so it can be proven (AGENTS.md "Write Provable Code").
//!
//! This crate is a low-level leaf: nothing here knows REST routes or Falcon
//! frames. The server binary maps routes and frames to [`authz::Action`] /
//! [`authz::Resource`] and installs the single choke point.
//!
//! ## The plug-in seam
//!
//! [`config`] only parses and validates the *shape* of every key. Each feature
//! module owns a constructor
//! `from_config(section, &WatchedFileFactory) -> Result<Option<Arc<..>>, ConfigError>`
//! ([`static_tokens::from_config`], [`oidc::from_config`], [`basic::from_config`],
//! [`client_cert::from_config`],
//! [`authorizer::from_config`], [`crate::secret::ClusterSecretSet::from_config`],
//! [`crate::cluster_tls::from_config`]). The [`registry`], the gate and the
//! config loader call those constructors unchanged; a feature is switched on by
//! filling in its module's constructor, nowhere else.

pub mod app_origin;
pub mod authorizer;
pub mod authorizer_kernel;
pub mod authz;
pub mod basic;
pub mod chain;
pub mod client_cert;
pub mod config;
pub mod console_login;
pub mod gate;
pub mod loopback;
pub mod metrics;
pub mod none;
pub mod oidc;
pub mod registry;
pub mod reload;
pub mod session;
pub mod static_tokens;

use std::net::IpAddr;

use axum::http::HeaderMap;
pub use chain::{ChainOutcome, ProviderChain};
pub use config::ConfigError;
pub use reload::{WatchedFile, WatchedFileFactory};

/// The transport-neutral view of one request (REST call or Falcon WebSocket
/// upgrade) that providers authenticate.
#[derive(Debug, Clone, Copy)]
pub struct RequestParts<'a> {
    /// All request headers (`Authorization`, `Host`, `Origin`, forwarding
    /// headers, the cluster-secret header, ...).
    pub headers: &'a HeaderMap,
    /// The TCP peer, `None` when unknown (fail closed: never loopback).
    pub peer: Option<IpAddr>,
    /// Whether `peer` is a loopback address ([`crate::remote_auth::ip_is_loopback`]).
    pub peer_is_loopback: bool,
    /// The request path (used by path-scoped providers such as the cluster
    /// secret, which only authenticates `/cluster`).
    pub path: &'a str,
    /// The request URI's authority (HTTP/2 `:authority`, absolute-form target).
    pub uri_authority: Option<&'a str>,
    /// The request method, when the caller knows it (the gate layer always
    /// sets it via [`RequestParts::with_method`]). `None` fails closed for
    /// method-scoped exemptions such as the app-view agentic WebSocket.
    pub method: Option<&'a axum::http::Method>,
    /// The DER leaf of the client certificate verified at this connection's
    /// TLS handshake (#2630), `None` on plaintext or when none was presented.
    pub client_cert: Option<&'a [u8]>,
    /// The console session the login layer captured for this request (the
    /// key of its [`session::SessionHandle`], the connection's revocation
    /// handle), `None` when none was captured. A session-derived provider
    /// admits only under this exact session, so the principal it admits and
    /// the handle that revokes the connection always name one session.
    pub pinned_session: Option<session::SessionKey>,
}

impl<'a> RequestParts<'a> {
    /// Builds the parts, deriving the loopback flag from `peer`.
    pub fn new(
        headers: &'a HeaderMap,
        peer: Option<IpAddr>,
        path: &'a str,
        uri_authority: Option<&'a str>,
    ) -> Self {
        Self {
            headers,
            peer,
            peer_is_loopback: peer.is_some_and(crate::remote_auth::ip_is_loopback),
            path,
            uri_authority,
            method: None,
            client_cert: None,
            pinned_session: None,
        }
    }

    /// The same parts, carrying the connection's verified client certificate.
    pub fn with_client_cert(mut self, der: &'a [u8]) -> Self {
        self.client_cert = Some(der);
        self
    }

    /// The same parts, pinned to the captured console session `key`.
    pub fn with_pinned_session(mut self, key: Option<session::SessionKey>) -> Self {
        self.pinned_session = key;
        self
    }

    /// The same parts, carrying the request `method`.
    pub fn with_method(mut self, method: &'a axum::http::Method) -> Self {
        self.method = Some(method);
        self
    }

    /// The `Authorization` header value, if present and valid UTF-8.
    pub fn authorization(&self) -> Option<&'a str> {
        self.headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
    }

    /// The token of an `Authorization: Bearer <token>` header (scheme
    /// case-insensitive, separated from the token by any ASCII whitespace).
    /// `Some("")` when the scheme is Bearer but the token is missing, or when
    /// the header is present but unreadable (not visible ASCII/UTF-8), so
    /// callers reject it as malformed rather than abstaining; `None` only
    /// when the header is absent or carries another scheme.
    pub fn bearer(&self) -> Option<&'a str> {
        let raw = self.headers.get(axum::http::header::AUTHORIZATION)?;
        let Ok(value) = raw.to_str() else {
            return Some("");
        };
        let value = value.trim();
        let (scheme, rest) = value
            .split_once(|c: char| c.is_ascii_whitespace())
            .unwrap_or((value, ""));
        scheme.eq_ignore_ascii_case("bearer").then(|| rest.trim())
    }
}

/// What kind of caller a [`Principal`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrincipalKind {
    /// A same-host caller admitted by the loopback exemption.
    Loopback,
    /// A machine client (static token, OIDC client credentials, cluster peer).
    Client,
    /// A human user (Basic, OIDC user token).
    User,
    /// No identity (an exempt path, or the explicit `none` provider).
    Anonymous,
}

impl PrincipalKind {
    /// Stable lower-case label for logs and metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Loopback => "loopback",
            Self::Client => "client",
            Self::User => "user",
            Self::Anonymous => "anonymous",
        }
    }
}

/// An authenticated caller. Carried in the request extensions (REST) and for
/// the lifetime of a Falcon session.
#[derive(Debug, Clone, PartialEq)]
pub struct Principal {
    /// Token name, username, OIDC `sub` / client id.
    pub id: String,
    pub kind: PrincipalKind,
    /// Name of the provider that authenticated it.
    pub provider: String,
    /// The identity namespace that qualifies [`Self::id`] for authorization
    /// (`static`, `basic`, `oidc:<issuer-name>`, …). `None` only for the
    /// built-in principals ([`RESERVED_PRINCIPAL_IDS`]), whose id is used
    /// as-is. See [`Self::qualified_id`].
    pub namespace: Option<String>,
    pub groups: Vec<String>,
    /// Whether the token carried the configured groups claim at all (#2829).
    /// Camunda uses a present groups claim even when it is empty, and falls
    /// back to stored memberships only when it is absent, so an explicit
    /// `[]` must stay distinguishable from no claim.
    pub groups_claim_present: bool,
    pub tenants: Vec<String>,
    pub claims: serde_json::Map<String, serde_json::Value>,
}

/// Ids of the built-in principals (minted by the server itself, never from an
/// external credential). A grant may name them unqualified; an external
/// identity carrying one of these ids is rejected at authentication
/// ([`ProviderChain::authenticate`]), so it can never be confused with them.
pub const RESERVED_PRINCIPAL_IDS: [&str; 3] = ["loopback", "anonymous", "metrics"];

impl Principal {
    /// An externally authenticated principal with no groups, tenants or
    /// claims. Its namespace defaults to the provider name (fail closed: it
    /// is always qualified); use [`Self::with_namespace`] to refine it.
    pub fn new(id: impl Into<String>, kind: PrincipalKind, provider: impl Into<String>) -> Self {
        let provider = provider.into();
        Self {
            id: id.into(),
            kind,
            namespace: Some(provider.clone()),
            provider,
            groups: Vec::new(),
            groups_claim_present: false,
            tenants: Vec::new(),
            claims: serde_json::Map::new(),
        }
    }

    /// A built-in principal (loopback, anonymous, …): no namespace, so its
    /// [`Self::qualified_id`] is the bare reserved id.
    pub fn builtin(id: &'static str, kind: PrincipalKind, provider: impl Into<String>) -> Self {
        let mut p = Self::new(id, kind, provider);
        p.namespace = None;
        p
    }

    /// Sets the identity namespace (e.g. `oidc:<issuer-name>`).
    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }

    /// The provider-qualified id that `owner-type = "principal"` grants match:
    /// `<namespace>:<id>` (e.g. `oidc:corp:alice`, `basic:alice`,
    /// `static:ci`), or the bare id for a built-in principal.
    pub fn qualified_id(&self) -> String {
        match &self.namespace {
            Some(ns) => format!("{ns}:{}", self.id),
            None => self.id.clone(),
        }
    }

    /// The id this principal has in the engine's identity store and its
    /// authorization lookups: [`engine_identity_id`] of [`Self::qualified_id`].
    pub fn engine_id(&self) -> String {
        engine_identity_id(&self.qualified_id()).to_string()
    }

    /// An external principal whose id collides with a reserved built-in id.
    pub fn claims_reserved_id(&self) -> bool {
        self.namespace.is_some() && RESERVED_PRINCIPAL_IDS.contains(&self.id.as_str())
    }
}

/// Why a provider rejected its credential. A bounded set, so it is safe as a
/// metric label; it never carries the credential.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AuthFailureReason {
    /// No credential was presented (no provider recognised the request).
    MissingCredential,
    /// The credential is well formed but does not match.
    InvalidCredential,
    /// The credential could not be parsed.
    Malformed,
    /// The credential has expired (or is not yet valid).
    Expired,
    /// The token's audience is not accepted.
    WrongAudience,
    /// The token's issuer is not configured.
    UnknownIssuer,
    /// The token's signing key is unknown (after a refetch).
    UnknownKey,
    /// The provider could not reach a dependency (e.g. a JWKS endpoint).
    Unavailable,
}

impl AuthFailureReason {
    /// Every reason, for exhaustive metric families and tests.
    pub const ALL: [Self; 8] = [
        Self::MissingCredential,
        Self::InvalidCredential,
        Self::Malformed,
        Self::Expired,
        Self::WrongAudience,
        Self::UnknownIssuer,
        Self::UnknownKey,
        Self::Unavailable,
    ];

    /// Stable snake-case label for logs and metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MissingCredential => "missing_credential",
            Self::InvalidCredential => "invalid_credential",
            Self::Malformed => "malformed",
            Self::Expired => "expired",
            Self::WrongAudience => "wrong_audience",
            Self::UnknownIssuer => "unknown_issuer",
            Self::UnknownKey => "unknown_key",
            Self::Unavailable => "unavailable",
        }
    }
}

/// A typed authentication failure. Never carries the presented secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthError {
    /// The provider that rejected (or `"chain"` when nobody recognised it).
    pub provider: String,
    pub reason: AuthFailureReason,
}

impl AuthError {
    pub fn new(provider: impl Into<String>, reason: AuthFailureReason) -> Self {
        Self {
            provider: provider.into(),
            reason,
        }
    }
}

impl std::fmt::Display for AuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "authentication failed ({}: {})",
            self.provider,
            self.reason.as_str()
        )
    }
}

impl std::error::Error for AuthError {}

/// One authentication mechanism in the chain.
pub trait AuthProvider: Send + Sync {
    /// The provider name (`loopback`, `static-tokens`, `oidc`, ...).
    fn name(&self) -> &str;
    /// `None`: not my credential type. `Some(Err)`: mine, invalid — reject.
    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>>;
    /// Whether this provider can authenticate callers from beyond this host.
    /// A non-loopback bind refuses to start unless at least one provider in
    /// the chain does (fail closed). Path- or peer-scoped providers (loopback,
    /// exempt paths, the cluster secret) return `false`.
    fn serves_remote(&self) -> bool {
        true
    }
    /// The `WWW-Authenticate` challenge this provider advertises on a `401`
    /// (e.g. `Basic realm="nano"`), if any.
    fn challenge(&self) -> Option<&'static str> {
        None
    }
    /// Whether authenticating `req` may be CPU-expensive (a password hash
    /// verification). The gate then runs the check off the async workers on a
    /// bounded blocking pool.
    fn is_expensive(&self, _req: &RequestParts<'_>) -> bool {
        false
    }
    /// Whether [`Self::authenticate`] would decide `req` (return `Some`),
    /// answered WITHOUT verifying the credential. The chain's cost preflight
    /// uses it so a credential is never verified twice per request. The
    /// default runs `authenticate`, which is only correct for providers whose
    /// check is cheap and side-effect free; a provider that verifies
    /// signatures or hashes must override it with its routing decision alone.
    fn claims(&self, req: &RequestParts<'_>) -> bool {
        self.authenticate(req).is_some()
    }
}

/// The namespace prefix of a `basic` provider principal's qualified id.
const BASIC_PREFIX: &str = "basic:";

/// Maps a provider-qualified principal id to its engine identity id, the one
/// canonical mapping (ADR 0071). Camunda keys users by the bare username
/// (`BasicCamundaUserService` resolves `/me` by the authenticated username),
/// so a `basic:<name>` principal is the user `<name>`: a user created over
/// REST as `alice` is the Basic caller `alice`. Every other id (OIDC, static
/// tokens, built-ins) stays provider-qualified; `basic:` with an empty name
/// is returned unchanged (it never names a user).
pub fn engine_identity_id(qualified: &str) -> &str {
    match qualified.strip_prefix(BASIC_PREFIX) {
        Some(name) if !name.is_empty() => name,
        _ => qualified,
    }
}

#[cfg(test)]
mod engine_identity_id_tests {
    use super::*;

    #[test]
    fn only_basic_principals_are_unqualified() {
        assert_eq!(engine_identity_id("basic:alice"), "alice");
        assert_eq!(engine_identity_id("basic:"), "basic:");
        assert_eq!(engine_identity_id("oidc:corp:alice"), "oidc:corp:alice");
        assert_eq!(engine_identity_id("static:ci"), "static:ci");
        assert_eq!(engine_identity_id("anonymous"), "anonymous");
        let p = Principal::new("alice", PrincipalKind::User, basic::NAME).with_namespace("basic");
        assert_eq!(p.engine_id(), "alice");
    }
}
