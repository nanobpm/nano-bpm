//! The typed security / cluster configuration schema (epic #2533).
//!
//! This module ONLY parses and validates the *shape* of every key: types,
//! required fields and enum values (unknown keys are rejected, so a typo is a
//! startup error rather than a silently ignored setting). It never rejects a
//! key as "not implemented": that decision belongs to the module that owns the
//! feature, through its `from_config` constructor (see [`super`]).
//!
//! ```toml
//! [security]
//! providers = ["loopback", "static-tokens", "oidc"]
//!
//! [security.static-tokens]
//! file = "/etc/nano/tokens.toml"
//!
//! [[security.oidc]]
//! name = "corp"
//! issuer = "https://idp.example.com/realms/x"
//! audiences = ["nano-api"]
//! client-id-claim = "azp"
//! groups-claim = "groups"
//!
//! [security.basic]
//! file = "/etc/nano/users.toml"
//!
//! [security.client-cert]
//! identity = "san-uri"  # "san-uri" (default) | "san-dns" | "cn"
//!
//! [security.authorizations]
//! enabled = true
//! multi-tenancy-checks-enabled = false
//! [[security.authorizations.grants]]
//! owner-type = "group"
//! owner-id = "ops"
//! resource-type = "PROCESS_INSTANCE"
//! resource-ids = ["*"]
//! permissions = ["READ", "CREATE_PROCESS_INSTANCE"]
//!
//! [security.metrics]
//! exempt = false
//!
//! [cluster.secret]
//! file = "/etc/nano/cluster-secret.toml"
//!
//! [cluster.mtls]
//! mode = "files"        # "auto" (default with peers) | "files" | "off"
//! cert = "/etc/nano/node.pem"
//! key = "/etc/nano/node.key"
//! ca = "/etc/nano/ca.pem"
//! ```

use std::path::PathBuf;

use serde::Deserialize;

use super::authz::{Action, ResourceType};

/// Why the security configuration cannot be used. Never carries secret values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// A present section/key whose feature this build does not implement yet.
    /// Carries the dotted key, e.g. `security.oidc`.
    NotYetSupported(&'static str),
    /// A well-typed but invalid value (message names the key, never a secret).
    Invalid(String),
    /// A referenced file could not be read or parsed (no contents included).
    File { path: PathBuf, detail: String },
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotYetSupported(key) => write!(
                f,
                "configuration key `{key}` is not yet supported by this build; remove it"
            ),
            Self::Invalid(msg) => f.write_str(msg),
            Self::File { path, detail } => {
                write!(f, "cannot load {}: {detail}", path.display())
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// The whole security config file.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct FileConfig {
    #[serde(default)]
    pub security: SecurityConfig,
    #[serde(default)]
    pub cluster: ClusterConfig,
    #[serde(default)]
    pub server: ServerSection,
}

/// A provider name in `[security] providers`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderName {
    Loopback,
    StaticTokens,
    Oidc,
    Basic,
    /// A verified client certificate on the public TLS listener (#2630).
    ClientCert,
    None,
}

impl ProviderName {
    pub const ALL: [Self; 6] = [
        Self::Loopback,
        Self::StaticTokens,
        Self::Oidc,
        Self::Basic,
        Self::ClientCert,
        Self::None,
    ];

    /// The configuration spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Loopback => "loopback",
            Self::StaticTokens => "static-tokens",
            Self::Oidc => "oidc",
            Self::Basic => "basic",
            Self::ClientCert => "client-cert",
            Self::None => "none",
        }
    }
}

/// The provider order used when `[security] providers` is absent: today's
/// behaviour (loopback exemption, then the single API token).
pub const DEFAULT_PROVIDERS: [ProviderName; 2] =
    [ProviderName::Loopback, ProviderName::StaticTokens];

/// `[security]`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct SecurityConfig {
    /// The ordered chain. `None` = [`DEFAULT_PROVIDERS`].
    #[serde(default)]
    pub providers: Option<Vec<ProviderName>>,
    #[serde(default)]
    pub static_tokens: StaticTokensSection,
    #[serde(default)]
    pub oidc: Vec<OidcIssuerSection>,
    #[serde(default)]
    pub basic: BasicSection,
    #[serde(default)]
    pub client_cert: ClientCertSection,
    #[serde(default)]
    pub authorizations: AuthorizationsSection,
    #[serde(default)]
    pub engine_enforcement: EngineEnforcementSection,
    #[serde(default)]
    pub metrics: MetricsSection,
    #[serde(default)]
    pub initialization: InitializationSection,
    #[serde(default)]
    pub caller_claims: CallerClaimsSection,
    #[serde(default)]
    pub console: ConsoleSection,
}

/// `[security.console]` (#2706): the console login sessions.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ConsoleSection {
    /// Longest lifetime of a console session, in seconds (default 8 hours).
    /// A Basic login session lasts this long; an OIDC session ends at its ID
    /// token's `exp`, or after this, whichever is first.
    #[serde(default)]
    pub session_ttl_secs: Option<u64>,
    /// A separate origin (`https://apps.example.com`) that embedded app UIs
    /// are served from (#2854), so app JavaScript never runs with the
    /// console session. Unset: app UIs share the console origin.
    #[serde(default)]
    pub app_origin: Option<String>,
    /// The one console origin (`https://console.example.com`) allowed to
    /// open app UIs on `app-origin` (#3747). The app origin holds one
    /// credential cookie per browser, so only one console hostname may hand
    /// off to it; a handoff started from any other console hostname is
    /// refused. Unset: the first console hostname to complete a handoff
    /// start is pinned until the gateway restarts. Needs `app-origin`.
    #[serde(default)]
    pub console_origin: Option<String>,
}

/// `[security.oidc.console-login]` (#2706): marks its issuer as the
/// console's login provider (authorization-code flow with PKCE).
#[derive(Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ConsoleLoginSection {
    /// The OAuth2 client the console signs in as (the ID token's audience).
    pub client_id: String,
    /// The client secret, for a confidential client. Omit for a public client
    /// (PKCE alone).
    #[serde(default)]
    pub client_secret: Option<String>,
    /// The redirect URI registered at the IdP. Default:
    /// `<scheme>://<Host>/console/auth/oidc/callback` of the login request
    /// (`http` only for a loopback host).
    #[serde(default)]
    pub redirect_uri: Option<String>,
    /// Requested scopes (default `openid profile email`; `openid` is always
    /// added).
    #[serde(default)]
    pub scopes: Vec<String>,
    /// Overrides the discovered `authorization_endpoint`.
    #[serde(default)]
    pub authorization_endpoint: Option<String>,
    /// Overrides the discovered `token_endpoint`.
    #[serde(default)]
    pub token_endpoint: Option<String>,
}

impl std::fmt::Debug for ConsoleLoginSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsoleLoginSection")
            .field("client_id", &self.client_id)
            .field("redirect_uri", &self.redirect_uri)
            .field("scopes", &self.scopes)
            .finish_non_exhaustive()
    }
}

/// `[security.caller-claims]` (#2700): what of the caller's verified token
/// claims is recorded with each engine command (`user_token_claims`, ADR
/// 0071). Token claims are copied into the replicated log, every snapshot and
/// every export, so nothing is recorded unless allow-listed here.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct CallerClaimsSection {
    /// Top-level token claim names recorded verbatim. Default empty: no token
    /// claim is persisted.
    #[serde(default)]
    pub token_claims: Vec<String>,
}

impl SecurityConfig {
    /// The effective provider order.
    pub fn provider_order(&self) -> Vec<ProviderName> {
        self.providers
            .clone()
            .unwrap_or_else(|| DEFAULT_PROVIDERS.to_vec())
    }
}

/// `[security.static-tokens]`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct StaticTokensSection {
    /// A hot-reloaded TOML file of `[[token]]` entries.
    #[serde(default)]
    pub file: Option<PathBuf>,
}

/// One `[[security.oidc]]` issuer.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct OidcIssuerSection {
    pub name: String,
    pub issuer: String,
    #[serde(default)]
    pub audiences: Vec<String>,
    #[serde(default)]
    pub client_id_claim: Option<String>,
    #[serde(default)]
    pub groups_claim: Option<String>,
    #[serde(default)]
    pub username_claim: Option<String>,
    #[serde(default)]
    pub prefer_username_claim: Option<bool>,
    #[serde(default)]
    pub jwks_uri: Option<String>,
    #[serde(default)]
    pub additional_jwks_uris: Vec<String>,
    /// Present: this issuer is the console's login provider (#2706).
    #[serde(default)]
    pub console_login: Option<ConsoleLoginSection>,
}

/// `[security.basic]`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct BasicSection {
    /// A hot-reloaded TOML file of `[[user]]` entries.
    #[serde(default)]
    pub file: Option<PathBuf>,
}

/// `[security.client-cert]` (#2630): how a verified client certificate on
/// the public TLS listener maps to a principal.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ClientCertSection {
    /// Which field of the leaf certificate names the principal. Default
    /// `san-uri`.
    #[serde(default)]
    pub identity: Option<CertIdentitySource>,
}

/// The leaf-certificate field a `client-cert` principal id is read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CertIdentitySource {
    /// The URI subject alternative name (e.g. a SPIFFE id).
    #[default]
    SanUri,
    /// The DNS subject alternative name.
    SanDns,
    /// The subject common name.
    Cn,
}

/// `[security.authorizations]`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct AuthorizationsSection {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub multi_tenancy_checks_enabled: bool,
    #[serde(default)]
    pub grants: Vec<GrantSection>,
}

/// `[security.engine-enforcement]` (#4083): turns on authorization
/// enforcement in the engine (the replicated policy of #2827), separately
/// from `[security.authorizations] enabled`, which controls the gateway.
/// The engine policy only rolls forward: once enabled it cannot be switched
/// off, so it is never enabled implicitly (an upgrade alone changes
/// nothing). `NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT` overrides it.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct EngineEnforcementSection {
    /// Absent (the default): the policy is left as it is. `true`: the
    /// partition 0 leader enables enforcement at start-up. `false`: an
    /// already-enforcing cluster is reported, since it cannot be undone.
    #[serde(default)]
    pub enabled: Option<bool>,
    /// Strict mode (#4092), off by default: until the policy is in force on
    /// every partition this node hosts, refuse ordinary client writes `503`
    /// (identity set-up, reads, operator and cluster traffic still pass).
    /// Requires `enabled = true`.
    /// `NANOBPMN_ENGINE_AUTHORIZATION_ENFORCEMENT_STRICT` overrides it.
    #[serde(default)]
    pub strict: Option<bool>,
}

/// Who a grant is given to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OwnerType {
    Principal,
    Group,
    Tenant,
}

/// One `[[security.authorizations.grants]]` entry.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct GrantSection {
    pub owner_type: OwnerType,
    pub owner_id: String,
    pub resource_type: ResourceType,
    /// Resource ids the grant covers; `"*"` (or empty) = all.
    #[serde(default)]
    pub resource_ids: Vec<String>,
    pub permissions: Vec<Action>,
}

/// `[security.initialization]` (ADR 0071, #2701): the equivalent of
/// Camunda's `camunda.security.initialization`. On the first start of a
/// cluster whose identity state is absent, partition 0 writes the default
/// tenant, Camunda's default roles, the entries below, and a migration of
/// `[[security.authorizations.grants]]`, the basic users file and the static
/// token file's groups and tenants, as replicated engine state.
///
/// Off by default (`enabled = false`): the files and grants stay the
/// management surface, as today, until the release that moves enforcement
/// into the engine turns it on (ADR 0071 §3, slice F).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct InitializationSection {
    #[serde(default)]
    pub enabled: bool,
    /// Provider-qualified principals (`basic:alice`, `static:ci`,
    /// `oidc:<issuer>:<id>`) that join the built-in `admin` role. Required:
    /// initialization fails closed when it is empty.
    #[serde(default)]
    pub admins: Vec<String>,
    #[serde(default)]
    pub users: Vec<InitialUserSection>,
    #[serde(default)]
    pub mapping_rules: Vec<InitialMappingRuleSection>,
    /// Extra role memberships (`admin` members come from `admins`).
    #[serde(default)]
    pub role_memberships: Vec<InitialRoleMembershipSection>,
}

/// One `[[security.initialization.users]]` entry. Exactly one of `password`
/// (hashed with argon2id at startup, never stored) or `password-hash` (an
/// argon2id PHC string) is required.
#[derive(Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct InitialUserSection {
    pub username: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub email: String,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub password_hash: Option<String>,
}

/// Never prints the password or its hash.
impl std::fmt::Debug for InitialUserSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InitialUserSection")
            .field("username", &self.username)
            .field("name", &self.name)
            .field("email", &self.email)
            .finish_non_exhaustive()
    }
}

/// One `[[security.initialization.mapping-rules]]` entry.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct InitialMappingRuleSection {
    pub mapping_rule_id: String,
    #[serde(default)]
    pub name: String,
    pub claim_name: String,
    pub claim_value: String,
}

/// One `[[security.initialization.role-memberships]]` entry: a
/// provider-qualified principal, a group (`group:<id>`) or a mapping rule
/// (`mapping-rule:<id>`) in role `role-id`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct InitialRoleMembershipSection {
    pub role_id: String,
    pub member: String,
}

/// `[security.metrics]`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct MetricsSection {
    /// Serve `/metrics` to remote scrapers without authentication. Default
    /// `false` (today's behaviour: `/metrics` needs a credential remotely).
    #[serde(default)]
    pub exempt: bool,
}

/// `[cluster]`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ClusterConfig {
    #[serde(default)]
    pub secret: ClusterSecretSection,
    #[serde(default)]
    pub mtls: ClusterMtlsSection,
}

/// `[cluster.secret]`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ClusterSecretSection {
    /// A hot-reloaded file holding the `current` (and optional `next`) secret.
    #[serde(default)]
    pub file: Option<PathBuf>,
}

/// `[cluster.mtls] mode` (issue #2575); `NANOBPMN_CLUSTER_TLS` is its env
/// shorthand.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ClusterMtlsMode {
    /// Mutual TLS with a CA derived from the cluster secret (the default when
    /// the node has peers).
    Auto,
    /// Mutual TLS from operator-supplied PEM files (`cert`, `key`, `ca`).
    Files,
    /// Plaintext peer links: the explicit escape hatch (loud startup warning).
    Off,
}

/// `[cluster.mtls]`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ClusterMtlsSection {
    /// The transport mode. Absent = the env shorthand, else the default
    /// (`files` when certificate files are set, `auto` with peers).
    #[serde(default)]
    pub mode: Option<ClusterMtlsMode>,
    /// Legacy switch from PR 2567: `true` is `mode = "files"`.
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub cert: Option<PathBuf>,
    #[serde(default)]
    pub key: Option<PathBuf>,
    #[serde(default)]
    pub ca: Option<PathBuf>,
}

/// `[server]`: the public client-facing listener (issue #2627).
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ServerSection {
    #[serde(default)]
    pub tls: ServerTlsSection,
}

/// `[server.tls]`: native TLS on the public listener (REST, Falcon `wss://`,
/// MCP, console). Off unless `cert` and `key` are set.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ServerTlsSection {
    #[serde(default)]
    pub cert: Option<PathBuf>,
    #[serde(default)]
    pub key: Option<PathBuf>,
    /// PEM CA bundle client certificates are verified against.
    #[serde(default)]
    pub client_ca: Option<PathBuf>,
    /// `optional` (default when `client-ca` is set) or `required`.
    #[serde(default)]
    pub client_auth: Option<ClientAuthMode>,
}

/// Whether the public listener demands a client certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ClientAuthMode {
    /// A client may present a certificate (it must verify if it does).
    Optional,
    /// A client without a valid certificate is refused at the handshake.
    Required,
}

impl ClientAuthMode {
    /// Parses the configuration spelling.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "optional" => Some(Self::Optional),
            "required" => Some(Self::Required),
            _ => None,
        }
    }
}

impl FileConfig {
    /// Shape checks serde cannot express: no duplicate provider in the chain,
    /// unique non-empty OIDC names and issuers.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if let Some(list) = &self.security.providers {
            for (i, p) in list.iter().enumerate() {
                if list.iter().skip(i + 1).any(|q| q == p) {
                    return Err(ConfigError::Invalid(format!(
                        "`security.providers` lists `{}` more than once",
                        p.as_str()
                    )));
                }
            }
        }
        for (i, o) in self.security.oidc.iter().enumerate() {
            if o.name.trim().is_empty() || o.issuer.trim().is_empty() {
                return Err(ConfigError::Invalid(
                    "`security.oidc` entries need a non-empty `name` and `issuer`".into(),
                ));
            }
            if self
                .security
                .oidc
                .iter()
                .skip(i + 1)
                .any(|p| p.name == o.name)
            {
                return Err(ConfigError::Invalid(format!(
                    "`security.oidc` name `{}` is used more than once",
                    o.name
                )));
            }
            if o.name.contains(':') {
                return Err(ConfigError::Invalid(format!(
                    "`security.oidc` name `{}` must not contain `:` (it namespaces \
                     principal ids as `oidc:<name>:<id>`)",
                    o.name
                )));
            }
        }
        let logins: Vec<_> = self
            .security
            .oidc
            .iter()
            .filter_map(|o| o.console_login.as_ref().map(|l| (o, l)))
            .collect();
        if logins.len() > 1 {
            return Err(ConfigError::Invalid(
                "only one `security.oidc` issuer may have a `console-login` table".into(),
            ));
        }
        for (o, l) in logins {
            if l.client_id.trim().is_empty() {
                return Err(ConfigError::Invalid(format!(
                    "`security.oidc` `{}`: `console-login.client-id` must not be empty",
                    o.name
                )));
            }
        }
        if self.security.console.session_ttl_secs == Some(0) {
            return Err(ConfigError::Invalid(
                "`security.console.session-ttl-secs` must be greater than zero".into(),
            ));
        }
        if let Some(o) = &self.security.console.app_origin {
            super::app_origin::AppOrigin::parse(o)?;
        }
        if let Some(c) = &self.security.console.console_origin {
            super::app_origin::validate_console_origin(
                self.security.console.app_origin.as_deref(),
                c,
            )?;
        }
        for g in &self.security.authorizations.grants {
            if g.owner_type == OwnerType::Principal {
                validate_principal_owner(&g.owner_id)?;
            }
        }
        Ok(())
    }
}

/// A principal grant owner must name its provider: `oidc:<issuer-name>:<id>`,
/// `basic:<username>`, `static:<token-name>`, or be a reserved built-in id
/// (`loopback`, `anonymous`, `metrics`). An unqualified owner would match the
/// same name from every provider (a cross-issuer privilege leak), so it is a
/// startup error.
pub fn validate_principal_owner(owner: &str) -> Result<(), ConfigError> {
    if super::RESERVED_PRINCIPAL_IDS.contains(&owner) {
        return Ok(());
    }
    let ok = match owner.split_once(':') {
        Some(("oidc", rest)) => rest
            .split_once(':')
            .is_some_and(|(issuer, id)| !issuer.is_empty() && !id.is_empty()),
        Some((ns, id)) if ns == super::basic::NAME => !id.is_empty(),
        Some((ns, id)) if ns == super::static_tokens::NAMESPACE => !id.is_empty(),
        Some((ns, id)) if ns == super::client_cert::NAMESPACE => !id.is_empty(),
        _ => false,
    };
    if ok {
        Ok(())
    } else {
        Err(ConfigError::Invalid(format!(
            "`security.authorizations.grants` principal owner-id `{owner}` must be \
             provider-qualified: `oidc:<issuer-name>:<id>`, `basic:<username>`, \
             `static:<token-name>` or `cert:<certificate-identity>` (or a built-in id: {})",
            super::RESERVED_PRINCIPAL_IDS.join(", ")
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(s: &str) -> Result<FileConfig, toml::de::Error> {
        toml::from_str(s)
    }

    /// Every ```toml example in the security docs (and this module's doc)
    /// must parse and validate, so an example cannot drift from the schema.
    #[test]
    fn documented_examples_parse() {
        let sources = [
            (
                "docs/security/README.md",
                include_str!("../../../../../docs/security/README.md"),
            ),
            ("security/config.rs", include_str!("config.rs")),
        ];
        let mut seen = 0;
        for (name, text) in sources {
            let mut block: Option<String> = None;
            for line in text.lines() {
                let l = line.trim_start_matches("//!").trim_start_matches(' ');
                match (&mut block, l.trim_end()) {
                    (None, "```toml") => block = Some(String::new()),
                    (Some(b), "```") => {
                        let c = parse(b).unwrap_or_else(|e| panic!("{name}: {e}\n{b}"));
                        c.validate().unwrap_or_else(|e| panic!("{name}: {e}"));
                        seen += 1;
                        block = None;
                    }
                    (Some(b), _) => {
                        b.push_str(l);
                        b.push('\n');
                    }
                    (None, _) => {}
                }
            }
        }
        assert!(seen >= 2, "expected at least two toml examples, saw {seen}");
    }

    #[test]
    fn empty_file_is_default() {
        let c = parse("").unwrap();
        assert_eq!(c, FileConfig::default());
        assert_eq!(c.security.provider_order(), DEFAULT_PROVIDERS.to_vec());
    }

    #[test]
    fn every_key_parses_and_none_is_rejected_as_unimplemented() {
        let c = parse(
            r#"
[security]
providers = ["loopback", "static-tokens", "oidc", "basic", "none"]
[security.static-tokens]
file = "/etc/nano/tokens.toml"
[[security.oidc]]
name = "corp"
issuer = "https://idp.example.com/realms/x"
audiences = ["nano-api"]
client-id-claim = "azp"
groups-claim = "groups"
username-claim = "preferred_username"
prefer-username-claim = true
jwks-uri = "https://idp.example.com/jwks"
additional-jwks-uris = ["https://idp.example.com/jwks2"]
[security.basic]
file = "/etc/nano/users.toml"
[security.authorizations]
enabled = true
multi-tenancy-checks-enabled = true
[[security.authorizations.grants]]
owner-type = "group"
owner-id = "ops"
resource-type = "PROCESS_DEFINITION"
resource-ids = ["*"]
permissions = ["READ", "CREATE_PROCESS_INSTANCE"]
[security.metrics]
exempt = true
[cluster.secret]
file = "/etc/nano/cluster.toml"
[cluster.mtls]
mode = "files"
enabled = true
cert = "c.pem"
key = "k.pem"
ca = "ca.pem"
"#,
        )
        .unwrap();
        c.validate().unwrap();
        assert_eq!(c.security.providers.as_ref().map(Vec::len), Some(5));
        assert_eq!(c.security.oidc[0].client_id_claim.as_deref(), Some("azp"));
        assert_eq!(
            c.security.authorizations.grants[0].owner_type,
            OwnerType::Group
        );
        assert!(c.security.metrics.exempt);
        assert!(c.cluster.mtls.enabled);
        assert_eq!(c.cluster.mtls.mode, Some(ClusterMtlsMode::Files));
        assert!(parse("[cluster.mtls]\nmode = \"p256\"\n").is_err());
    }

    #[test]
    fn shape_errors_are_rejected() {
        // unknown key
        assert!(parse("[security]\nprovider = []").is_err());
        // unknown enum value
        assert!(parse("[security]\nproviders = [\"kerberos\"]").is_err());
        // wrong type
        assert!(parse("[security.metrics]\nexempt = \"yes\"").is_err());
        // missing required field
        assert!(parse("[[security.oidc]]\nname = \"x\"").is_err());
        assert!(
            parse(
                "[[security.authorizations.grants]]\nowner-type = \"robot\"\nowner-id = \"a\"\n\
                 resource-type = \"JOB\"\npermissions = []"
            )
            .is_err()
        );
        let colon =
            parse("[[security.oidc]]\nname = \"a:b\"\nissuer = \"https://i\"\naudiences = []")
                .unwrap();
        assert!(matches!(colon.validate(), Err(ConfigError::Invalid(_))));
        let unqualified = parse(
            "[[security.authorizations.grants]]\nowner-type = \"principal\"\nowner-id = \"alice\"\n\
             resource-type = \"JOB\"\npermissions = []",
        )
        .unwrap();
        assert!(matches!(
            unqualified.validate(),
            Err(ConfigError::Invalid(_))
        ));
        let dup = parse("[security]\nproviders = [\"loopback\", \"loopback\"]").unwrap();
        assert!(matches!(dup.validate(), Err(ConfigError::Invalid(_))));
    }
}
