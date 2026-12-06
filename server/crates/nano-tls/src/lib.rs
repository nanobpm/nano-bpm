//! The single canonical rustls crypto provider for every Nano TLS connection
//! (issue #2451).
//!
//! Every rustls config in Nano — peer TLS on `/cluster`, the raft `wss://`
//! uplink, the console's outbound HTTPS, the remote export sink and ProcessOS's
//! LLM clients — is built from [`provider`], so the provider and its key
//! exchange groups cannot drift between call sites. The provider is
//! `aws-lc-rs`, the only rustls provider with ML-KEM, and by default it prefers
//! the hybrid post-quantum group `X25519MLKEM768` (protects against "harvest
//! now, decrypt later").
//!
//! `NANOBPMN_TLS_PQ` selects the policy:
//!
//! - `prefer` (default): hybrid first, classical groups as fallback;
//! - `require`: hybrid only, so classical-only peers are refused;
//! - `off`: classical groups only.
//!
//! An invalid value is a startup error ([`init_from_env`]).

use std::sync::{Arc, OnceLock};

pub use rustls::NamedGroup;
use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};

/// The environment variable that selects the [`PqMode`].
pub const ENV_VAR: &str = "NANOBPMN_TLS_PQ";

/// The hybrid post-quantum key exchange group Nano negotiates.
pub const HYBRID_GROUP: NamedGroup = NamedGroup::X25519MLKEM768;

/// Post-quantum key exchange policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum PqMode {
    /// Hybrid ML-KEM first, classical fallback.
    #[default]
    Prefer,
    /// Hybrid ML-KEM only; classical-only peers are refused.
    Require,
    /// Classical key exchange only.
    Off,
}

/// An invalid `NANOBPMN_TLS_PQ` value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidPqMode(pub String);

impl std::fmt::Display for InvalidPqMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "invalid {ENV_VAR}={:?}: expected one of prefer, require, off",
            self.0
        )
    }
}

impl std::error::Error for InvalidPqMode {}

impl PqMode {
    /// Parses a policy value (case-insensitive, surrounding whitespace
    /// ignored). An empty value is the default, `prefer`.
    pub fn parse(raw: &str) -> Result<Self, InvalidPqMode> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "prefer" => Ok(Self::Prefer),
            "require" => Ok(Self::Require),
            "off" => Ok(Self::Off),
            _ => Err(InvalidPqMode(raw.to_string())),
        }
    }

    /// Reads the policy from [`ENV_VAR`]; unset means `prefer`.
    pub fn from_env() -> Result<Self, InvalidPqMode> {
        match std::env::var(ENV_VAR) {
            Ok(v) => Self::parse(&v),
            Err(std::env::VarError::NotPresent) => Ok(Self::default()),
            Err(std::env::VarError::NotUnicode(v)) => {
                Err(InvalidPqMode(v.to_string_lossy().into_owned()))
            }
        }
    }

    /// The canonical spelling of this policy.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::Off => "off",
        }
    }
}

/// The key exchange groups for a policy, in preference order.
pub fn kx_groups(mode: PqMode) -> Vec<&'static dyn SupportedKxGroup> {
    let all = aws_lc_rs::default_provider().kx_groups;
    match mode {
        PqMode::Prefer => {
            // Hybrid first regardless of the provider's default ordering.
            let mut groups: Vec<_> = all
                .iter()
                .copied()
                .filter(|g| g.name() == HYBRID_GROUP)
                .collect();
            groups.extend(all.iter().copied().filter(|g| g.name() != HYBRID_GROUP));
            groups
        }
        PqMode::Require => all
            .into_iter()
            .filter(|g| g.name() == HYBRID_GROUP)
            .collect(),
        PqMode::Off => all
            .into_iter()
            .filter(|g| !is_post_quantum(g.name()))
            .collect(),
    }
}

fn is_post_quantum(group: NamedGroup) -> bool {
    matches!(
        group,
        NamedGroup::X25519MLKEM768
            | NamedGroup::secp256r1MLKEM768
            | NamedGroup::MLKEM512
            | NamedGroup::MLKEM768
            | NamedGroup::MLKEM1024
    )
}

/// The aws-lc-rs provider restricted to the policy's key exchange groups.
pub fn provider_for(mode: PqMode) -> CryptoProvider {
    CryptoProvider {
        kx_groups: kx_groups(mode),
        ..aws_lc_rs::default_provider()
    }
}

static MODE: OnceLock<PqMode> = OnceLock::new();

/// Validates `NANOBPMN_TLS_PQ`, fixes the process-wide policy and installs the
/// canonical provider as the rustls process default (which reqwest and
/// hyper-rustls read). Call it at startup: an `Err` must refuse to start.
pub fn init_from_env() -> Result<PqMode, InvalidPqMode> {
    let mode = PqMode::from_env()?;
    Ok(init(mode))
}

/// Fixes the process-wide policy (first call wins) and installs the provider
/// as the rustls process default. Returns the effective policy.
pub fn init(mode: PqMode) -> PqMode {
    let mode = *MODE.get_or_init(|| mode);
    // Ignored error: a default is already installed (by an earlier call).
    let _ = provider_for(mode).install_default();
    mode
}

/// The effective process-wide policy. When [`init_from_env`] was never called
/// the environment is read now; an invalid value then falls back to the
/// strictest policy, `require`, so a misconfiguration never weakens TLS.
pub fn mode() -> PqMode {
    if let Some(mode) = MODE.get() {
        return *mode;
    }
    init(PqMode::from_env().unwrap_or(PqMode::Require))
}

/// The canonical provider for the process-wide policy. Every rustls config in
/// Nano is built from this.
pub fn provider() -> Arc<CryptoProvider> {
    Arc::new(provider_for(mode()))
}

/// Ensures the canonical provider is the rustls process default, for
/// libraries (reqwest, hyper-rustls) that read it.
pub fn ensure_installed() {
    let _ = mode();
}

/// The canonical reqwest client builder: the TLS backend is rustls with the
/// canonical provider.
#[cfg(feature = "reqwest")]
pub fn reqwest_client_builder() -> reqwest::ClientBuilder {
    match reqwest_tls_config() {
        Some(config) => reqwest::Client::builder().use_preconfigured_tls(config),
        // Unreachable with aws-lc-rs (it supports TLS 1.2 and 1.3); reqwest
        // then builds its own config from the installed process default.
        None => reqwest::Client::builder().use_rustls_tls(),
    }
}

/// ALPN offered by the canonical reqwest client. reqwest applies a
/// preconfigured TLS config verbatim (it skips its own ALPN setup), so this
/// must restate reqwest's default: HTTP/2 first, HTTP/1.1 fallback. Our
/// reqwest dependency enables `http2`, so an `h2` negotiation is handled.
#[cfg(feature = "reqwest")]
const REQWEST_ALPN: [&[u8]; 2] = [b"h2", b"http/1.1"];

/// The rustls config behind [`reqwest_client_builder`].
#[cfg(feature = "reqwest")]
fn reqwest_tls_config() -> Option<rustls::ClientConfig> {
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let mut config = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .ok()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = REQWEST_ALPN.iter().map(|p| p.to_vec()).collect();
    Some(config)
}

/// A reqwest client with the canonical TLS configuration.
#[cfg(feature = "reqwest")]
pub fn reqwest_client() -> reqwest::Client {
    reqwest_client_builder()
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(mode: PqMode) -> Vec<NamedGroup> {
        kx_groups(mode).iter().map(|g| g.name()).collect()
    }

    #[test]
    fn parse_accepts_the_three_values_and_rejects_others() {
        assert_eq!(PqMode::parse(""), Ok(PqMode::Prefer));
        assert_eq!(PqMode::parse("prefer"), Ok(PqMode::Prefer));
        assert_eq!(PqMode::parse(" REQUIRE "), Ok(PqMode::Require));
        assert_eq!(PqMode::parse("off"), Ok(PqMode::Off));
        assert!(PqMode::parse("on").is_err());
        assert!(PqMode::parse("true").is_err());
    }

    #[test]
    fn prefer_puts_the_hybrid_first_with_classical_fallback() {
        let n = names(PqMode::Prefer);
        assert_eq!(n.first(), Some(&HYBRID_GROUP));
        assert!(n.contains(&NamedGroup::X25519));
    }

    #[test]
    fn require_is_hybrid_only() {
        assert_eq!(names(PqMode::Require), vec![HYBRID_GROUP]);
    }

    #[cfg(feature = "reqwest")]
    #[test]
    fn reqwest_config_offers_h2_and_http1_alpn() {
        let config = reqwest_tls_config().unwrap();
        assert_eq!(
            config.alpn_protocols,
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        );
    }

    #[test]
    fn off_is_classical_only() {
        let n = names(PqMode::Off);
        assert!(!n.is_empty());
        assert!(n.iter().all(|g| !is_post_quantum(*g)));
    }
}
