//! The provider registry: maps each `[security] providers` name to its
//! module's `from_config` constructor and builds the ordered chain.
//!
//! Every feature module's constructor is called whether or not its provider is
//! listed, so a present-but-unsupported section always fails startup naming its
//! key. A listed provider whose constructor returns `Ok(None)` (e.g.
//! `static-tokens` with no `NANOBPM_API_TOKEN`) is simply absent from the
//! chain; the gate's fail-closed check then decides whether that is allowed.

use std::sync::Arc;

use super::config::{ProviderName, SecurityConfig};
use super::console_login::ConsoleLogin;
use super::loopback::LoopbackProvider;
use super::none::NoneProvider;
use super::{
    AuthProvider, ConfigError, WatchedFileFactory, basic, client_cert, oidc, static_tokens,
};

/// Inputs to the registry that do not come from the config file.
#[derive(Debug, Clone, Default)]
pub struct RegistryInputs {
    /// `NANOBPM_API_TOKEN` (the shorthand for static-tokens token `default`).
    pub api_token_env: Option<String>,
    /// Loopback allow lists (`NANOBPM_ALLOWED_HOSTS`, trusted IDE origins).
    pub loopback: LoopbackProvider,
}

/// The chain plus the console login built from the same providers (#2706).
pub struct BuiltChain {
    /// The providers, in chain order.
    pub providers: Vec<Arc<dyn AuthProvider>>,
    /// The console login, when an active `basic` provider or an active `oidc`
    /// issuer with `console-login` can sign a browser in. Its session
    /// provider is first in `providers`.
    pub console_login: Option<Arc<ConsoleLogin>>,
}

/// Builds the providers in `[security] providers` order.
pub fn build_providers(
    cfg: &SecurityConfig,
    files: &WatchedFileFactory,
    inputs: &RegistryInputs,
) -> Result<Vec<Arc<dyn AuthProvider>>, ConfigError> {
    build_chain(cfg, files, inputs).map(|c| c.providers)
}

/// Builds the providers in `[security] providers` order, preceded by the
/// console session provider when console login is available.
pub fn build_chain(
    cfg: &SecurityConfig,
    files: &WatchedFileFactory,
    inputs: &RegistryInputs,
) -> Result<BuiltChain, ConfigError> {
    // Construct every module first: present-but-unsupported sections fail here.
    let static_tokens = static_tokens::from_config_with_env(
        &cfg.static_tokens,
        files,
        inputs.api_token_env.as_deref(),
    )?;
    let oidc = oidc::from_config(&cfg.oidc, files)?;
    let basic = basic::from_config(&cfg.basic, files, &inputs.loopback.allowed_origins)?;

    let client_cert =
        client_cert::from_config(&cfg.client_cert, files, &inputs.loopback.allowed_origins)?;

    let order = cfg.provider_order();
    for (name, configured) in [
        (ProviderName::Oidc, oidc.is_some()),
        (ProviderName::Basic, basic.is_some()),
    ] {
        if configured && !order.contains(&name) {
            tracing::warn!(
                provider = name.as_str(),
                "security provider is configured but not listed in `security.providers`; it is inactive"
            );
        }
    }

    let mut out: Vec<Arc<dyn AuthProvider>> = Vec::with_capacity(order.len());
    for name in order.iter().copied() {
        let p: Option<Arc<dyn AuthProvider>> = match name {
            ProviderName::Loopback => Some(Arc::new(inputs.loopback.clone())),
            ProviderName::StaticTokens => static_tokens.clone().map(|p| p as Arc<dyn AuthProvider>),
            ProviderName::Oidc => oidc.clone().map(|p| p as Arc<dyn AuthProvider>),
            ProviderName::Basic => basic.clone().map(|p| p as Arc<dyn AuthProvider>),
            ProviderName::ClientCert => client_cert.clone().map(|p| p as Arc<dyn AuthProvider>),
            ProviderName::None => Some(Arc::new(NoneProvider::new_logged())),
        };
        out.extend(p);
    }
    let console_login = ConsoleLogin::from_config(
        cfg,
        basic.filter(|_| order.contains(&ProviderName::Basic)),
        oidc.filter(|_| order.contains(&ProviderName::Oidc)),
        &inputs.loopback.allowed_origins,
    )?;
    if let Some(login) = &console_login {
        out.insert(0, Arc::new(login.provider()));
        if let Some(p) = login.app_provider() {
            out.insert(0, Arc::new(p));
        }
    }
    Ok(BuiltChain {
        providers: out,
        console_login,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::config::{BasicSection, StaticTokensSection};

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    fn names(v: &[Arc<dyn AuthProvider>]) -> Vec<String> {
        v.iter().map(|p| p.name().to_string()).collect()
    }

    #[test]
    fn default_chain_is_loopback_then_token() {
        let f = WatchedFileFactory::default();
        let inputs = RegistryInputs {
            api_token_env: Some(TOKEN.into()),
            ..Default::default()
        };
        let v = build_providers(&SecurityConfig::default(), &f, &inputs).unwrap();
        assert_eq!(names(&v), ["loopback", "static-tokens"]);
        let v =
            build_providers(&SecurityConfig::default(), &f, &RegistryInputs::default()).unwrap();
        assert_eq!(names(&v), ["loopback"]);
    }

    #[test]
    fn loopback_can_be_switched_off_and_none_is_explicit() {
        let f = WatchedFileFactory::default();
        let cfg = SecurityConfig {
            providers: Some(vec![ProviderName::StaticTokens]),
            ..Default::default()
        };
        let v = build_providers(&cfg, &f, &RegistryInputs::default()).unwrap();
        assert!(v.is_empty());
        let cfg = SecurityConfig {
            providers: Some(vec![ProviderName::None]),
            ..Default::default()
        };
        assert_eq!(
            names(&build_providers(&cfg, &f, &RegistryInputs::default()).unwrap()),
            ["none"]
        );
    }

    #[test]
    fn unsupported_sections_fail_even_when_unlisted() {
        let f = WatchedFileFactory::default();
        let cfg = SecurityConfig {
            providers: Some(vec![ProviderName::Loopback]),
            basic: BasicSection {
                file: Some("/u".into()),
            },
            ..Default::default()
        };
        // `basic` is implemented: its section is still built while unlisted,
        // so the unreadable file fails startup.
        assert!(matches!(
            build_providers(&cfg, &f, &RegistryInputs::default()).err(),
            Some(ConfigError::File { .. })
        ));
        let cfg = SecurityConfig {
            static_tokens: StaticTokensSection {
                file: Some("/t".into()),
            },
            ..Default::default()
        };
        // Implemented (phase 2): an unreadable tokens file still fails startup.
        assert!(matches!(
            build_providers(&cfg, &f, &RegistryInputs::default()).err(),
            Some(ConfigError::File { .. })
        ));
    }
}
