//! Native TLS on the public client-facing listener (issue #2627).
//!
//! One port serves REST `/v2`, Falcon (`wss://…/falcon`), MCP and the console.
//! Without configuration it stays plaintext, exactly as before. With a
//! certificate and key it terminates TLS itself, so worker bearer tokens are
//! never sent in the clear and the post-quantum key-exchange policy
//! (`NANOBPMN_TLS_PQ`, #2451; no P-256, #2581) covers worker traffic.
//!
//! | source | effect |
//! |---|---|
//! | `[server.tls] cert` + `key` / [`TLS_CERT_ENV`] + [`TLS_KEY_ENV`] | terminate TLS with this certificate (hot reloaded) |
//! | `[server.tls] client-ca` / [`TLS_CLIENT_CA_ENV`] | verify client certificates against this CA bundle |
//! | `[server.tls] client-auth` / [`TLS_CLIENT_AUTH_ENV`] | `optional` (default) or `required`: refuse a client without a valid certificate at the handshake |
//!
//! The `[server.tls]` section wins over the environment as a whole when it sets
//! anything. The configuration is all-or-nothing: a certificate without its
//! key (or the reverse), or a client CA without a server certificate, is a
//! startup error, never a silent fallback to plaintext.
//!
//! The rustls `ServerConfig` comes from the same builder as the cluster
//! listener ([`crate::cluster_tls`]), so both listeners negotiate exactly the
//! same key-exchange groups. Mapping a verified client certificate to a
//! principal is a separate, later step; this module only verifies it.

use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;

use crate::cluster_tls::{ClusterTlsError, load_roots, server_builder};
use crate::security::config::{ClientAuthMode, ServerTlsSection};
use crate::security::{ConfigError, WatchedFile, WatchedFileFactory};

/// The rustls server configuration type the public listener is built with.
pub type ServerConfigTls = rustls::ServerConfig;

/// PEM certificate chain of the public listener.
pub const TLS_CERT_ENV: &str = "NANOBPMN_TLS_CERT";
/// PEM private key matching [`TLS_CERT_ENV`].
pub const TLS_KEY_ENV: &str = "NANOBPMN_TLS_KEY";
/// PEM CA bundle client certificates are verified against.
pub const TLS_CLIENT_CA_ENV: &str = "NANOBPMN_TLS_CLIENT_CA";
/// `optional` or `required`.
pub const TLS_CLIENT_AUTH_ENV: &str = "NANOBPMN_TLS_CLIENT_AUTH";

/// Reads the `NANOBPMN_TLS_*` variables through `lookup` (blank = unset).
pub fn from_lookup(
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<ServerTlsSection, ConfigError> {
    let get = |name: &str| {
        lookup(name)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let client_auth = match get(TLS_CLIENT_AUTH_ENV) {
        None => None,
        Some(raw) => Some(ClientAuthMode::parse(&raw).ok_or_else(|| {
            ConfigError::Invalid(format!(
                "{TLS_CLIENT_AUTH_ENV} must be `optional` or `required`"
            ))
        })?),
    };
    Ok(ServerTlsSection {
        cert: get(TLS_CERT_ENV).map(PathBuf::from),
        key: get(TLS_KEY_ENV).map(PathBuf::from),
        client_ca: get(TLS_CLIENT_CA_ENV).map(PathBuf::from),
        client_auth,
    })
}

/// Whether a section sets anything at all.
pub fn is_configured(section: &ServerTlsSection) -> bool {
    section.cert.is_some()
        || section.key.is_some()
        || section.client_ca.is_some()
        || section.client_auth.is_some()
}

/// The effective settings: the config file's `[server.tls]` when it sets
/// anything, else the environment. An invalid environment only fails when it
/// would actually be used: once `[server.tls]` is set the env is ignored, so
/// its parse error is ignored too (with the same warning).
pub fn effective(
    file: &ServerTlsSection,
    env: Result<ServerTlsSection, ConfigError>,
) -> Result<ServerTlsSection, ConfigError> {
    if is_configured(file) {
        if env.as_ref().map_or(true, is_configured) {
            tracing::warn!(
                "`[server.tls]` is configured; the NANOBPMN_TLS_* environment variables are ignored"
            );
        }
        Ok(file.clone())
    } else {
        env
    }
}

/// The public listener's TLS configuration, or `None` (plaintext) when no
/// certificate is configured.
pub fn server_config(
    section: &ServerTlsSection,
    files: &WatchedFileFactory,
) -> Result<Option<Arc<rustls::ServerConfig>>, ConfigError> {
    server_config_with_mode(section, files, nano_tls::mode())
}

/// [`server_config`] under an explicit post-quantum policy.
pub fn server_config_with_mode(
    section: &ServerTlsSection,
    files: &WatchedFileFactory,
    mode: nano_tls::PqMode,
) -> Result<Option<Arc<rustls::ServerConfig>>, ConfigError> {
    let (cert, key) = match (&section.cert, &section.key) {
        (None, None) => {
            if section.client_ca.is_some() || section.client_auth.is_some() {
                return Err(ConfigError::Invalid(
                    "public TLS: a client CA / client-auth is set without a server certificate and key"
                        .into(),
                ));
            }
            return Ok(None);
        }
        (Some(_), None) => {
            return Err(ConfigError::Invalid(
                "public TLS: a certificate is set without its key".into(),
            ));
        }
        (None, Some(_)) => {
            return Err(ConfigError::Invalid(
                "public TLS: a key is set without its certificate".into(),
            ));
        }
        (Some(c), Some(k)) => (c.clone(), k.clone()),
    };
    if section.client_auth.is_some() && section.client_ca.is_none() {
        return Err(ConfigError::Invalid(
            "public TLS: `client-auth` needs a `client-ca` to verify against".into(),
        ));
    }
    let to_config_error = |e: ClusterTlsError| match e {
        ClusterTlsError::Pem { path, detail } => ConfigError::File { path, detail },
        other => ConfigError::Invalid(format!("public TLS: {other}")),
    };
    let roots = match &section.client_ca {
        Some(ca) => Some(load_roots(ca).map_err(to_config_error)?),
        None => None,
    };
    let required = section.client_auth == Some(ClientAuthMode::Required);
    let provider = Arc::new(nano_tls::provider_for(mode));
    let resolver = ReloadingCert::new(&cert, &key, files, provider)?;
    let mut config = server_builder(mode, roots, required)
        .map_err(to_config_error)?
        .with_cert_resolver(Arc::new(resolver));
    // HTTP/1.1 only: axum's serve speaks it (and upgrades WebSockets on it).
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Some(Arc::new(config)))
}

fn parse_certs(bytes: &[u8]) -> Result<Vec<CertificateDer<'static>>, String> {
    let certs = CertificateDer::pem_slice_iter(bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    if certs.is_empty() {
        return Err("no certificate found".into());
    }
    Ok(certs)
}

fn parse_key(bytes: &[u8]) -> Result<PrivateKeyDer<'static>, String> {
    PrivateKeyDer::from_pem_slice(bytes).map_err(|e| e.to_string())
}

fn certified_key(
    provider: &CryptoProvider,
    certs: &[CertificateDer<'static>],
    key: &PrivateKeyDer<'static>,
) -> Result<CertifiedKey, String> {
    let signing = provider
        .key_provider
        .load_private_key(key.clone_key())
        .map_err(|e| e.to_string())?;
    let ck = CertifiedKey::new(certs.to_vec(), signing);
    match ck.keys_match() {
        Err(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::KeyMismatch)) => {
            Err("the private key does not match the certificate".into())
        }
        // `Unknown`: the key type cannot report its public key, so the match
        // is unverifiable — not a malformed certificate. Any other error
        // (e.g. an unparseable leaf certificate) fails closed.
        Ok(()) | Err(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::Unknown)) => Ok(ck),
        Err(e) => Err(format!("invalid certificate: {e}")),
    }
}

/// A certificate resolver over hot-reloaded PEM files: a rotated certificate
/// is served from the next handshake on, with no restart. While a rotation is
/// half written (a new certificate with the old key), the last good pair keeps
/// being served.
struct ReloadingCert {
    cert: WatchedFile<Vec<CertificateDer<'static>>>,
    key: WatchedFile<PrivateKeyDer<'static>>,
    provider: Arc<CryptoProvider>,
    /// (cert generation, key generation) last tried, and the pair served.
    current: RwLock<((u64, u64), Arc<CertifiedKey>)>,
}

impl std::fmt::Debug for ReloadingCert {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReloadingCert")
            .field("cert", &self.cert.path())
            .field("key", &self.key.path())
            .finish_non_exhaustive()
    }
}

impl ReloadingCert {
    fn new(
        cert: &std::path::Path,
        key: &std::path::Path,
        files: &WatchedFileFactory,
        provider: Arc<CryptoProvider>,
    ) -> Result<Self, ConfigError> {
        let cert = files.watch(cert, parse_certs)?;
        let key = files.watch(key, parse_key)?;
        // Read the generations BEFORE the snapshots (as `current()` does): the
        // watchers are already running, so a rotation landing in between then
        // leaves the cache tagged with an older generation and the next
        // handshake rebuilds, instead of pinning the stale pair indefinitely.
        let generations = (cert.generation(), key.generation());
        let ck = certified_key(&provider, &cert.snapshot(), &key.snapshot())
            .map_err(|detail| ConfigError::Invalid(format!("public TLS: {detail}")))?;
        Ok(Self {
            cert,
            key,
            provider,
            current: RwLock::new((generations, Arc::new(ck))),
        })
    }

    /// The pair to serve, rebuilding it when either file was reloaded.
    fn current(&self) -> Arc<CertifiedKey> {
        let generations = (self.cert.generation(), self.key.generation());
        {
            let current = self.current.read().unwrap_or_else(|e| e.into_inner());
            if current.0 == generations {
                return current.1.clone();
            }
        }
        let mut current = self.current.write().unwrap_or_else(|e| e.into_inner());
        if current.0 != generations {
            match certified_key(&self.provider, &self.cert.snapshot(), &self.key.snapshot()) {
                Ok(ck) => {
                    tracing::info!(
                        cert = %self.cert.path().display(),
                        "public TLS certificate reloaded"
                    );
                    current.1 = Arc::new(ck);
                }
                Err(detail) => tracing::warn!(
                    cert = %self.cert.path().display(),
                    "public TLS: reloaded certificate/key unusable ({detail}); serving the last good pair"
                ),
            }
            current.0 = generations;
        }
        current.1.clone()
    }
}

impl ResolvesServerCert for ReloadingCert {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current())
    }
}

/// How the public listener is served, given whether native public TLS is
/// configured and whether auto-mode cluster mTLS is sniffed on the public
/// port (#2575, #2627).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListenerPlan {
    /// No native public TLS: the public listener is unchanged (plain, or the
    /// sniffed plaintext/cluster-mTLS split).
    Unchanged,
    /// Native public TLS on the public port (no sniffed cluster router there).
    NativeTls,
    /// Both would take over TLS on the same port with different certs and
    /// auth: refuse to start.
    Conflict,
}

/// Operator-facing refusal for [`ListenerPlan::Conflict`].
pub const CONFLICT_MESSAGE: &str = "native public TLS (NANOBPMN_TLS_CERT/KEY or [server.tls]) \
     cannot share the public port with auto-mode cluster mTLS: configure a dedicated internal \
     cluster listener, or terminate public TLS at a reverse proxy";

/// Pure decision: see [`ListenerPlan`].
pub fn listener_plan(public_tls: bool, sniffed_cluster: bool) -> ListenerPlan {
    match (public_tls, sniffed_cluster) {
        (false, _) => ListenerPlan::Unchanged,
        (true, false) => ListenerPlan::NativeTls,
        (true, true) => ListenerPlan::Conflict,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listener_plan_covers_all_cases() {
        assert_eq!(listener_plan(false, false), ListenerPlan::Unchanged);
        assert_eq!(listener_plan(false, true), ListenerPlan::Unchanged);
        assert_eq!(listener_plan(true, false), ListenerPlan::NativeTls);
        assert_eq!(listener_plan(true, true), ListenerPlan::Conflict);
        assert!(CONFLICT_MESSAGE.contains("internal cluster listener"));
    }

    /// A leaf whose DER is garbage inside valid PEM must fail closed, both at
    /// startup and on reload (both go through `certified_key`), rather than be
    /// served and break every handshake.
    #[test]
    fn malformed_leaf_certificate_is_rejected() {
        let provider = nano_tls::provider_for(nano_tls::PqMode::Prefer);
        let key = rcgen::KeyPair::generate().unwrap();
        let key = PrivateKeyDer::try_from(key.serialize_der()).unwrap();
        let bogus = vec![CertificateDer::from(vec![0x30, 0x03, 0x01, 0x02, 0x03])];
        let err = certified_key(&provider, &bogus, &key).err().unwrap();
        assert!(err.contains("invalid certificate"), "{err}");
    }

    #[test]
    fn env_lookup_reads_trims_and_validates_client_auth() {
        let s = from_lookup(|n| match n {
            TLS_CERT_ENV => Some(" /c.pem ".into()),
            TLS_KEY_ENV => Some("  ".into()),
            TLS_CLIENT_AUTH_ENV => Some("Required".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(s.cert, Some(PathBuf::from("/c.pem")));
        assert_eq!(s.key, None);
        assert_eq!(s.client_auth, Some(ClientAuthMode::Required));
        assert!(from_lookup(|n| (n == TLS_CLIENT_AUTH_ENV).then(|| "maybe".to_string())).is_err());
        assert!(!is_configured(&from_lookup(|_| None).unwrap()));
    }

    #[test]
    fn file_section_wins_over_env() {
        let file = ServerTlsSection {
            cert: Some("/f.pem".into()),
            ..Default::default()
        };
        let env = ServerTlsSection {
            cert: Some("/e.pem".into()),
            key: Some("/e.key".into()),
            ..Default::default()
        };
        assert_eq!(effective(&file, Ok(env.clone())).unwrap(), file);
        assert_eq!(
            effective(&ServerTlsSection::default(), Ok(env.clone())).unwrap(),
            env
        );
        // An invalid env is ignored when the file section wins, and fatal
        // only when the env would be used.
        let bad = from_lookup(|n| (n == TLS_CLIENT_AUTH_ENV).then(|| "bogus".to_string()));
        assert!(bad.is_err());
        assert_eq!(effective(&file, bad).unwrap(), file);
        let bad = from_lookup(|n| (n == TLS_CLIENT_AUTH_ENV).then(|| "bogus".to_string()));
        assert!(effective(&ServerTlsSection::default(), bad).is_err());
    }

    #[test]
    fn unconfigured_is_plaintext_and_partial_is_an_error() {
        let files = WatchedFileFactory::default();
        assert!(
            server_config(&ServerTlsSection::default(), &files)
                .unwrap()
                .is_none()
        );
        for partial in [
            ServerTlsSection {
                cert: Some("/c.pem".into()),
                ..Default::default()
            },
            ServerTlsSection {
                key: Some("/c.key".into()),
                ..Default::default()
            },
            ServerTlsSection {
                client_ca: Some("/ca.pem".into()),
                ..Default::default()
            },
        ] {
            assert!(
                matches!(
                    server_config(&partial, &files),
                    Err(ConfigError::Invalid(_))
                ),
                "{partial:?}"
            );
        }
    }
}
