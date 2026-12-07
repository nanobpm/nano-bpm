//! Peer TLS for the intra-cluster `/cluster` channel (issue #2302, ADR 0039).
//!
//! The shared cluster secret (`NANOBPMN_CLUSTER_SECRET`) is a bearer token: on a
//! plaintext `ws://` link anyone who can observe the traffic can read it and
//! replay it. On an untrusted network the secret alone is NOT enough. This
//! module lets an operator put the channel under TLS, and optionally mutual
//! TLS, from PEM files named by three environment variables:
//!
//! | variable | effect |
//! |---|---|
//! | [`CLUSTER_TLS_CERT_ENV`] + [`CLUSTER_TLS_KEY_ENV`] | the internal listener terminates TLS with this certificate; the peer uplink presents it as its client certificate |
//! | [`CLUSTER_TLS_CA_ENV`] | the peer uplink trusts only this CA, and the internal listener **requires** a client certificate signed by it (mutual TLS) |
//!
//! Without a CA the uplink trusts the public WebPKI roots and the listener does
//! not ask for a client certificate. Peers are dialled over TLS when their
//! configured base URL is `https://` (mapped to `wss://…/cluster`).
//!
//! The configuration is all-or-nothing per role: a certificate without its key
//! (or the reverse) is a startup error, never a silent fallback to plaintext.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// The rustls version the cluster TLS configs are built with, re-exported so
/// callers name the exact same `ClientConfig`/`ServerConfig` types.
pub use rustls;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tokio_rustls::server::TlsStream;

/// PEM certificate chain of this node (server certificate on the internal
/// listener, client certificate on the peer uplink).
pub const CLUSTER_TLS_CERT_ENV: &str = "NANOBPMN_CLUSTER_TLS_CERT";
/// PEM private key matching [`CLUSTER_TLS_CERT_ENV`].
pub const CLUSTER_TLS_KEY_ENV: &str = "NANOBPMN_CLUSTER_TLS_KEY";
/// PEM CA bundle. When set, peers must present a certificate signed by it
/// (mutual TLS), and the uplink trusts only it.
pub const CLUSTER_TLS_CA_ENV: &str = "NANOBPMN_CLUSTER_TLS_CA";

/// A TLS handshake that has not finished within this bound is dropped, so a
/// silent client cannot hold a handshake slot forever.
pub(crate) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum concurrent in-progress handshakes on the internal listener.
pub(crate) const MAX_CONCURRENT_HANDSHAKES: usize = 256;

/// Why the cluster TLS configuration could not be loaded.
#[derive(Debug)]
pub enum ClusterTlsError {
    /// A certificate was configured without its key, or the reverse.
    Incomplete(&'static str),
    /// A PEM file could not be read or parsed.
    Pem { path: PathBuf, detail: String },
    /// rustls rejected the material (e.g. key does not match the certificate).
    Rustls(String),
}

impl std::fmt::Display for ClusterTlsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Incomplete(what) => write!(f, "incomplete cluster TLS configuration: {what}"),
            Self::Pem { path, detail } => {
                write!(f, "cluster TLS: cannot load {}: {detail}", path.display())
            }
            Self::Rustls(detail) => write!(f, "cluster TLS: {detail}"),
        }
    }
}

impl std::error::Error for ClusterTlsError {}

/// The PEM file locations of the cluster TLS configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterTlsPaths {
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
    pub ca: Option<PathBuf>,
}

static INSTALLED_PATHS: std::sync::OnceLock<ClusterTlsPaths> = std::sync::OnceLock::new();

/// THE PLUG-IN SEAM for `[cluster.mtls]` (epic #2533). `enabled = false`
/// (the default) = `Ok(None)`: today's transport, configured by the
/// `NANOBPMN_CLUSTER_TLS_*` environment variables.
///
/// `enabled = true` turns on mutual TLS for the `/cluster` channel: `cert`,
/// `key` and `ca` are all required, and the material is loaded once here so a
/// bad file fails startup rather than the first peer handshake. The internal
/// listener then requires a client certificate signed by `ca`, and the peer
/// uplink trusts only `ca` and presents `cert`.
pub fn from_config(
    section: &crate::security::config::ClusterMtlsSection,
    _files: &crate::security::WatchedFileFactory,
) -> Result<Option<Arc<ClusterTlsPaths>>, crate::security::ConfigError> {
    use crate::security::ConfigError;
    if !section.enabled {
        if section.cert.is_some() || section.key.is_some() || section.ca.is_some() {
            tracing::warn!(
                "`[cluster.mtls]` lists certificate paths but `enabled` is false; those paths are ignored and the cluster transport is configured by the NANOBPMN_CLUSTER_TLS_* environment variables only"
            );
        }
        return Ok(None);
    }
    let require = |v: &Option<PathBuf>, key: &str| {
        v.clone().ok_or_else(|| {
            ConfigError::Invalid(format!(
                "`[cluster.mtls] enabled = true` requires `cluster.mtls.{key}`"
            ))
        })
    };
    let paths = ClusterTlsPaths {
        cert: Some(require(&section.cert, "cert")?),
        key: Some(require(&section.key, "key")?),
        ca: Some(require(&section.ca, "ca")?),
    };
    let to_config_error = |e: ClusterTlsError| match e {
        ClusterTlsError::Pem { path, detail } => ConfigError::File { path, detail },
        other => ConfigError::Invalid(format!("`[cluster.mtls]`: {other}")),
    };
    server_config(&paths).map_err(to_config_error)?;
    client_config(&paths).map_err(to_config_error)?;
    Ok(Some(Arc::new(paths)))
}

/// Installs the cluster TLS paths the config loader resolved, so the internal
/// listener, the peer dialler and the console agree. First install wins.
pub fn install_paths(paths: ClusterTlsPaths) -> bool {
    INSTALLED_PATHS.set(paths).is_ok()
}

impl ClusterTlsPaths {
    /// The effective configuration: the installed paths (from the config
    /// loader), else [`Self::from_env`].
    pub fn effective() -> Self {
        INSTALLED_PATHS
            .get()
            .cloned()
            .unwrap_or_else(Self::from_env)
    }

    /// Reads the three `NANOBPMN_CLUSTER_TLS_*` variables from the environment.
    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Reads the configuration through `lookup` (blank values count as unset).
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let get = |name: &str| {
            lookup(name)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        };
        Self {
            cert: get(CLUSTER_TLS_CERT_ENV),
            key: get(CLUSTER_TLS_KEY_ENV),
            ca: get(CLUSTER_TLS_CA_ENV),
        }
    }

    /// Whether any cluster TLS variable is set.
    pub fn is_configured(&self) -> bool {
        self.cert.is_some() || self.key.is_some() || self.ca.is_some()
    }

    /// Whether the listener requires client certificates (mutual TLS).
    pub fn is_mutual(&self) -> bool {
        self.ca.is_some()
    }

    fn identity(
        &self,
    ) -> Result<Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>, ClusterTlsError>
    {
        match (&self.cert, &self.key) {
            (None, None) => Ok(None),
            (Some(_), None) => Err(ClusterTlsError::Incomplete(
                "NANOBPMN_CLUSTER_TLS_CERT is set but NANOBPMN_CLUSTER_TLS_KEY is not",
            )),
            (None, Some(_)) => Err(ClusterTlsError::Incomplete(
                "NANOBPMN_CLUSTER_TLS_KEY is set but NANOBPMN_CLUSTER_TLS_CERT is not",
            )),
            (Some(cert), Some(key)) => Ok(Some((load_certs(cert)?, load_key(key)?))),
        }
    }

    fn ca_roots(&self) -> Result<Option<rustls::RootCertStore>, ClusterTlsError> {
        let Some(ca) = &self.ca else {
            return Ok(None);
        };
        load_roots(ca).map(Some)
    }
}

/// The canonical provider (issue #2451) restricted to `mode`'s key exchange
/// groups.
fn provider(mode: nano_tls::PqMode) -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(nano_tls::provider_for(mode))
}

pub(crate) fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, ClusterTlsError> {
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(|it| it.collect::<Result<Vec<_>, _>>())
        .map_err(|e| ClusterTlsError::Pem {
            path: path.to_path_buf(),
            detail: e.to_string(),
        })?;
    if certs.is_empty() {
        return Err(ClusterTlsError::Pem {
            path: path.to_path_buf(),
            detail: "no certificate found".to_string(),
        });
    }
    Ok(certs)
}

pub(crate) fn load_key(path: &Path) -> Result<PrivateKeyDer<'static>, ClusterTlsError> {
    PrivateKeyDer::from_pem_file(path).map_err(|e| ClusterTlsError::Pem {
        path: path.to_path_buf(),
        detail: e.to_string(),
    })
}

/// The single plaintext-peer policy (issue #2302), shared by the `/cluster`
/// uplink and the console health/metrics probes: when cluster TLS is
/// configured, a non-TLS peer URL is refused so neither the cluster secret nor
/// the API bearer is ever sent in the clear. The message deliberately omits
/// the URL, which may carry userinfo or credential query parameters.
pub fn refuse_plaintext_peer(secure: bool, tls_configured: bool) -> Result<(), String> {
    if tls_configured && !secure {
        Err(
            "refusing plaintext peer link: cluster TLS is configured, use an https:// peer URL"
                .to_string(),
        )
    } else {
        Ok(())
    }
}

/// The internal listener's TLS configuration, or `None` when no certificate is
/// configured (plaintext). A CA without a certificate is an error: mutual TLS
/// cannot be required on a listener that does not speak TLS.
pub fn server_config(
    paths: &ClusterTlsPaths,
) -> Result<Option<Arc<rustls::ServerConfig>>, ClusterTlsError> {
    server_config_with_mode(paths, nano_tls::mode())
}

/// [`server_config`] under an explicit post-quantum policy (issue #2451).
pub fn server_config_with_mode(
    paths: &ClusterTlsPaths,
    mode: nano_tls::PqMode,
) -> Result<Option<Arc<rustls::ServerConfig>>, ClusterTlsError> {
    let Some((certs, key)) = paths.identity()? else {
        if paths.ca.is_some() {
            return Err(ClusterTlsError::Incomplete(
                "NANOBPMN_CLUSTER_TLS_CA is set without NANOBPMN_CLUSTER_TLS_CERT/KEY",
            ));
        }
        return Ok(None);
    };
    let builder = server_builder(mode, paths.ca_roots()?, true)?;
    let config = builder
        .with_single_cert(certs, key)
        .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?;
    Ok(Some(Arc::new(config)))
}

/// THE single server-side rustls builder (issue #2627): the cluster listener
/// and the public client listener ([`crate::public_tls`]) both start here, so
/// the post-quantum key-exchange policy (`NANOBPMN_TLS_PQ`, #2451) and the
/// P-256 denial (#2581) come from one place and cannot drift apart.
///
/// `client_roots` turns on client-certificate verification against those
/// roots; `client_cert_required = false` makes it optional (an anonymous
/// client is accepted, a presented certificate must still verify).
pub(crate) fn server_builder(
    mode: nano_tls::PqMode,
    client_roots: Option<rustls::RootCertStore>,
    client_cert_required: bool,
) -> Result<
    rustls::ConfigBuilder<rustls::ServerConfig, rustls::server::WantsServerCert>,
    ClusterTlsError,
> {
    let builder = rustls::ServerConfig::builder_with_provider(provider(mode))
        .with_safe_default_protocol_versions()
        .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?;
    Ok(match client_roots {
        Some(roots) => {
            let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots),
                provider(mode),
            );
            let verifier = if client_cert_required {
                verifier
            } else {
                verifier.allow_unauthenticated()
            };
            let verifier = verifier
                .build()
                .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    })
}

/// Loads every certificate of a PEM CA bundle into a root store.
pub(crate) fn load_roots(path: &Path) -> Result<rustls::RootCertStore, ClusterTlsError> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in load_certs(path)? {
        roots.add(cert).map_err(|e| ClusterTlsError::Pem {
            path: path.to_path_buf(),
            detail: e.to_string(),
        })?;
    }
    Ok(roots)
}

/// The peer uplink's TLS configuration for dialling `wss://` peers. Trusts the
/// configured CA (or the public WebPKI roots without one) and presents this
/// node's certificate as its client identity when one is configured.
pub fn client_config(
    paths: &ClusterTlsPaths,
) -> Result<Arc<rustls::ClientConfig>, ClusterTlsError> {
    client_config_with_mode(paths, nano_tls::mode())
}

/// [`client_config`] under an explicit post-quantum policy (issue #2451).
pub fn client_config_with_mode(
    paths: &ClusterTlsPaths,
    mode: nano_tls::PqMode,
) -> Result<Arc<rustls::ClientConfig>, ClusterTlsError> {
    let roots = match paths.ca_roots()? {
        Some(roots) => roots,
        None => rustls::RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        },
    };
    let builder = rustls::ClientConfig::builder_with_provider(provider(mode))
        .with_safe_default_protocol_versions()
        .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?
        .with_root_certificates(roots);
    let config = match paths.identity()? {
        Some((certs, key)) => builder
            .with_client_auth_cert(certs, key)
            .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?,
        None => builder.with_no_client_auth(),
    };
    Ok(Arc::new(config))
}

/// The first byte of every TLS connection: a handshake record (RFC 8446 §5.1).
const TLS_HANDSHAKE_RECORD: u8 = 0x16;

/// A connection a [`TlsListener`] hands to axum: TLS-terminated, or (only on a
/// listener built with [`TlsListener::with_loopback_plaintext`], and only from
/// a loopback peer) plaintext.
pub enum ServedStream {
    Tls(Box<TlsStream<TcpStream>>),
    Plain(TcpStream),
}

impl ServedStream {
    /// The verified client certificate chain, when the client presented one.
    pub fn peer_certificates(&self) -> Option<&[CertificateDer<'static>]> {
        match self {
            Self::Tls(tls) => tls.get_ref().1.peer_certificates(),
            Self::Plain(_) => None,
        }
    }

    /// Whether the connection is TLS-terminated.
    pub fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }
}

impl tokio::io::AsyncRead for ServedStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_read(cx, buf),
            Self::Plain(s) => std::pin::Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for ServedStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_write(cx, buf),
            Self::Plain(s) => std::pin::Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_flush(cx),
            Self::Plain(s) => std::pin::Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_shutdown(cx),
            Self::Plain(s) => std::pin::Pin::new(s).poll_shutdown(cx),
        }
    }

    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_write_vectored(cx, bufs),
            Self::Plain(s) => std::pin::Pin::new(s).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tls(s) => s.is_write_vectored(),
            Self::Plain(s) => s.is_write_vectored(),
        }
    }
}

/// Whether a connection whose first byte is `first` (from `peer`) is served:
/// as TLS (`Some(true)`), as plaintext (`Some(false)`), or dropped (`None`).
/// Plaintext is only ever admitted from a loopback peer, and only when the
/// listener opted in. An IPv4-mapped IPv6 peer (`::ffff:127.0.0.1`, how a
/// dual-stack `::` listener sees IPv4 loopback) counts as loopback. The single classification rule of [`TlsListener`].
pub fn classify_first_byte(first: u8, peer: SocketAddr, loopback_plaintext: bool) -> Option<bool> {
    if first == TLS_HANDSHAKE_RECORD {
        Some(true)
    } else if loopback_plaintext && peer.ip().to_canonical().is_loopback() {
        Some(false)
    } else {
        None
    }
}

/// An [`axum::serve::Listener`] that terminates TLS on every accepted
/// connection (with `TCP_NODELAY`, like [`crate::NoDelayListener`]).
///
/// Handshakes run off the accept loop, bounded in number and in time, so one
/// slow or silent client cannot stall the listener. A failed handshake (for
/// example, a client certificate from another CA) drops the connection before
/// any HTTP is read.
pub struct TlsListener {
    rx: mpsc::Receiver<(ServedStream, SocketAddr)>,
    local_addr: SocketAddr,
    acceptor_task: tokio::task::AbortHandle,
}

impl TlsListener {
    /// Wraps `listener`, terminating TLS with `config`. Must be called inside a
    /// tokio runtime.
    pub fn new(listener: TcpListener, config: Arc<rustls::ServerConfig>) -> std::io::Result<Self> {
        Self::build(listener, config, false)
    }

    /// Like [`Self::new`], but a connection from a loopback peer that does not
    /// open with a TLS handshake is served as plaintext on the same port
    /// (issue #2627: in-process workers, trigger drivers and console proxies
    /// dial `http://127.0.0.1:<port>`). Any other non-TLS connection is
    /// dropped before HTTP is read.
    pub fn with_loopback_plaintext(
        listener: TcpListener,
        config: Arc<rustls::ServerConfig>,
    ) -> std::io::Result<Self> {
        Self::build(listener, config, true)
    }

    fn build(
        listener: TcpListener,
        config: Arc<rustls::ServerConfig>,
        loopback_plaintext: bool,
    ) -> std::io::Result<Self> {
        let local_addr = listener.local_addr()?;
        let acceptor = tokio_rustls::TlsAcceptor::from(config);
        let (tx, rx) = mpsc::channel(64);
        let slots = Arc::new(Semaphore::new(MAX_CONCURRENT_HANDSHAKES));
        let acceptor_task = tokio::spawn(async move {
            loop {
                let (stream, addr) = match listener.accept().await {
                    Ok(pair) => pair,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        continue;
                    }
                };
                let Ok(permit) = Arc::clone(&slots).acquire_owned().await else {
                    return;
                };
                let _ = stream.set_nodelay(true);
                let acceptor = acceptor.clone();
                let conn_tx = tx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let served = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
                        let mut first = [0u8; 1];
                        match stream.peek(&mut first).await {
                            Ok(1) => {}
                            _ => return None,
                        }
                        match classify_first_byte(first[0], addr, loopback_plaintext)? {
                            true => acceptor
                                .accept(stream)
                                .await
                                .ok()
                                .map(|tls| ServedStream::Tls(Box::new(tls))),
                            false => Some(ServedStream::Plain(stream)),
                        }
                    })
                    .await;
                    if let Ok(Some(served)) = served {
                        let _ = conn_tx.send((served, addr)).await;
                    }
                });
                if tx.is_closed() {
                    return;
                }
            }
        })
        .abort_handle();
        Ok(Self {
            rx,
            local_addr,
            acceptor_task,
        })
    }
}

impl Drop for TlsListener {
    fn drop(&mut self) {
        self.acceptor_task.abort();
    }
}

impl axum::serve::Listener for TlsListener {
    type Io = ServedStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.rx.recv().await {
            Some(pair) => pair,
            // The acceptor task only ends when this listener is dropped; park
            // rather than spin if it ever did.
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn refuse_plaintext_peer_only_when_tls_configured() {
        assert!(super::refuse_plaintext_peer(false, true).is_err());
        assert!(super::refuse_plaintext_peer(true, true).is_ok());
        assert!(super::refuse_plaintext_peer(false, false).is_ok());
        assert!(super::refuse_plaintext_peer(true, false).is_ok());
    }

    use super::*;

    fn fixture(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/cluster-tls")
            .join(name)
    }

    #[test]
    fn from_lookup_reads_and_trims_blank_as_unset() {
        let paths = ClusterTlsPaths::from_lookup(|name| match name {
            CLUSTER_TLS_CERT_ENV => Some(" /a.pem ".to_string()),
            CLUSTER_TLS_KEY_ENV => Some("  ".to_string()),
            _ => None,
        });
        assert_eq!(paths.cert, Some(PathBuf::from("/a.pem")));
        assert_eq!(paths.key, None);
        assert!(paths.is_configured());
        assert!(!paths.is_mutual());
        assert!(!ClusterTlsPaths::default().is_configured());
    }

    #[test]
    fn unconfigured_server_is_plaintext() {
        assert!(
            server_config(&ClusterTlsPaths::default())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn half_configured_identity_is_an_error_not_plaintext() {
        let cert_only = ClusterTlsPaths {
            cert: Some(fixture("node.pem")),
            ..Default::default()
        };
        assert!(matches!(
            server_config(&cert_only),
            Err(ClusterTlsError::Incomplete(_))
        ));
        assert!(matches!(
            client_config(&cert_only),
            Err(ClusterTlsError::Incomplete(_))
        ));
        let key_only = ClusterTlsPaths {
            key: Some(fixture("node.key")),
            ..Default::default()
        };
        assert!(matches!(
            server_config(&key_only),
            Err(ClusterTlsError::Incomplete(_))
        ));
        let ca_only = ClusterTlsPaths {
            ca: Some(fixture("ca.pem")),
            ..Default::default()
        };
        assert!(matches!(
            server_config(&ca_only),
            Err(ClusterTlsError::Incomplete(_))
        ));
    }

    #[test]
    fn missing_or_mismatched_material_is_an_error() {
        let missing = ClusterTlsPaths {
            cert: Some(fixture("absent.pem")),
            key: Some(fixture("node.key")),
            ca: None,
        };
        assert!(matches!(
            server_config(&missing),
            Err(ClusterTlsError::Pem { .. })
        ));
        let mismatched = ClusterTlsPaths {
            cert: Some(fixture("node.pem")),
            key: Some(fixture("client.key")),
            ca: None,
        };
        assert!(server_config(&mismatched).is_err());
    }

    #[test]
    fn full_configuration_loads() {
        let paths = ClusterTlsPaths {
            cert: Some(fixture("node.pem")),
            key: Some(fixture("node.key")),
            ca: Some(fixture("ca.pem")),
        };
        assert!(server_config(&paths).unwrap().is_some());
        client_config(&paths).unwrap();
    }

    mod mtls {
        use std::path::{Path, PathBuf};

        use rcgen::{
            BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa,
            KeyPair,
        };
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        use super::super::{ClusterTlsPaths, client_config, from_config, server_config};
        use crate::security::config::ClusterMtlsSection;
        use crate::security::{ConfigError, WatchedFileFactory};

        struct Ca {
            cert: Certificate,
            key: KeyPair,
        }

        fn ca(name: &str) -> Ca {
            let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, name);
            let key = KeyPair::generate().unwrap();
            let cert = params.self_signed(&key).unwrap();
            Ca { cert, key }
        }

        /// Writes `<name>.pem`/`<name>.key` for a leaf signed by `ca`.
        fn leaf(dir: &Path, name: &str, ca: &Ca) -> (PathBuf, PathBuf) {
            let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            params.extended_key_usages = vec![
                ExtendedKeyUsagePurpose::ServerAuth,
                ExtendedKeyUsagePurpose::ClientAuth,
            ];
            let key = KeyPair::generate().unwrap();
            let cert = params.signed_by(&key, &ca.cert, &ca.key).unwrap();
            let (c, k) = (
                dir.join(format!("{name}.pem")),
                dir.join(format!("{name}.key")),
            );
            std::fs::write(&c, cert.pem()).unwrap();
            std::fs::write(&k, key.serialize_pem()).unwrap();
            (c, k)
        }

        fn write_ca(dir: &Path, name: &str, ca: &Ca) -> PathBuf {
            let p = dir.join(format!("{name}-ca.pem"));
            std::fs::write(&p, ca.cert.pem()).unwrap();
            p
        }

        fn section(cert: &Path, key: &Path, ca: &Path) -> ClusterMtlsSection {
            ClusterMtlsSection {
                enabled: true,
                cert: Some(cert.to_path_buf()),
                key: Some(key.to_path_buf()),
                ca: Some(ca.to_path_buf()),
            }
        }

        /// A TLS handshake plus one byte echoed, over an in-memory pipe.
        async fn handshake(server: &ClusterTlsPaths, client: &ClusterTlsPaths) -> bool {
            let server_cfg = server_config(server).unwrap().unwrap();
            let client_cfg = client_config(client).unwrap();
            let (a, b) = tokio::io::duplex(64 * 1024);
            let acceptor = tokio_rustls::TlsAcceptor::from(server_cfg);
            let connector = tokio_rustls::TlsConnector::from(client_cfg);
            let srv = tokio::spawn(async move {
                let mut tls = acceptor.accept(a).await.ok()?;
                let mut buf = [0u8; 1];
                tls.read_exact(&mut buf).await.ok()?;
                tls.write_all(&buf).await.ok()?;
                tls.flush().await.ok()
            });
            let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            let client_ok = async {
                let mut tls = connector.connect(name, b).await.ok()?;
                tls.write_all(b"x").await.ok()?;
                tls.flush().await.ok()?;
                let mut buf = [0u8; 1];
                tls.read_exact(&mut buf).await.ok()?;
                (buf == *b"x").then_some(())
            }
            .await
            .is_some();
            let server_ok = srv.await.unwrap().is_some();
            client_ok && server_ok
        }

        #[tokio::test]
        async fn valid_peer_cert_is_accepted_and_unknown_ca_rejected() {
            let dir = tempfile::tempdir().unwrap();
            let cluster = ca("cluster-ca");
            let rogue = ca("rogue-ca");
            let ca_path = write_ca(dir.path(), "cluster", &cluster);
            let rogue_ca_path = write_ca(dir.path(), "rogue", &rogue);
            let (a_cert, a_key) = leaf(dir.path(), "node-a", &cluster);
            let (b_cert, b_key) = leaf(dir.path(), "node-b", &cluster);
            let (r_cert, r_key) = leaf(dir.path(), "rogue", &rogue);
            let files = WatchedFileFactory::default();

            let node_a = from_config(&section(&a_cert, &a_key, &ca_path), &files)
                .unwrap()
                .unwrap();
            let node_b = from_config(&section(&b_cert, &b_key, &ca_path), &files)
                .unwrap()
                .unwrap();
            assert!(node_a.is_mutual());
            assert!(handshake(&node_a, &node_b).await, "cluster peer accepted");
            assert!(handshake(&node_b, &node_a).await, "both directions");

            // A peer whose certificate comes from another CA (that trusts our
            // server via its own config) is refused by our listener.
            let intruder = ClusterTlsPaths {
                cert: Some(r_cert),
                key: Some(r_key),
                ca: Some(ca_path.clone()),
            };
            assert!(!handshake(&node_a, &intruder).await, "unknown client CA");
            // A server from another CA is refused by our uplink.
            let rogue_server = ClusterTlsPaths {
                cert: intruder.cert.clone(),
                key: intruder.key.clone(),
                ca: Some(rogue_ca_path),
            };
            assert!(
                !handshake(&rogue_server, &node_a).await,
                "unknown server CA"
            );
            // No client certificate at all.
            let anonymous = ClusterTlsPaths {
                ca: Some(ca_path),
                ..Default::default()
            };
            assert!(!handshake(&node_a, &anonymous).await, "no client cert");
        }

        #[test]
        fn default_off_is_unchanged() {
            let files = WatchedFileFactory::default();
            assert!(
                from_config(&ClusterMtlsSection::default(), &files)
                    .unwrap()
                    .is_none()
            );
            let off = ClusterMtlsSection {
                enabled: false,
                cert: Some("/absent.pem".into()),
                key: None,
                ca: None,
            };
            assert!(from_config(&off, &files).unwrap().is_none());
        }

        #[test]
        fn enabled_requires_every_file_and_loadable_material() {
            let dir = tempfile::tempdir().unwrap();
            let cluster = ca("cluster-ca");
            let ca_path = write_ca(dir.path(), "cluster", &cluster);
            let (cert, key) = leaf(dir.path(), "node", &cluster);
            let files = WatchedFileFactory::default();
            for (missing, s) in [
                (
                    "cert",
                    ClusterMtlsSection {
                        cert: None,
                        ..section(&cert, &key, &ca_path)
                    },
                ),
                (
                    "key",
                    ClusterMtlsSection {
                        key: None,
                        ..section(&cert, &key, &ca_path)
                    },
                ),
                (
                    "ca",
                    ClusterMtlsSection {
                        ca: None,
                        ..section(&cert, &key, &ca_path)
                    },
                ),
            ] {
                match from_config(&s, &files) {
                    Err(ConfigError::Invalid(m)) => assert!(m.contains(missing), "{m}"),
                    other => panic!("missing {missing}: {other:?}"),
                }
            }
            let absent = dir.path().join("absent.pem");
            assert!(matches!(
                from_config(&section(&absent, &key, &ca_path), &files),
                Err(ConfigError::File { .. })
            ));
            // A key that does not match the certificate.
            let (_, other_key) = leaf(dir.path(), "other", &cluster);
            let err = from_config(&section(&cert, &other_key, &ca_path), &files).unwrap_err();
            assert!(matches!(err, ConfigError::Invalid(_)), "{err:?}");
            assert!(
                !err.to_string().contains("PRIVATE KEY"),
                "no key material in the error"
            );
        }
    }
}
