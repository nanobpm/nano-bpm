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

use crate::cluster_link::{Admission, LinkDirection, link_stats};
use crate::{cluster_ca, cluster_tls_kernel as kernel};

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
    /// The material breaks the cluster TLS policy (P-256 CA, expired
    /// certificate; issue #2575).
    Policy(String),
}

impl std::fmt::Display for ClusterTlsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Incomplete(what) => write!(f, "incomplete cluster TLS configuration: {what}"),
            Self::Pem { path, detail } => {
                write!(f, "cluster TLS: cannot load {}: {detail}", path.display())
            }
            Self::Rustls(detail) | Self::Policy(detail) => write!(f, "cluster TLS: {detail}"),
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

/// Selects the cluster transport mode (issue #2575): `auto`, `files` or `off`.
/// `[cluster.mtls] mode` in the config file takes precedence.
pub const CLUSTER_TLS_MODE_ENV: &str = "NANOBPMN_CLUSTER_TLS";

/// The documentation every cluster-TLS startup error points at.
pub const CLUSTER_TLS_DOCS: &str = "docs/security/cluster.md";

/// The resolved cluster transport: what the internal listener serves, what the
/// peer uplink dials, and what the console probes trust.
#[derive(Clone, Default)]
pub enum ClusterTls {
    /// No cluster TLS: a single node with nothing configured.
    #[default]
    Plaintext,
    /// `mode = off`: plaintext peer links by explicit operator choice.
    Off,
    /// Option A: operator-supplied PEM files.
    Files(ClusterTlsPaths),
    /// Option B: a CA derived from the cluster secret, leaves minted in memory.
    Auto(Arc<AutoTls>),
}

impl std::fmt::Debug for ClusterTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plaintext => f.write_str("Plaintext"),
            Self::Off => f.write_str("Off"),
            Self::Files(p) => f.debug_tuple("Files").field(p).finish(),
            Self::Auto(_) => f.write_str("Auto"),
        }
    }
}

static INSTALLED: std::sync::OnceLock<ClusterTls> = std::sync::OnceLock::new();

/// Installs the cluster transport the config loader resolved, so the internal
/// listener, the peer dialler and the console agree. First install wins.
pub fn install(tls: ClusterTls) -> bool {
    INSTALLED.set(tls).is_ok()
}

impl ClusterTls {
    /// The effective transport: the installed one (the gateway binary always
    /// installs at boot), else files mode from the `NANOBPMN_CLUSTER_TLS_*`
    /// variables when set, else plaintext.
    pub fn effective() -> Self {
        if let Some(t) = INSTALLED.get() {
            return t.clone();
        }
        let paths = ClusterTlsPaths::from_env();
        if paths.is_configured() {
            Self::Files(paths)
        } else {
            Self::Plaintext
        }
    }

    /// Whether peer links run under TLS (plaintext peer URLs are refused).
    pub fn is_enabled(&self) -> bool {
        matches!(self, Self::Files(_) | Self::Auto(_))
    }

    /// Whether the listener requires client certificates.
    pub fn is_mutual(&self) -> bool {
        match self {
            Self::Files(p) => p.is_mutual(),
            Self::Auto(_) => true,
            Self::Plaintext | Self::Off => false,
        }
    }

    /// Whether peer links use TLS whatever the scheme of the peer URL (auto
    /// mode: existing `http://` peer configs keep working, over TLS).
    pub fn upgrades_plaintext_urls(&self) -> bool {
        matches!(self, Self::Auto(_))
    }

    /// A short label for logs.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Plaintext => "plaintext",
            Self::Off => "off",
            Self::Files(_) => "files",
            Self::Auto(_) => "auto",
        }
    }

    /// The internal listener's TLS configuration, `None` for plaintext.
    pub fn server_config(&self) -> Result<Option<Arc<rustls::ServerConfig>>, ClusterTlsError> {
        match self {
            Self::Plaintext | Self::Off => Ok(None),
            Self::Files(p) => server_config(p),
            Self::Auto(a) => a.server_config(nano_tls::mode()).map(Some),
        }
    }

    /// The peer uplink's TLS client configuration, `None` for plaintext.
    pub fn client_config(&self) -> Result<Option<Arc<rustls::ClientConfig>>, ClusterTlsError> {
        match self {
            Self::Plaintext | Self::Off => Ok(None),
            Self::Files(p) => client_config(p).map(Some),
            Self::Auto(a) => a.client_config(nano_tls::mode()).map(Some),
        }
    }
}

/// How often the auto-mode rotation task re-checks the secret set. It matches
/// the secret file's reload poll, so removing a secret from the file revokes
/// its CA at the TLS layer within about two poll periods, with no restart. A
/// check is a hash of the secret set when nothing changed.
pub const AUTO_ROTATION_CHECK_PERIOD: Duration = crate::security::reload::DEFAULT_POLL_PERIOD;

/// Spawns the auto-mode leaf rotation task (no-op in any other mode). Must be
/// called inside a tokio runtime. Rotation swaps the identity used for *new*
/// handshakes only, so established peer links are never dropped.
pub fn spawn_rotation() {
    let ClusterTls::Auto(auto) = ClusterTls::effective() else {
        return;
    };
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(AUTO_ROTATION_CHECK_PERIOD);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Err(e) = auto.maybe_rotate(time::OffsetDateTime::now_utc()) {
                tracing::error!(
                    "cluster TLS: auto-mode leaf rotation failed, keeping the current leaf: {e}"
                );
            }
        }
    });
}

/// What [`from_config`] needs besides the `[cluster.mtls]` section.
#[derive(Clone, Default)]
pub struct ClusterTlsContext {
    /// `NANOBPMN_CLUSTER_TLS` (blank = unset).
    pub env_mode: Option<String>,
    /// The `NANOBPMN_CLUSTER_TLS_CERT/KEY/CA` variables.
    pub env_paths: ClusterTlsPaths,
    /// The topology names more than one node.
    pub has_peers: bool,
    /// A standalone console probes peers (`--console-peer` /
    /// `NANOBPMN_CONSOLE_STANDALONE`). Its probes carry the cluster secret
    /// when one is configured, so with a secret it counts as having peers.
    pub has_probe_peers: bool,
    /// The cluster secret set (auto mode derives its CA from it).
    pub secrets: Option<Arc<crate::secret::SharedClusterSecrets>>,
    /// This node's label in auto-mode leaf subjects (e.g. its node id).
    pub node_label: String,
    /// The auto-mode signature algorithm and leaf signature cap (#2454),
    /// from [`AutoOptions::from_lookup`].
    pub auto_options: AutoOptions,
}

impl ClusterTlsContext {
    /// The context from the process environment.
    pub fn from_env(
        has_peers: bool,
        secrets: Option<Arc<crate::secret::SharedClusterSecrets>>,
        node_label: String,
    ) -> Self {
        Self {
            env_mode: std::env::var(CLUSTER_TLS_MODE_ENV).ok(),
            env_paths: ClusterTlsPaths::from_env(),
            has_peers,
            has_probe_peers: false,
            secrets,
            node_label,
            auto_options: AutoOptions::default(),
        }
    }
}

fn parse_env_mode(
    v: Option<&str>,
) -> Result<Option<crate::security::config::ClusterMtlsMode>, crate::security::ConfigError> {
    use crate::security::config::ClusterMtlsMode as M;
    match v.map(str::trim).filter(|v| !v.is_empty()) {
        None => Ok(None),
        Some(v) => match v.to_ascii_lowercase().as_str() {
            "auto" => Ok(Some(M::Auto)),
            "files" => Ok(Some(M::Files)),
            "off" => Ok(Some(M::Off)),
            _ => Err(crate::security::ConfigError::Invalid(format!(
                "{CLUSTER_TLS_MODE_ENV} must be `auto`, `files` or `off`"
            ))),
        },
    }
}

/// Rewrites a plaintext URL to its TLS scheme for auto-mode cluster TLS
/// (#2575), keeping the effective port: `http://h` means port 80, so the TLS
/// URL becomes `https://h:80` (not 443), because auto mode serves TLS on the
/// very port the peer advertised. `http`→`https` and `ws`→`wss`; any other
/// URL is returned unchanged. The single implementation shared by the raft
/// dialler and the console probes.
pub fn upgrade_plaintext_url(url: &str) -> Option<String> {
    // Schemes are case-insensitive (RFC 3986 §3.1): `HTTP://` is upgraded too.
    let strip = |prefix: &str| {
        url.get(..prefix.len())
            .filter(|p| p.eq_ignore_ascii_case(prefix))
            .and_then(|_| url.get(prefix.len()..))
    };
    let (rest, scheme, default_port) = if let Some(r) = strip("http://") {
        (r, "https", 80u16)
    } else {
        (strip("ws://")?, "wss", 80u16)
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    let host_part = authority.rsplit('@').next().unwrap_or(authority);
    let has_port = match host_part.rfind(']') {
        Some(close) => host_part[close..].contains(':'),
        None => host_part.contains(':'),
    };
    Some(if has_port {
        format!("{scheme}://{rest}")
    } else {
        format!("{scheme}://{authority}:{default_port}{tail}")
    })
}

fn mode_error_message(e: kernel::ModeError) -> String {
    use kernel::ModeError as E;
    match e {
        E::IncompleteIdentity => {
            "cluster TLS: a certificate is set without its key, or a key without its certificate (NANOBPMN_CLUSTER_TLS_CERT/KEY or `[cluster.mtls] cert/key`)".into()
        }
        E::CaWithoutIdentity => {
            "cluster TLS: a CA is set without a node certificate and key (NANOBPMN_CLUSTER_TLS_CERT/KEY or `[cluster.mtls] cert/key`)".into()
        }
        E::FilesWithoutMaterial => {
            "cluster TLS: mode `files` needs a node certificate, key and CA (NANOBPMN_CLUSTER_TLS_CERT/KEY/CA or `[cluster.mtls] cert/key/ca`)".into()
        }
        E::AutoWithFiles => {
            "cluster TLS: mode `auto` derives its certificates from the cluster secret, but certificate files are also set; use mode `files` for your own CA, or remove the files".into()
        }
        E::AutoWithoutSecret => {
            "cluster TLS: mode `auto` (the default with peers) derives the cluster CA from NANOBPMN_CLUSTER_SECRET (or `[cluster.secret] file`), which is not set".into()
        }
    }
}

/// THE PLUG-IN SEAM for `[cluster.mtls]` (epic #2533, extended by #2575).
/// Resolves the cluster transport from the section, the env shorthands and
/// the topology; the decision itself is [`kernel::select_mode`].
///
/// * `mode = "off"` (or `NANOBPMN_CLUSTER_TLS=off`): plaintext, with a loud
///   warning on a multi-node cluster.
/// * `mode = "files"` / `enabled = true` / certificate files set: option A.
///   With `[cluster.mtls]` paths, `cert`, `key` and `ca` are all required.
///   The material is loaded once here, so a bad file fails startup; a P-256
///   CA refuses to start, a P-256 node key warns, an expired certificate
///   refuses and one within 30 days of expiry warns.
/// * Otherwise, with peers: auto mode (option B), the default.
/// * A single node with nothing configured is unchanged (plaintext).
pub fn from_config(
    section: &crate::security::config::ClusterMtlsSection,
    _files: &crate::security::WatchedFileFactory,
    ctx: &ClusterTlsContext,
) -> Result<ClusterTls, crate::security::ConfigError> {
    use crate::security::ConfigError;
    use crate::security::config::ClusterMtlsMode as M;
    if section.enabled && matches!(section.mode, Some(M::Auto | M::Off)) {
        return Err(ConfigError::Invalid(
            "`[cluster.mtls] enabled = true` means mode `files`; it conflicts with the `mode` set"
                .into(),
        ));
    }
    let requested = match (section.enabled, section.mode) {
        (true, _) => Some(M::Files),
        (false, Some(m)) => Some(m),
        (false, None) => parse_env_mode(ctx.env_mode.as_deref())?,
    };
    let section_has_paths = section.cert.is_some() || section.key.is_some() || section.ca.is_some();
    let section_paths_apply = section.enabled || section.mode == Some(M::Files);
    // An explicit `mode = "auto"` next to certificate paths in the same
    // section is contradictory: refuse it rather than silently dropping the
    // paths (the legacy "ignored paths" warning covers only an unset mode).
    if section_has_paths && section.mode == Some(M::Auto) {
        return Err(ConfigError::Invalid(mode_error_message(
            kernel::ModeError::AutoWithFiles,
        )));
    }
    if section_has_paths && !section_paths_apply {
        tracing::warn!(
            "`[cluster.mtls]` lists certificate paths but neither `mode = \"files\"` nor `enabled = true` is set; those paths are ignored"
        );
    }
    let paths = if section_paths_apply && (section_has_paths || section.enabled) {
        let require = |v: &Option<PathBuf>, key: &str| {
            v.clone().ok_or_else(|| {
                ConfigError::Invalid(format!(
                    "`[cluster.mtls]` mode `files` requires `cluster.mtls.{key}`"
                ))
            })
        };
        ClusterTlsPaths {
            cert: Some(require(&section.cert, "cert")?),
            key: Some(require(&section.key, "key")?),
            ca: Some(require(&section.ca, "ca")?),
        }
    } else if requested == Some(M::Off) {
        ClusterTlsPaths::default()
    } else {
        ctx.env_paths.clone()
    };
    let decision = kernel::select_mode(kernel::ModeInputs {
        requested: match requested {
            None => kernel::RequestedMode::Unset,
            Some(M::Auto) => kernel::RequestedMode::Auto,
            Some(M::Files) => kernel::RequestedMode::Files,
            Some(M::Off) => kernel::RequestedMode::Off,
        },
        cert: paths.cert.is_some(),
        key: paths.key.is_some(),
        ca: paths.ca.is_some(),
        has_peers: ctx.has_peers,
        has_secret: ctx.secrets.is_some(),
    });
    let to_config_error = |e: ClusterTlsError| match e {
        ClusterTlsError::Pem { path, detail } => ConfigError::File { path, detail },
        other => ConfigError::Invalid(format!("cluster TLS: {other}")),
    };
    match decision {
        kernel::ModeDecision::Plaintext => Ok(ClusterTls::Plaintext),
        kernel::ModeDecision::Off => {
            if ctx.has_peers {
                tracing::warn!(
                    "CLUSTER TLS IS OFF: peer links on /cluster are PLAINTEXT and the cluster secret travels in the clear, where anyone who can observe the network can read and replay it. Use this only during a rolling upgrade or on a fully trusted network; see {CLUSTER_TLS_DOCS}"
                );
            }
            Ok(ClusterTls::Off)
        }
        kernel::ModeDecision::Refuse(e) => Err(ConfigError::Invalid(format!(
            "{} (see {CLUSTER_TLS_DOCS})",
            mode_error_message(e)
        ))),
        kernel::ModeDecision::Files => {
            check_file_material(&paths, time::OffsetDateTime::now_utc().unix_timestamp())
                .map_err(to_config_error)?;
            server_config(&paths).map_err(to_config_error)?;
            client_config(&paths).map_err(to_config_error)?;
            Ok(ClusterTls::Files(paths))
        }
        kernel::ModeDecision::Auto => {
            let Some(secrets) = ctx.secrets.clone() else {
                return Err(ConfigError::Invalid(mode_error_message(
                    kernel::ModeError::AutoWithoutSecret,
                )));
            };
            let auto = AutoTls::new_with(
                secrets,
                ctx.node_label.clone(),
                time::OffsetDateTime::now_utc(),
                ctx.auto_options,
            )
            .map_err(to_config_error)?;
            tracing::info!(
                signature = cluster_ca::sig_alg_name(ctx.auto_options.alg),
                leaf_max_signatures = ctx.auto_options.max_signatures,
                "cluster TLS: auto mode"
            );
            Ok(ClusterTls::Auto(Arc::new(auto)))
        }
    }
}

/// Files-mode policy checks (issue #2575): the curve of the CA and the node
/// key, and the validity of the node certificate, decided by the kernel.
pub fn check_file_material(paths: &ClusterTlsPaths, now: i64) -> Result<(), ClusterTlsError> {
    if let Some(ca) = &paths.ca {
        for cert in load_certs(ca)? {
            let curve = cluster_ca::cert_curve(&cert).map_err(|e| ClusterTlsError::Pem {
                path: ca.clone(),
                detail: e.to_string(),
            })?;
            if kernel::ca_curve_policy(curve) == kernel::CurvePolicy::Refuse {
                return Err(ClusterTlsError::Policy(format!(
                    "the cluster CA in {} has an ECDSA P-256 key, which is not accepted for the cluster channel; issue a P-384 CA (`cluster-tls init`), see {CLUSTER_TLS_DOCS}",
                    ca.display()
                )));
            }
        }
    }
    if let Some(cert_path) = &paths.cert {
        let certs = load_certs(cert_path)?;
        let Some(leaf) = certs.first() else {
            return Ok(());
        };
        let pem_err = |e: cluster_ca::CaError| ClusterTlsError::Pem {
            path: cert_path.clone(),
            detail: e.to_string(),
        };
        let curve = cluster_ca::cert_curve(leaf).map_err(pem_err)?;
        if kernel::leaf_curve_policy(curve) == kernel::CurvePolicy::Warn {
            tracing::warn!(
                "cluster TLS: the node certificate {} has an ECDSA P-256 key. Peers on this version reject P-256 handshake signatures, so this node cannot join them; reissue it as P-384 (`cluster-tls issue`), see {CLUSTER_TLS_DOCS}",
                cert_path.display()
            );
        }
        let (not_before, not_after) = cluster_ca::cert_validity(leaf).map_err(pem_err)?;
        match kernel::classify_expiry(now, not_before, not_after, kernel::EXPIRY_WARN_SECS) {
            kernel::ExpiryClass::Valid => {}
            kernel::ExpiryClass::ExpiresSoon => tracing::warn!(
                "cluster TLS: the node certificate {} expires within 30 days (notAfter {not_after} Unix); reissue it with `cluster-tls issue`, see {CLUSTER_TLS_DOCS}",
                cert_path.display()
            ),
            kernel::ExpiryClass::Expired => {
                return Err(ClusterTlsError::Policy(format!(
                    "the node certificate {} is expired or not yet valid; reissue it with `cluster-tls issue`, see {CLUSTER_TLS_DOCS}",
                    cert_path.display()
                )));
            }
        }
    }
    Ok(())
}

/// The auto-mode transport (option B): the CA for every accepted cluster
/// secret is trusted (in every [`cluster_ca::ALL_SIG_ALGS`] algorithm), this
/// node's leaf is signed by the CA of the current secret in the configured
/// algorithm, and both are swapped in place on rotation.
pub struct AutoTls {
    secrets: Arc<crate::secret::SharedClusterSecrets>,
    identity: Arc<RotatingIdentity>,
    trust: Arc<AutoTrust>,
    trust_legacy: bool,
    state: std::sync::Mutex<AutoState>,
    leaf_issuances: std::sync::atomic::AtomicU64,
}

struct AutoState {
    fingerprint: Vec<u8>,
    issued_at: i64,
}

fn secrets_fingerprint(set: &crate::secret::ClusterSecretSet) -> Vec<u8> {
    use sha2::Digest as _;
    let mut h = sha2::Sha384::new();
    for s in set.accepted() {
        h.update((s.len() as u64).to_be_bytes());
        h.update(s);
    }
    h.finalize().to_vec()
}

/// The auto-mode settings besides the secret set (issue #2454).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoOptions {
    /// The algorithm of this node's CA and leaves (`NANOBPMN_CLUSTER_TLS_SIG`).
    pub alg: cluster_ca::SigAlg,
    /// Handshake signatures a leaf key makes before it is retired
    /// (`NANOBPMN_CLUSTER_TLS_LEAF_MAX_SIGNATURES`).
    pub max_signatures: u64,
    /// Whether an `mldsa65` node also trusts the classical P-384 auto CA
    /// (`NANOBPMN_CLUSTER_TLS_TRUST_LEGACY`), for a rolling upgrade only.
    /// While set, cluster authentication is not post-quantum.
    pub trust_legacy: bool,
}

impl Default for AutoOptions {
    fn default() -> Self {
        Self {
            alg: kernel::DEFAULT_SIG_ALG,
            max_signatures: kernel::DEFAULT_LEAF_MAX_SIGNATURES,
            trust_legacy: false,
        }
    }
}

/// Selects the auto-mode signature algorithm (issue #2454): `ecdsa-p384`
/// (default) or `mldsa65` (opt-in).
pub const CLUSTER_TLS_SIG_ENV: &str = "NANOBPMN_CLUSTER_TLS_SIG";
/// Caps the handshake signatures of one auto-mode leaf key (default 1000).
pub const CLUSTER_TLS_LEAF_MAX_SIGNATURES_ENV: &str = "NANOBPMN_CLUSTER_TLS_LEAF_MAX_SIGNATURES";
/// Lets an `mldsa65` node also trust the classical P-384 auto CA during a
/// rolling upgrade (default `false`). Remove it once every node has rotated.
pub const CLUSTER_TLS_TRUST_LEGACY_ENV: &str = "NANOBPMN_CLUSTER_TLS_TRUST_LEGACY";

impl AutoOptions {
    /// Reads [`CLUSTER_TLS_SIG_ENV`] and [`CLUSTER_TLS_LEAF_MAX_SIGNATURES_ENV`]
    /// through `lookup` (blank = unset). An unknown value is an error, never a
    /// silent fallback.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let get = |n: &str| lookup(n).filter(|v| !v.trim().is_empty());
        let alg = match get(CLUSTER_TLS_SIG_ENV) {
            None => kernel::DEFAULT_SIG_ALG,
            Some(v) => kernel::parse_sig_alg(v.as_bytes()).ok_or_else(|| {
                format!("{CLUSTER_TLS_SIG_ENV} must be `mldsa65` or `ecdsa-p384`")
            })?,
        };
        let max_signatures = match get(CLUSTER_TLS_LEAF_MAX_SIGNATURES_ENV) {
            None => kernel::DEFAULT_LEAF_MAX_SIGNATURES,
            Some(v) => v
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|n| *n >= 1)
                .ok_or_else(|| {
                    format!("{CLUSTER_TLS_LEAF_MAX_SIGNATURES_ENV} must be a whole number >= 1")
                })?,
        };
        let trust_legacy = match get(CLUSTER_TLS_TRUST_LEGACY_ENV) {
            None => false,
            Some(v) => match v.trim().to_ascii_lowercase().as_str() {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => {
                    return Err(format!(
                        "{CLUSTER_TLS_TRUST_LEGACY_ENV} must be `true` or `false`"
                    ));
                }
            },
        };
        Ok(Self {
            alg,
            max_signatures,
            trust_legacy,
        })
    }
}

struct AutoMaterial {
    issuer: Arc<cluster_ca::Issuer>,
    leaf: Arc<LeafSlot>,
    roots: Arc<rustls::RootCertStore>,
    ca_spkis: Vec<Vec<u8>>,
}

/// Whether a node with `alg` and `trust_legacy` refuses the P-384 auto CA.
fn rejects_legacy(alg: cluster_ca::SigAlg, trust_legacy: bool) -> bool {
    !kernel::trusts_ca_alg(alg, cluster_ca::SigAlg::EcdsaP384, trust_legacy)
}

impl AutoTls {
    /// Auto-mode material for a single `secret`, issued now (tests, tooling).
    pub fn from_secret(secret: &[u8], node_label: &str) -> Result<Self, ClusterTlsError> {
        Self::from_set(
            crate::secret::ClusterSecretSet::single(secret.to_vec()),
            node_label,
        )
    }

    /// [`Self::from_secret`] with explicit [`AutoOptions`].
    pub fn from_secret_with(
        secret: &[u8],
        node_label: &str,
        options: AutoOptions,
    ) -> Result<Self, ClusterTlsError> {
        let shared = Arc::new(crate::secret::SharedClusterSecrets::new(
            crate::secret::ClusterSecretSet::single(secret.to_vec()),
        ));
        Self::new_with(
            shared,
            node_label.to_string(),
            time::OffsetDateTime::now_utc(),
            options,
        )
    }

    /// Auto-mode material for a fixed secret `set` (leaf from its `current`,
    /// trust in every accepted secret's CA), issued now (tests, tooling).
    pub fn from_set(
        set: crate::secret::ClusterSecretSet,
        node_label: &str,
    ) -> Result<Self, ClusterTlsError> {
        let shared = Arc::new(crate::secret::SharedClusterSecrets::new(set));
        Self::new(
            shared,
            node_label.to_string(),
            time::OffsetDateTime::now_utc(),
        )
    }

    /// Derives the CA(s) and issues the first leaf at `now`, with the default
    /// [`AutoOptions`].
    pub fn new(
        secrets: Arc<crate::secret::SharedClusterSecrets>,
        node_label: String,
        now: time::OffsetDateTime,
    ) -> Result<Self, ClusterTlsError> {
        Self::new_with(secrets, node_label, now, AutoOptions::default())
    }

    /// Derives the CA(s) and issues the first leaf at `now`.
    pub fn new_with(
        secrets: Arc<crate::secret::SharedClusterSecrets>,
        node_label: String,
        now: time::OffsetDateTime,
        options: AutoOptions,
    ) -> Result<Self, ClusterTlsError> {
        let set = secrets.load();
        let m = Self::material(&set, &node_label, options.alg, options.trust_legacy, now)?;
        if options.alg == cluster_ca::SigAlg::MlDsa65 && options.trust_legacy {
            tracing::warn!(
                "cluster TLS: {CLUSTER_TLS_TRUST_LEGACY_ENV}=true: this mldsa65 node also \
                 trusts the classical ECDSA P-384 cluster CA, so cluster authentication is \
                 NOT post-quantum. Remove it once every node runs mldsa65."
            );
        }
        Ok(Self {
            identity: Arc::new(RotatingIdentity {
                current: std::sync::RwLock::new(m.leaf),
                issuer: std::sync::RwLock::new(m.issuer),
                ca_spkis: std::sync::RwLock::new(m.ca_spkis),
                node_label,
                max_signatures: options.max_signatures,
                over_cap: std::sync::atomic::AtomicU64::new(0),
            }),
            trust: Arc::new(AutoTrust {
                roots: std::sync::RwLock::new(m.roots),
                rejects_legacy: rejects_legacy(options.alg, options.trust_legacy),
            }),
            trust_legacy: options.trust_legacy,
            state: std::sync::Mutex::new(AutoState {
                fingerprint: secrets_fingerprint(&set),
                issued_at: now.unix_timestamp(),
            }),
            leaf_issuances: std::sync::atomic::AtomicU64::new(1),
            secrets,
        })
    }

    fn material(
        set: &crate::secret::ClusterSecretSet,
        node_label: &str,
        alg: cluster_ca::SigAlg,
        trust_legacy: bool,
        now: time::OffsetDateTime,
    ) -> Result<AutoMaterial, ClusterTlsError> {
        let ca_err = |e: cluster_ca::CaError| ClusterTlsError::Rustls(e.to_string());
        let issuer = Arc::new(cluster_ca::derive_ca(set.current(), alg).map_err(ca_err)?);
        let mut roots = rustls::RootCertStore::empty();
        let mut ca_spkis = Vec::new();
        for secret in set.accepted() {
            for a in cluster_ca::ALL_SIG_ALGS {
                if !kernel::trusts_ca_alg(alg, a, trust_legacy) {
                    continue;
                }
                let ca = cluster_ca::derive_ca(secret, a).map_err(ca_err)?;
                ca_spkis.push(ca.spki_der().to_vec());
                roots
                    .add(ca.cert_der())
                    .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?;
            }
        }
        let leaf = issue_slot(&issuer, node_label, &ca_spkis, now)?;
        Ok(AutoMaterial {
            issuer,
            leaf: Arc::new(leaf),
            roots: Arc::new(roots),
            ca_spkis,
        })
    }

    /// Re-issues the leaf (and re-derives the trusted CAs) when
    /// [`kernel::should_rotate`] says so. Only new handshakes see the change.
    /// Returns whether a rotation happened.
    pub fn maybe_rotate(&self, now: time::OffsetDateTime) -> Result<bool, ClusterTlsError> {
        let set = self.secrets.load();
        let fingerprint = secrets_fingerprint(&set);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let age = now.unix_timestamp().saturating_sub(state.issued_at).max(0) as u64;
        if !kernel::should_rotate(
            state.fingerprint != fingerprint,
            age,
            cluster_ca::AUTO_LEAF_LIFETIME.as_secs(),
        ) {
            return Ok(false);
        }
        self.rotate_locked(&mut state, &set, fingerprint, now)?;
        Ok(true)
    }

    /// Forces a rotation now (tests and operators' SIGHUP-style hooks).
    pub fn rotate_now(&self, now: time::OffsetDateTime) -> Result<(), ClusterTlsError> {
        let set = self.secrets.load();
        let fingerprint = secrets_fingerprint(&set);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        self.rotate_locked(&mut state, &set, fingerprint, now)
    }

    fn rotate_locked(
        &self,
        state: &mut AutoState,
        set: &crate::secret::ClusterSecretSet,
        fingerprint: Vec<u8>,
        now: time::OffsetDateTime,
    ) -> Result<(), ClusterTlsError> {
        let m = Self::material(
            set,
            &self.identity.node_label,
            self.alg(),
            self.trust_legacy,
            now,
        )?;
        {
            *self
                .identity
                .issuer
                .write()
                .unwrap_or_else(|e| e.into_inner()) = m.issuer;
            *self
                .identity
                .ca_spkis
                .write()
                .unwrap_or_else(|e| e.into_inner()) = m.ca_spkis;
            *self
                .identity
                .current
                .write()
                .unwrap_or_else(|e| e.into_inner()) = m.leaf;
        }
        *self.trust.roots.write().unwrap_or_else(|e| e.into_inner()) = m.roots;
        state.fingerprint = fingerprint;
        state.issued_at = now.unix_timestamp();
        self.leaf_issuances
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tracing::info!(
            alg = cluster_ca::sig_alg_name(self.alg()),
            "cluster TLS: issued a new auto-mode node certificate"
        );
        Ok(())
    }

    /// The algorithm of this node's CA and leaves.
    pub fn alg(&self) -> cluster_ca::SigAlg {
        self.identity
            .issuer
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .alg()
    }

    /// The current leaf certificate (DER), for tests and diagnostics.
    pub fn current_leaf(&self) -> CertificateDer<'static> {
        let key = self.identity.slot().key.clone();
        key.cert
            .first()
            .cloned()
            .unwrap_or_else(|| CertificateDer::from(Vec::new()))
    }

    /// Handshake signatures reserved on the current leaf key so far.
    pub fn current_leaf_signatures(&self) -> u64 {
        self.identity
            .slot()
            .used
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Handshake signatures made past the per-leaf cap (each by the cached
    /// leaf: a handshake never issues a new one).
    pub fn signatures_over_cap(&self) -> u64 {
        self.identity
            .over_cap
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Leaf certificates this node's CA has signed: one at startup plus one per
    /// scheduled rotation. Test hook proving that handshakes never make the CA
    /// sign (issue #2454).
    pub fn leaf_issuances(&self) -> u64 {
        self.leaf_issuances
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The public keys (SPKI DER) of every trusted derived CA. The current
    /// handshake key is never one of them (issue #2454, CA key exposure).
    pub fn trusted_ca_spkis(&self) -> Vec<Vec<u8>> {
        self.identity
            .ca_spkis
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// The internal listener's configuration: mutual TLS against the derived CAs.
    pub fn server_config(
        &self,
        mode: nano_tls::PqMode,
    ) -> Result<Arc<rustls::ServerConfig>, ClusterTlsError> {
        let verifier = Arc::new(AutoClientVerifier {
            trust: Arc::clone(&self.trust),
            provider: provider(mode),
        });
        let config = rustls::ServerConfig::builder_with_provider(provider(mode))
            .with_safe_default_protocol_versions()
            .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(
                Arc::clone(&self.identity) as Arc<dyn rustls::server::ResolvesServerCert>
            );
        Ok(Arc::new(without_server_resumption(config)))
    }

    /// The peer uplink's configuration: trusts only the derived CAs, verifies
    /// the [`cluster_ca::AUTO_SERVER_NAME`] identity, presents this node's leaf.
    pub fn client_config(
        &self,
        mode: nano_tls::PqMode,
    ) -> Result<Arc<rustls::ClientConfig>, ClusterTlsError> {
        let verifier = Arc::new(AutoServerVerifier {
            trust: Arc::clone(&self.trust),
            provider: provider(mode),
        });
        let config = rustls::ClientConfig::builder_with_provider(provider(mode))
            .with_safe_default_protocol_versions()
            .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_client_cert_resolver(
                Arc::clone(&self.identity) as Arc<dyn rustls::client::ResolvesClientCert>
            );
        Ok(Arc::new(without_client_resumption(config)))
    }
}

/// Issues a fresh leaf from `issuer` and loads it as a rustls signing key.
/// The leaf key is checked against every trusted CA key, so the CA key type
/// can never reach rustls (issue #2454).
fn issue_slot(
    issuer: &cluster_ca::Issuer,
    node_label: &str,
    ca_spkis: &[Vec<u8>],
    now: time::OffsetDateTime,
) -> Result<LeafSlot, ClusterTlsError> {
    let leaf = cluster_ca::auto_leaf(issuer, node_label, now)
        .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?;
    let leaf_spki = cluster_ca::cert_spki_der(&leaf.cert)
        .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?;
    if ca_spkis.contains(&leaf_spki) {
        return Err(ClusterTlsError::Policy(
            "refusing to sign handshakes with a CA key".into(),
        ));
    }
    let signing = nano_tls::provider_for(nano_tls::mode())
        .key_provider
        .load_private_key(leaf.key)
        .map_err(|e| ClusterTlsError::Rustls(e.to_string()))?;
    Ok(LeafSlot {
        key: Arc::new(rustls::sign::CertifiedKey::new(
            vec![leaf.cert, issuer.cert_der()],
            signing,
        )),
        used: std::sync::atomic::AtomicU64::new(0),
    })
}

/// Auto-mode trust rotates under long-lived cached configs, so a resumed
/// session would skip certificate verification against the *current* roots:
/// a peer whose CA was retired could resume, and an outbound link could send
/// the new cluster secret to it. Every handshake must therefore be a full one.
fn without_server_resumption(mut config: rustls::ServerConfig) -> rustls::ServerConfig {
    config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
    config.ticketer = Arc::new(NoTickets);
    config.send_tls13_tickets = 0;
    config
}

/// Client side of [`without_server_resumption`].
fn without_client_resumption(mut config: rustls::ClientConfig) -> rustls::ClientConfig {
    config.resumption = rustls::client::Resumption::disabled();
    config
}

/// A ticketer that never issues tickets (rustls's default server config has none,
/// set explicitly so a future builder default cannot re-enable resumption).
#[derive(Debug)]
struct NoTickets;

impl rustls::server::ProducesTickets for NoTickets {
    fn enabled(&self) -> bool {
        false
    }
    fn lifetime(&self) -> u32 {
        0
    }
    fn encrypt(&self, _plain: &[u8]) -> Option<Vec<u8>> {
        None
    }
    fn decrypt(&self, _cipher: &[u8]) -> Option<Vec<u8>> {
        None
    }
}

/// One auto-mode leaf and the handshake signatures reserved on its key.
#[derive(Debug)]
struct LeafSlot {
    key: Arc<rustls::sign::CertifiedKey>,
    used: std::sync::atomic::AtomicU64,
}

/// This node's swappable auto-mode identity. Every handshake signs with the
/// cached current leaf and counts the signature; signatures past the cap
/// ([`kernel::may_sign`]) are counted and logged, never answered by issuing
/// a leaf (issue #2454). Only startup and the scheduled rotation swap the
/// leaf; established links are unaffected.
#[derive(Debug)]
struct RotatingIdentity {
    current: std::sync::RwLock<Arc<LeafSlot>>,
    issuer: std::sync::RwLock<Arc<cluster_ca::Issuer>>,
    ca_spkis: std::sync::RwLock<Vec<Vec<u8>>>,
    node_label: String,
    max_signatures: u64,
    over_cap: std::sync::atomic::AtomicU64,
}

impl RotatingIdentity {
    fn slot(&self) -> Arc<LeafSlot> {
        Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// The key for one handshake signature: always the cached current leaf.
    /// A handshake never issues a certificate, so an unauthenticated peer can
    /// never make the derived CA sign (issue #2454). Leaves are issued only at
    /// startup and by the scheduled rotation ([`AutoTls::maybe_rotate`]). A
    /// leaf past its signature cap keeps signing; the excess is counted and
    /// logged once per leaf so an operator can react.
    fn reserve(&self) -> Option<Arc<rustls::sign::CertifiedKey>> {
        use std::sync::atomic::Ordering;
        let slot = self.slot();
        let used = slot.used.fetch_add(1, Ordering::SeqCst);
        if !kernel::may_sign(used, self.max_signatures) {
            self.over_cap.fetch_add(1, Ordering::SeqCst);
            link_stats()
                .leaf_over_cap_signatures
                .fetch_add(1, Ordering::Relaxed);
            if used == self.max_signatures.max(1) {
                tracing::warn!(
                    cap = self.max_signatures,
                    "cluster TLS: the auto-mode leaf key passed its handshake signature cap; \
                     it is replaced at the next scheduled rotation (half its lifetime). Restrict who can reach \
                     /cluster (see docs/security/cluster.md)"
                );
            }
        }
        Some(Arc::clone(&slot.key))
    }
}

impl rustls::server::ResolvesServerCert for RotatingIdentity {
    fn resolve(
        &self,
        _hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        self.reserve()
    }
}

impl rustls::client::ResolvesClientCert for RotatingIdentity {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[rustls::SignatureScheme],
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        self.reserve()
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// The swappable set of trusted auto-mode CAs.
#[derive(Debug)]
struct AutoTrust {
    roots: std::sync::RwLock<Arc<rustls::RootCertStore>>,
    /// This node is `mldsa65` without `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY`,
    /// so a P-384 peer is refused (and the refusal names the flag).
    rejects_legacy: bool,
}

impl AutoTrust {
    fn roots(&self) -> Arc<rustls::RootCertStore> {
        Arc::clone(&self.roots.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Passes `result` through, logging an operator-actionable error when it
    /// refused a peer only because its certificate is classical P-384.
    fn explain<T>(
        &self,
        end_entity: &CertificateDer<'_>,
        result: Result<T, rustls::Error>,
    ) -> Result<T, rustls::Error> {
        if result.is_err()
            && self.rejects_legacy
            && cluster_ca::cert_sig_alg(end_entity).ok().flatten()
                == Some(cluster_ca::SigAlg::EcdsaP384)
        {
            tracing::error!(
                "cluster TLS: refused a peer with a classical ECDSA P-384 cluster certificate: \
                 this node runs mldsa65 and trusts only ML-DSA-65 CAs. During a rolling \
                 upgrade set {CLUSTER_TLS_TRUST_LEGACY_ENV}=true on the mldsa65 nodes until \
                 every node has rotated."
            );
        }
        result
    }
}

/// Verifies a peer server's chain against the derived CAs and the fixed
/// [`cluster_ca::AUTO_SERVER_NAME`], whatever host the peer URL named.
#[derive(Debug)]
struct AutoServerVerifier {
    trust: Arc<AutoTrust>,
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl AutoServerVerifier {
    fn inner(&self) -> Result<Arc<rustls::client::WebPkiServerVerifier>, rustls::Error> {
        rustls::client::WebPkiServerVerifier::builder_with_provider(
            self.trust.roots(),
            Arc::clone(&self.provider),
        )
        .build()
        .map_err(|e| rustls::Error::General(e.to_string()))
    }
}

impl rustls::client::danger::ServerCertVerifier for AutoServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        let name = rustls::pki_types::ServerName::try_from(cluster_ca::AUTO_SERVER_NAME)
            .map_err(|e| rustls::Error::General(e.to_string()))?;
        let result = self.inner().and_then(|v| {
            v.verify_server_cert(end_entity, intermediates, &name, ocsp_response, now)
        });
        self.trust.explain(end_entity, result)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Requires a client certificate chaining to a derived CA.
#[derive(Debug)]
struct AutoClientVerifier {
    trust: Arc<AutoTrust>,
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl rustls::server::danger::ClientCertVerifier for AutoClientVerifier {
    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
        let result = rustls::server::WebPkiClientVerifier::builder_with_provider(
            self.trust.roots(),
            Arc::clone(&self.provider),
        )
        .build()
        .map_err(|e| rustls::Error::General(e.to_string()))
        .and_then(|v| v.verify_client_cert(end_entity, intermediates, now));
        self.trust.explain(end_entity, result)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

impl ClusterTlsPaths {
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
/// groups, with the cluster channel's signature policy: no ECDSA P-256
/// (issue #2575). Used for every cluster verifier, client and server side.
pub fn provider(mode: nano_tls::PqMode) -> Arc<rustls::crypto::CryptoProvider> {
    let mut p = nano_tls::provider_for(mode);
    p.signature_verification_algorithms = no_p256_algorithms(p.signature_verification_algorithms);
    Arc::new(p)
}

/// `base` without ECDSA P-256: no `ECDSA_NISTP256_SHA256` handshake
/// signatures, and no certificate signature by a P-256 key. Computed once
/// (the algorithm tables are `'static`).
pub fn no_p256_algorithms(
    base: rustls::crypto::WebPkiSupportedAlgorithms,
) -> rustls::crypto::WebPkiSupportedAlgorithms {
    type Alg = &'static dyn rustls::pki_types::SignatureVerificationAlgorithm;
    static FILTERED: std::sync::OnceLock<rustls::crypto::WebPkiSupportedAlgorithms> =
        std::sync::OnceLock::new();
    *FILTERED.get_or_init(|| {
        let keep = |a: &Alg| a.public_key_alg_id() != rustls::pki_types::alg_id::ECDSA_P256;
        let all: Vec<Alg> = base.all.iter().copied().filter(keep).collect();
        let mapping: Vec<(rustls::SignatureScheme, &'static [Alg])> = base
            .mapping
            .iter()
            .filter(|(scheme, _)| *scheme != rustls::SignatureScheme::ECDSA_NISTP256_SHA256)
            .filter_map(|(scheme, algs)| {
                let kept: Vec<Alg> = algs.iter().copied().filter(keep).collect();
                (!kept.is_empty()).then(|| (*scheme, &*Vec::leak(kept)))
            })
            .collect();
        rustls::crypto::WebPkiSupportedAlgorithms {
            all: Vec::leak(all),
            mapping: Vec::leak(mapping),
        }
    })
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
    } else if plaintext_eligible(peer, loopback_plaintext) {
        Some(false)
    } else {
        None
    }
}

/// Whether `peer` may ever be served plaintext by a [`TlsListener`]: only a
/// loopback peer (IPv4-mapped included) on a listener that opted in. The
/// single source for both admission (slot before spawn) and classification.
fn plaintext_eligible(peer: SocketAddr, loopback_plaintext: bool) -> bool {
    loopback_plaintext && peer.ip().to_canonical().is_loopback()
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
    _acceptor_task: Arc<AcceptorGuard>,
}

/// Aborts the accept loop once every listener fed by it is dropped. Shared
/// by both halves of [`split_public_listener`], so one half ending (e.g. the
/// TLS side's `serve` returning) never stops the other half accepting.
struct AcceptorGuard(tokio::task::AbortHandle);

impl Drop for AcceptorGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl TlsListener {
    /// Wraps `listener`, terminating TLS with `config`. Must be called inside a
    /// tokio runtime.
    ///
    /// Every connection passes the installed [`Admission`] gate (peer source
    /// address, per-source handshake rate) before its handshake (#2454).
    pub fn new(listener: TcpListener, config: Arc<rustls::ServerConfig>) -> std::io::Result<Self> {
        Self::build(listener, config, false, Some(Admission::effective()))
    }

    /// [`Self::new`] with an explicit admission gate.
    pub fn with_admission(
        listener: TcpListener,
        config: Arc<rustls::ServerConfig>,
        admission: Arc<Admission>,
    ) -> std::io::Result<Self> {
        Self::build(listener, config, false, Some(admission))
    }

    /// Like [`Self::new`], but a connection from a loopback peer that does not
    /// open with a TLS handshake is served as plaintext on the same port
    /// (issue #2627: in-process workers, trigger drivers and console proxies
    /// dial `http://127.0.0.1:<port>`). Any other non-TLS connection is
    /// dropped before HTTP is read.
    ///
    /// This is the **public** HTTPS listener: its clients are ordinary HTTPS
    /// clients, not cluster peers, so it never passes the cluster
    /// [`Admission`] gate (peer-only source filter, per-source handshake rate)
    /// and never records a cluster link. Only the concurrent-handshake cap and
    /// handshake timeout bound it.
    pub fn with_loopback_plaintext(
        listener: TcpListener,
        config: Arc<rustls::ServerConfig>,
    ) -> std::io::Result<Self> {
        Self::build(listener, config, true, None)
    }

    /// `admission` is `Some` for a cluster listener (gate + link accounting)
    /// and `None` for the public HTTPS listener.
    fn build(
        listener: TcpListener,
        config: Arc<rustls::ServerConfig>,
        loopback_plaintext: bool,
        admission: Option<Arc<Admission>>,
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
                let _ = stream.set_nodelay(true);
                let acceptor = acceptor.clone();
                let conn_tx = tx.clone();
                let admission = admission.clone();
                let slots = Arc::clone(&slots);
                // A peer that can never be served plaintext takes its handshake
                // slot before a task is spawned, so the cap bounds its socket
                // and task (a silent remote flood cannot pile up behind the
                // peek). A loopback-plaintext-eligible peer is classified first
                // and only takes a slot for TLS, so idle or stalled remote
                // clients holding every slot never delay loopback plaintext.
                let early_permit = if plaintext_eligible(addr, loopback_plaintext) {
                    None
                } else {
                    match Arc::clone(&slots).try_acquire_owned() {
                        Ok(permit) => Some(permit),
                        Err(_) => continue,
                    }
                };
                tokio::spawn(async move {
                    let mut first = [0u8; 1];
                    let peeked =
                        tokio::time::timeout(HANDSHAKE_TIMEOUT, stream.peek(&mut first)).await;
                    if !matches!(peeked, Ok(Ok(1))) {
                        return;
                    }
                    let served = match classify_first_byte(first[0], addr, loopback_plaintext) {
                        None => return,
                        Some(false) => ServedStream::Plain(stream),
                        Some(true) => {
                            let _permit = match early_permit {
                                Some(permit) => permit,
                                None => match slots.try_acquire_owned() {
                                    Ok(permit) => permit,
                                    Err(_) => return,
                                },
                            };
                            let accepted = match admission.as_deref() {
                                Some(gate) => admit_and_accept(gate, &acceptor, stream, addr).await,
                                None => accept_public(&acceptor, stream).await,
                            };
                            match accepted {
                                Some(tls) => ServedStream::Tls(Box::new(tls)),
                                None => return,
                            }
                        }
                    };
                    let _ = conn_tx.send((served, addr)).await;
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
            _acceptor_task: Arc::new(AcceptorGuard(acceptor_task)),
        })
    }
}

/// Admits `stream` through `admission` (refused sources are closed before any
/// TLS byte is read, so they never make this node sign), then completes the
/// handshake within [`HANDSHAKE_TIMEOUT`] and records the link.
async fn admit_and_accept(
    admission: &Admission,
    acceptor: &tokio_rustls::TlsAcceptor,
    stream: TcpStream,
    addr: SocketAddr,
) -> Option<TlsStream<TcpStream>> {
    // One deadline covers admission (which may resolve peer DNS) and the TLS
    // handshake, so a slow resolver cannot hold a handshake permit past it.
    let tls = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        admission.admit(addr.ip()).await.ok()?;
        acceptor.accept(stream).await.ok()
    })
    .await
    .ok()??;
    crate::cluster_link::record_link(LinkDirection::Inbound, tls.get_ref().1, &addr.to_string());
    Some(tls)
}

/// Completes a public HTTPS handshake within [`HANDSHAKE_TIMEOUT`]: no
/// cluster admission and no cluster link record.
async fn accept_public(
    acceptor: &tokio_rustls::TlsAcceptor,
    stream: TcpStream,
) -> Option<TlsStream<TcpStream>> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream))
        .await
        .ok()?
        .ok()
}

/// Whether a connection whose first byte is `first` speaks TLS. Plaintext
/// HTTP starts with an ASCII method letter, never `0x16`.
pub fn is_tls_client_hello(first: u8) -> bool {
    first == TLS_HANDSHAKE_RECORD
}

/// The plaintext half of [`split_public_listener`]: every connection that did
/// not open with a TLS handshake, unchanged (nothing is consumed).
pub struct SniffedPlainListener {
    rx: mpsc::Receiver<(TcpStream, SocketAddr)>,
    local_addr: SocketAddr,
    _acceptor_task: Arc<AcceptorGuard>,
}

impl axum::serve::Listener for SniffedPlainListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.rx.recv().await {
            Some(pair) => pair,
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, SniffedPlainListener>>
    for crate::PeerAddr
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, SniffedPlainListener>) -> Self {
        crate::PeerAddr(*stream.remote_addr())
    }
}

/// Splits the public listener by its first byte (auto-mode cluster TLS,
/// #2575): connections that open with a TLS handshake are terminated with
/// the cluster's mutual-TLS `config` and yielded by the returned
/// [`TlsListener`] (`/cluster` plus the public app, for authenticated peers'
/// console probes); every other connection is
/// yielded untouched by the [`SniffedPlainListener`] (the public HTTP app).
/// Peers keep dialling the same `NANOBPMN_NODES` address, now over TLS.
///
/// The first-byte peek takes no handshake slot, and a TLS handshake that finds
/// every slot busy is dropped rather than waited for, so idle or slow clients
/// can never block the accept loop and starve the public plaintext API.
pub fn split_public_listener(
    listener: TcpListener,
    config: Arc<rustls::ServerConfig>,
) -> std::io::Result<(SniffedPlainListener, TlsListener)> {
    split_public_listener_with_admission(listener, config, Admission::effective())
}

/// [`split_public_listener`] with an explicit admission gate. The gate applies
/// to the TLS (cluster) half only; the plaintext public API is untouched.
pub fn split_public_listener_with_admission(
    listener: TcpListener,
    config: Arc<rustls::ServerConfig>,
    admission: Arc<Admission>,
) -> std::io::Result<(SniffedPlainListener, TlsListener)> {
    let local_addr = listener.local_addr()?;
    let acceptor = tokio_rustls::TlsAcceptor::from(config);
    let (plain_tx, plain_rx) = mpsc::channel(64);
    let (tls_tx, tls_rx) = mpsc::channel(64);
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
            let _ = stream.set_nodelay(true);
            let acceptor = acceptor.clone();
            let conn_plain = plain_tx.clone();
            let conn_tls = tls_tx.clone();
            let slots = Arc::clone(&slots);
            let admission = admission.clone();
            tokio::spawn(async move {
                let mut first = [0u8; 1];
                let peeked = tokio::time::timeout(HANDSHAKE_TIMEOUT, stream.peek(&mut first)).await;
                if !matches!(peeked, Ok(Ok(1))) {
                    return;
                }
                if !is_tls_client_hello(first[0]) {
                    let _ = conn_plain.send((stream, addr)).await;
                    return;
                }
                let Ok(_permit) = slots.try_acquire_owned() else {
                    return;
                };
                if let Some(tls) = admit_and_accept(&admission, &acceptor, stream, addr).await {
                    let _ = conn_tls
                        .send((ServedStream::Tls(Box::new(tls)), addr))
                        .await;
                }
            });
            if plain_tx.is_closed() && tls_tx.is_closed() {
                return;
            }
        }
    })
    .abort_handle();
    let guard = Arc::new(AcceptorGuard(acceptor_task));
    let tls = TlsListener {
        rx: tls_rx,
        local_addr,
        _acceptor_task: Arc::clone(&guard),
    };
    Ok((
        SniffedPlainListener {
            rx: plain_rx,
            local_addr,
            _acceptor_task: guard,
        },
        tls,
    ))
}

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, TlsListener>>
    for crate::PeerAddr
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, TlsListener>) -> Self {
        crate::PeerAddr(*stream.remote_addr())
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
    fn upgrade_plaintext_url_preserves_effective_port() {
        let u = |s: &str| super::upgrade_plaintext_url(s);
        assert_eq!(u("http://node-a").as_deref(), Some("https://node-a:80"));
        assert_eq!(u("HTTP://node-a").as_deref(), Some("https://node-a:80"));
        assert_eq!(u("Ws://n:8080/c").as_deref(), Some("wss://n:8080/c"));
        assert_eq!(
            u("http://node-a/x?y").as_deref(),
            Some("https://node-a:80/x?y")
        );
        assert_eq!(
            u("ws://node-a/cluster").as_deref(),
            Some("wss://node-a:80/cluster")
        );
        assert_eq!(
            u("ws://n:8080/cluster").as_deref(),
            Some("wss://n:8080/cluster")
        );
        assert_eq!(u("http://[::1]").as_deref(), Some("https://[::1]:80"));
        assert_eq!(u("http://[::1]:9/p").as_deref(), Some("https://[::1]:9/p"));
        assert_eq!(u("http://u:p@h/p").as_deref(), Some("https://u:p@h:80/p"));
        assert_eq!(u("https://h"), None);
        assert_eq!(u("wss://h"), None);
    }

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

        use super::super::{
            ClusterTls, ClusterTlsContext, ClusterTlsPaths, client_config, server_config,
        };
        use crate::security::config::ClusterMtlsMode;

        fn ctx() -> ClusterTlsContext {
            ClusterTlsContext {
                has_peers: true,
                ..Default::default()
            }
        }

        fn from_config(
            s: &ClusterMtlsSection,
            files: &WatchedFileFactory,
        ) -> Result<Option<ClusterTlsPaths>, ConfigError> {
            Ok(match super::super::from_config(s, files, &ctx())? {
                ClusterTls::Files(p) => Some(p),
                ClusterTls::Off | ClusterTls::Plaintext => None,
                ClusterTls::Auto(_) => panic!("unexpected auto mode"),
            })
        }
        use crate::security::config::ClusterMtlsSection;
        use crate::security::{ConfigError, WatchedFileFactory};

        struct Ca {
            cert: Certificate,
            key: KeyPair,
        }

        impl Ca {
            fn issuer(&self) -> rcgen::Issuer<'static, &KeyPair> {
                rcgen::Issuer::from_ca_cert_der(self.cert.der(), &self.key).unwrap()
            }
        }

        fn ca(name: &str) -> Ca {
            let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, name);
            let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
            let cert = params.self_signed(&key).unwrap();
            Ca { cert, key }
        }

        /// A CA with an ECDSA P-256 key (must be refused, #2575).
        fn ca_p256(name: &str) -> Ca {
            let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, name);
            let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
            let cert = params.self_signed(&key).unwrap();
            Ca { cert, key }
        }

        /// Writes `<name>.pem`/`<name>.key` for a leaf signed by `ca`.
        fn leaf(dir: &Path, name: &str, ca: &Ca) -> (PathBuf, PathBuf) {
            leaf_with(dir, name, ca, &rcgen::PKCS_ECDSA_P384_SHA384)
        }

        fn leaf_with(
            dir: &Path,
            name: &str,
            ca: &Ca,
            alg: &'static rcgen::SignatureAlgorithm,
        ) -> (PathBuf, PathBuf) {
            let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            params.extended_key_usages = vec![
                ExtendedKeyUsagePurpose::ServerAuth,
                ExtendedKeyUsagePurpose::ClientAuth,
            ];
            let key = KeyPair::generate_for(alg).unwrap();
            let cert = params.signed_by(&key, &ca.issuer()).unwrap();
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
                mode: None,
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
        fn single_node_default_is_unchanged_and_paths_without_mode_are_ignored() {
            let files = WatchedFileFactory::default();
            let single = ClusterTlsContext::default();
            assert!(matches!(
                super::super::from_config(&ClusterMtlsSection::default(), &files, &single),
                Ok(ClusterTls::Plaintext)
            ));
            let ignored = ClusterMtlsSection {
                mode: None,
                enabled: false,
                cert: Some("/absent.pem".into()),
                key: None,
                ca: None,
            };
            assert!(matches!(
                super::super::from_config(&ignored, &files, &single),
                Ok(ClusterTls::Plaintext)
            ));
            let off = ClusterMtlsSection {
                mode: Some(ClusterMtlsMode::Off),
                ..ignored
            };
            assert!(from_config(&off, &files).unwrap().is_none());
        }

        #[test]
        fn mode_selection_from_section_and_env() {
            let files = WatchedFileFactory::default();
            let secrets = Some(std::sync::Arc::new(
                crate::secret::SharedClusterSecrets::new(crate::secret::ClusterSecretSet::single(
                    b"s".to_vec(),
                )),
            ));
            let peers = ClusterTlsContext {
                has_peers: true,
                secrets: secrets.clone(),
                node_label: "0".into(),
                ..Default::default()
            };
            let none = ClusterMtlsSection::default();
            let got = super::super::from_config(&none, &files, &peers).unwrap();
            assert!(
                matches!(got, ClusterTls::Auto(_)),
                "auto is the default with peers"
            );
            assert!(got.is_mutual() && got.upgrades_plaintext_urls());
            let env_off = ClusterTlsContext {
                env_mode: Some("off".into()),
                ..peers.clone()
            };
            assert!(matches!(
                super::super::from_config(&none, &files, &env_off).unwrap(),
                ClusterTls::Off
            ));
            let bogus = ClusterTlsContext {
                env_mode: Some("p256".into()),
                ..peers.clone()
            };
            assert!(super::super::from_config(&none, &files, &bogus).is_err());
            // The file's mode wins over the env shorthand.
            let file_auto = ClusterMtlsSection {
                mode: Some(ClusterMtlsMode::Auto),
                ..Default::default()
            };
            assert!(matches!(
                super::super::from_config(&file_auto, &files, &env_off).unwrap(),
                ClusterTls::Auto(_)
            ));
            // `enabled = true` conflicts with another mode.
            let conflict = ClusterMtlsSection {
                mode: Some(ClusterMtlsMode::Auto),
                enabled: true,
                ..Default::default()
            };
            assert!(super::super::from_config(&conflict, &files, &peers).is_err());
            // Auto without a secret fails closed.
            let no_secret = ClusterTlsContext {
                secrets: None,
                ..peers.clone()
            };
            let err = super::super::from_config(&none, &files, &no_secret).unwrap_err();
            assert!(err.to_string().contains("NANOBPMN_CLUSTER_SECRET"), "{err}");
            // Env files select files mode; auto + files refuses.
            let env_files = ClusterTlsContext {
                env_paths: ClusterTlsPaths {
                    cert: Some(fixture("node.pem")),
                    key: Some(fixture("node.key")),
                    ca: Some(fixture("ca.pem")),
                },
                ..peers.clone()
            };
            assert!(matches!(
                super::super::from_config(&none, &files, &env_files).unwrap(),
                ClusterTls::Files(_)
            ));
            assert!(super::super::from_config(&file_auto, &files, &env_files).is_err());
            // Explicit auto + paths in the SAME section refuses too (each path).
            for which in 0..3 {
                let mut s = ClusterMtlsSection {
                    mode: Some(ClusterMtlsMode::Auto),
                    ..Default::default()
                };
                match which {
                    0 => s.cert = Some(fixture("node.pem")),
                    1 => s.key = Some(fixture("node.key")),
                    _ => s.ca = Some(fixture("ca.pem")),
                }
                let err = super::super::from_config(&s, &files, &peers).unwrap_err();
                assert!(err.to_string().contains("mode `auto`"), "{err}");
            }
            // A partial env identity fails closed.
            let partial = ClusterTlsContext {
                env_paths: ClusterTlsPaths {
                    cert: Some(fixture("node.pem")),
                    ..Default::default()
                },
                ..peers
            };
            assert!(super::super::from_config(&none, &files, &partial).is_err());
        }

        fn fixture(name: &str) -> PathBuf {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/cluster-tls")
                .join(name)
        }

        #[test]
        fn p256_ca_refuses_to_start_and_p256_leaf_cannot_handshake() {
            let dir = tempfile::tempdir().unwrap();
            let weak = ca_p256("weak-ca");
            let weak_path = write_ca(dir.path(), "weak", &weak);
            let (c, k) = leaf(dir.path(), "node", &weak);
            let files = WatchedFileFactory::default();
            let err = from_config(&section(&c, &k, &weak_path), &files).unwrap_err();
            assert!(err.to_string().contains("P-256"), "{err}");
            assert!(
                err.to_string().contains("docs/security/cluster.md"),
                "{err}"
            );

            // A P-256 leaf under a P-384 CA starts (with a warning) but no
            // peer accepts its handshake signature.
            let cluster = ca("cluster-ca");
            let ca_path = write_ca(dir.path(), "cluster", &cluster);
            let (good_c, good_k) = leaf(dir.path(), "good", &cluster);
            let (p256_c, p256_k) =
                leaf_with(dir.path(), "p256", &cluster, &rcgen::PKCS_ECDSA_P256_SHA256);
            let good = from_config(&section(&good_c, &good_k, &ca_path), &files)
                .unwrap()
                .unwrap();
            let p256 = from_config(&section(&p256_c, &p256_k, &ca_path), &files)
                .unwrap()
                .unwrap();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                assert!(handshake(&good, &good).await, "P-384 peers connect");
                assert!(
                    !handshake(&good, &p256).await,
                    "P-256 client rejected on /cluster"
                );
                assert!(
                    !handshake(&p256, &good).await,
                    "P-256 server rejected by the uplink"
                );
            });
        }

        fn auto(
            secret: &[u8],
            current_and_more: &[&[u8]],
            label: &str,
        ) -> std::sync::Arc<super::super::AutoTls> {
            let set = crate::secret::ClusterSecretSet::with_accepted(
                secret.to_vec(),
                current_and_more.iter().map(|s| s.to_vec()).collect(),
            );
            let shared = std::sync::Arc::new(crate::secret::SharedClusterSecrets::new(set));
            std::sync::Arc::new(
                super::super::AutoTls::new(shared, label.into(), time::OffsetDateTime::now_utc())
                    .unwrap(),
            )
        }

        /// One handshake + echo between two auto-mode configs, the client
        /// dialling a host name the leaf does not carry (auto mode verifies
        /// cluster membership, not the URL host).
        async fn auto_handshake(
            server: std::sync::Arc<rustls::ServerConfig>,
            client: std::sync::Arc<rustls::ClientConfig>,
        ) -> bool {
            let (a, b) = tokio::io::duplex(64 * 1024);
            let acceptor = tokio_rustls::TlsAcceptor::from(server);
            let connector = tokio_rustls::TlsConnector::from(client);
            let srv = tokio::spawn(async move {
                let mut tls = acceptor.accept(a).await.ok()?;
                let mut buf = [0u8; 1];
                tls.read_exact(&mut buf).await.ok()?;
                tls.write_all(&buf).await.ok()?;
                tls.flush().await.ok()
            });
            let name = rustls::pki_types::ServerName::try_from("10.0.0.7").unwrap();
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

        fn pq() -> nano_tls::PqMode {
            nano_tls::mode()
        }

        #[tokio::test]
        async fn auto_mode_admits_same_secret_and_rejects_other_secret() {
            let a = auto(b"shared-secret", &[], "0");
            let b = auto(b"shared-secret", &[], "1");
            let other = auto(b"another-secret", &[], "2");
            assert!(
                auto_handshake(
                    a.server_config(pq()).unwrap(),
                    b.client_config(pq()).unwrap()
                )
                .await,
                "nodes with the same secret connect"
            );
            assert!(
                auto_handshake(
                    b.server_config(pq()).unwrap(),
                    a.client_config(pq()).unwrap()
                )
                .await
            );
            assert!(
                !auto_handshake(
                    a.server_config(pq()).unwrap(),
                    other.client_config(pq()).unwrap()
                )
                .await,
                "a peer with another secret is refused by the listener"
            );
            assert!(
                !auto_handshake(
                    other.server_config(pq()).unwrap(),
                    a.client_config(pq()).unwrap()
                )
                .await,
                "a server with another secret is refused by the uplink"
            );
            let leaf = a.current_leaf();
            assert_eq!(
                crate::cluster_ca::cert_sig_alg(&leaf).unwrap(),
                Some(crate::cluster_ca::SigAlg::EcdsaP384),
                "auto mode signs with ECDSA P-384 by default; ML-DSA-65 is opt-in (#2454)"
            );
        }

        #[tokio::test]
        async fn auto_mode_rejects_a_client_certificate_not_signed_by_the_cluster_ca() {
            let node = auto(b"shared-secret", &[], "0");
            // A self-made P-384 CA and leaf, trusting our derived CA so only
            // the listener's check can stop it.
            let dir = tempfile::tempdir().unwrap();
            let rogue = ca("rogue");
            let (c, k) = leaf(dir.path(), "rogue", &rogue);
            let derived = crate::cluster_ca::derive_ca(
                b"shared-secret",
                crate::cluster_ca::SigAlg::EcdsaP384,
            )
            .unwrap();
            let ca_path = dir.path().join("derived.pem");
            std::fs::write(&ca_path, derived.cert_pem()).unwrap();
            let intruder = client_config(&ClusterTlsPaths {
                cert: Some(c),
                key: Some(k),
                ca: Some(ca_path),
            })
            .unwrap();
            assert!(!auto_handshake(node.server_config(pq()).unwrap(), intruder).await);
            // No client certificate at all.
            let anonymous =
                rustls::ClientConfig::builder_with_provider(super::super::provider(pq()))
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .dangerous()
                    .with_custom_certificate_verifier(std::sync::Arc::new(
                        super::super::AutoServerVerifier {
                            trust: std::sync::Arc::clone(&node.trust),
                            provider: super::super::provider(pq()),
                        },
                    ))
                    .with_no_client_auth();
            assert!(
                !auto_handshake(
                    node.server_config(pq()).unwrap(),
                    std::sync::Arc::new(anonymous)
                )
                .await
            );
        }

        /// Reconnects through the same configs and reports both sides' handshake kind.
        async fn second_handshake_kinds(
            server: std::sync::Arc<rustls::ServerConfig>,
            client: std::sync::Arc<rustls::ClientConfig>,
        ) -> (Option<rustls::HandshakeKind>, Option<rustls::HandshakeKind>) {
            let mut kinds = (None, None);
            for _ in 0..2 {
                let (a, b) = tokio::io::duplex(64 * 1024);
                let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::clone(&server));
                let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::clone(&client));
                let srv = tokio::spawn(async move {
                    let mut tls = acceptor.accept(a).await.unwrap();
                    let mut buf = [0u8; 1];
                    tls.read_exact(&mut buf).await.unwrap();
                    tls.write_all(&buf).await.unwrap();
                    tls.flush().await.unwrap();
                    tls.get_ref().1.handshake_kind()
                });
                let name = rustls::pki_types::ServerName::try_from("10.0.0.7").unwrap();
                let mut tls = connector.connect(name, b).await.unwrap();
                tls.write_all(b"x").await.unwrap();
                tls.flush().await.unwrap();
                let mut buf = [0u8; 1];
                tls.read_exact(&mut buf).await.unwrap();
                let client_kind = tls.get_ref().1.handshake_kind();
                kinds = (client_kind, srv.await.unwrap());
            }
            kinds
        }

        /// Trust rotates under cached configs, so a resumed session would skip
        /// verification against the current roots (a retired-CA peer could
        /// resume, or receive the new secret). Every handshake must be full.
        #[tokio::test]
        async fn auto_mode_never_resumes_a_session() {
            let a = auto(b"shared-secret", &[], "0");
            let b = auto(b"shared-secret", &[], "1");
            let (client, server) = second_handshake_kinds(
                a.server_config(pq()).unwrap(),
                b.client_config(pq()).unwrap(),
            )
            .await;
            assert_eq!(client, Some(rustls::HandshakeKind::Full));
            assert_eq!(server, Some(rustls::HandshakeKind::Full));
        }

        #[tokio::test]
        async fn rotation_keeps_established_links_and_new_handshakes_use_the_new_leaf() {
            let a = auto(b"shared-secret", &[], "0");
            let b = auto(b"shared-secret", &[], "1");
            let (x, y) = tokio::io::duplex(64 * 1024);
            let acceptor = tokio_rustls::TlsAcceptor::from(a.server_config(pq()).unwrap());
            let connector = tokio_rustls::TlsConnector::from(b.client_config(pq()).unwrap());
            let srv = tokio::spawn(async move {
                let mut tls = acceptor.accept(x).await.unwrap();
                let mut buf = [0u8; 2];
                tls.read_exact(&mut buf).await.unwrap();
                tls.write_all(&buf).await.unwrap();
                tls.flush().await.unwrap();
            });
            let name = rustls::pki_types::ServerName::try_from("node-a").unwrap();
            let mut link = connector.connect(name, y).await.unwrap();
            link.write_all(b"h").await.unwrap();
            link.flush().await.unwrap();
            let before = a.current_leaf();
            // Rotate both nodes while the link is open.
            let later = time::OffsetDateTime::now_utc() + time::Duration::days(4);
            assert!(a.maybe_rotate(later).unwrap(), "half-life reached");
            assert_ne!(before, a.current_leaf(), "a new leaf was issued");
            assert!(
                !a.maybe_rotate(later).unwrap(),
                "no rotation right after one"
            );
            // Reissue at the real clock so the new leaves are valid now.
            let now = time::OffsetDateTime::now_utc();
            a.rotate_now(now).unwrap();
            b.rotate_now(now).unwrap();
            link.write_all(b"i").await.unwrap();
            link.flush().await.unwrap();
            let mut buf = [0u8; 2];
            link.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"hi", "the established link survived rotation");
            srv.await.unwrap();
            assert!(
                auto_handshake(
                    a.server_config(pq()).unwrap(),
                    b.client_config(pq()).unwrap()
                )
                .await,
                "new handshakes work with the rotated leaves"
            );
        }

        #[tokio::test]
        async fn secret_rotation_does_not_split_the_cluster() {
            let link = |x: &std::sync::Arc<super::super::AutoTls>,
                        y: &std::sync::Arc<super::super::AutoTls>| {
                (
                    x.server_config(pq()).unwrap(),
                    y.client_config(pq()).unwrap(),
                )
            };
            // Phase 1 of the runbook: every node accepts `next` while still
            // presenting `current`. A half-rolled cluster stays connected.
            let a = auto(b"old-secret", &[b"new-secret"], "0");
            let b = auto(b"old-secret", &[], "1");
            let (s, c) = link(&a, &b);
            assert!(auto_handshake(s, c).await, "phase 1, mixed");
            // Phase 2: nodes switch `current` to the new secret one by one,
            // still accepting the old one.
            let a = auto(b"new-secret", &[b"old-secret"], "0");
            let b = auto(b"old-secret", &[b"new-secret"], "1");
            let (s, c) = link(&a, &b);
            assert!(auto_handshake(s, c).await, "phase 2, a serves");
            let (s, c) = link(&b, &a);
            assert!(auto_handshake(s, c).await, "phase 2, b serves");
            // Skipping phase 1 splits the cluster: mutual TLS needs trust both ways.
            let stale = auto(b"old-secret", &[], "2");
            let (s, c) = link(&a, &stale);
            assert!(
                !auto_handshake(s, c).await,
                "a peer that never accepted `next`"
            );
        }

        #[test]
        fn expired_node_certificate_refuses_to_start() {
            let dir = tempfile::tempdir().unwrap();
            let cluster = ca("cluster-ca");
            let ca_path = write_ca(dir.path(), "cluster", &cluster);
            let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            params.not_before = time::macros::datetime!(2020-01-01 0:00 UTC);
            params.not_after = time::macros::datetime!(2021-01-01 0:00 UTC);
            let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
            let cert = params.signed_by(&key, &cluster.issuer()).unwrap();
            let (c, k) = (dir.path().join("old.pem"), dir.path().join("old.key"));
            std::fs::write(&c, cert.pem()).unwrap();
            std::fs::write(&k, key.serialize_pem()).unwrap();
            let err = from_config(&section(&c, &k, &ca_path), &WatchedFileFactory::default())
                .unwrap_err();
            assert!(err.to_string().contains("expired"), "{err}");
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

    fn sniff_fixture_config() -> Arc<rustls::ServerConfig> {
        let paths = ClusterTlsPaths {
            cert: Some(fixture("node.pem")),
            key: Some(fixture("node.key")),
            ca: Some(fixture("ca.pem")),
        };
        server_config(&paths).unwrap().unwrap()
    }

    async fn plain_roundtrip(addr: SocketAddr, plain: &mut SniffedPlainListener) {
        use axum::serve::Listener as _;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let (mut served, _) = tokio::time::timeout(Duration::from_secs(5), plain.accept())
            .await
            .expect("plaintext connection must be yielded");
        let mut buf = [0u8; 3];
        served.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"GET");
    }

    /// Idle connections that never send a byte (preconnects, slowloris) and
    /// stalled TLS handshakes must not starve the public plaintext API.
    #[tokio::test]
    async fn sniffed_listener_survives_idle_and_stalled_tls_floods() {
        use tokio::io::AsyncWriteExt as _;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (mut plain, _tls) = split_public_listener(listener, sniff_fixture_config()).unwrap();
        let mut held = Vec::new();
        for _ in 0..(MAX_CONCURRENT_HANDSHAKES + 16) {
            held.push(TcpStream::connect(addr).await.unwrap());
        }
        plain_roundtrip(addr, &mut plain).await;
        // Fill every handshake slot with a TLS record header that never completes.
        for _ in 0..(MAX_CONCURRENT_HANDSHAKES + 16) {
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(&[TLS_HANDSHAKE_RECORD]).await.unwrap();
            held.push(s);
        }
        plain_roundtrip(addr, &mut plain).await;
    }

    /// Issue #2627 review: on a `0.0.0.0` bind loopback workers share the
    /// TLS listener, so idle and stalled-TLS floods must not delay their
    /// plaintext connections.
    #[tokio::test]
    async fn loopback_plaintext_survives_idle_and_stalled_tls_floods() {
        use axum::serve::Listener as _;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut tls =
            TlsListener::with_loopback_plaintext(listener, sniff_fixture_config()).unwrap();
        let mut held = Vec::new();
        for _ in 0..(MAX_CONCURRENT_HANDSHAKES + 16) {
            held.push(TcpStream::connect(addr).await.unwrap());
        }
        for _ in 0..(MAX_CONCURRENT_HANDSHAKES + 16) {
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(&[TLS_HANDSHAKE_RECORD]).await.unwrap();
            held.push(s);
        }
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let (served, _) = tokio::time::timeout(Duration::from_secs(5), tls.accept())
            .await
            .expect("loopback plaintext must be yielded despite the flood");
        let ServedStream::Plain(mut served) = served else {
            panic!("expected plaintext stream");
        };
        let mut buf = [0u8; 3];
        served.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"GET");
    }

    /// Issue #2627 review: a peer that can never be served plaintext must take
    /// its handshake slot before a task is spawned, so a silent flood beyond
    /// the cap is dropped at once instead of holding a socket and task for the
    /// whole handshake timeout.
    #[tokio::test]
    async fn tls_only_listener_drops_silent_flood_beyond_the_cap_immediately() {
        use tokio::io::AsyncReadExt as _;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _tls = TlsListener::new(listener, sniff_fixture_config()).unwrap();
        let mut held = Vec::new();
        for _ in 0..MAX_CONCURRENT_HANDSHAKES {
            held.push(TcpStream::connect(addr).await.unwrap());
        }
        let mut extra = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(3), extra.read(&mut buf))
            .await
            .expect("a connection beyond the cap must be dropped, not parked");
        assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
    }

    #[test]
    fn plaintext_eligibility_is_loopback_and_opt_in_only() {
        let lo: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mapped: SocketAddr = "[::ffff:127.0.0.1]:1".parse().unwrap();
        let remote: SocketAddr = "10.0.0.1:1".parse().unwrap();
        assert!(plaintext_eligible(lo, true));
        assert!(plaintext_eligible(mapped, true));
        assert!(!plaintext_eligible(lo, false));
        assert!(!plaintext_eligible(remote, true));
    }

    /// Dropping the TLS half (its `serve` ending) must not stop the plain half.
    #[tokio::test]
    async fn sniffed_plain_half_outlives_tls_half() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (mut plain, tls) = split_public_listener(listener, sniff_fixture_config()).unwrap();
        drop(tls);
        tokio::task::yield_now().await;
        plain_roundtrip(addr, &mut plain).await;
    }
}

#[cfg(test)]
mod pq_signing_tests {
    use super::*;

    /// #2454 item 10: the handshake signer uses aws-lc-rs ML-DSA in its
    /// default hedged (randomized) mode. Deterministic ML-DSA would sign one
    /// message identically twice and is more exposed to fault attacks.
    #[test]
    fn ml_dsa_handshake_signing_is_hedged() {
        let auto = AutoTls::from_secret_with(
            b"s",
            "0",
            AutoOptions {
                alg: cluster_ca::SigAlg::MlDsa65,
                ..AutoOptions::default()
            },
        )
        .unwrap();
        let slot = auto.identity.slot();
        let signer = slot
            .key
            .key
            .choose_scheme(&[rustls::SignatureScheme::ML_DSA_65])
            .expect("the auto-mode leaf signs ML-DSA-65");
        assert_eq!(signer.scheme(), rustls::SignatureScheme::ML_DSA_65);
        let m = b"the same CertificateVerify transcript";
        let (x, y) = (signer.sign(m).unwrap(), signer.sign(m).unwrap());
        assert_ne!(x, y, "two signatures over one message must differ");
        // Both still verify: randomization, not corruption.
        let leaf = auto.current_leaf();
        let (_, cert) = x509_parser::parse_x509_certificate(&leaf).unwrap();
        let pk = aws_lc_rs::signature::UnparsedPublicKey::new(
            &aws_lc_rs::signature::ML_DSA_65,
            cert.public_key().subject_public_key.data.to_vec(),
        );
        assert!(pk.verify(m, &x).is_ok() && pk.verify(m, &y).is_ok());
    }

    /// `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY` defaults off, parses only
    /// `true`/`false`/`1`/`0`, and an unknown value is an error.
    #[test]
    fn trust_legacy_env_parsing() {
        let parse = |v: Option<&str>| {
            AutoOptions::from_lookup(|n| {
                (n == CLUSTER_TLS_TRUST_LEGACY_ENV)
                    .then_some(v)
                    .flatten()
                    .map(String::from)
            })
        };
        assert!(!parse(None).unwrap().trust_legacy);
        assert!(!parse(Some("  ")).unwrap().trust_legacy);
        assert!(parse(Some("TRUE")).unwrap().trust_legacy);
        assert!(parse(Some("1")).unwrap().trust_legacy);
        assert!(!parse(Some("false")).unwrap().trust_legacy);
        let e = parse(Some("yes")).unwrap_err();
        assert!(e.contains(CLUSTER_TLS_TRUST_LEGACY_ENV), "{e}");
    }

    /// A handshake never makes the CA sign: reserving past the cap keeps
    /// serving the cached leaf and only counts the excess (issue #2454).
    #[test]
    fn reserve_never_issues_a_leaf() {
        let auto = AutoTls::from_secret_with(
            b"s",
            "0",
            AutoOptions {
                alg: cluster_ca::SigAlg::MlDsa65,
                max_signatures: 2,
                trust_legacy: false,
            },
        )
        .unwrap();
        let first = auto.current_leaf();
        for _ in 0..7 {
            let key = auto.identity.reserve().unwrap();
            assert_eq!(key.cert.first().unwrap(), &first);
        }
        assert_eq!(auto.leaf_issuances(), 1, "only the startup leaf");
        assert_eq!(auto.signatures_over_cap(), 5);
        assert_eq!(auto.current_leaf_signatures(), 7);
    }
}
