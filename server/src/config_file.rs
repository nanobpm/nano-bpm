//! The security config file SOURCE (epic #2533).
//!
//! Location: `--config <path>` when `<path>` ends in `.toml`, else the
//! `NANOBPM_CONFIG` environment variable. (`--config` with any other extension
//! is the YAML runtime config of `nano_server_runtime::runtime_config`, so a
//! YAML file never reaches this loader.) No file = today's env-only behaviour.
//!
//! Precedence: file > env. `NANOBPM_API_TOKEN` is the shorthand for the
//! static-tokens token `default`; `NANOBPMN_CLUSTER_SECRET` is the shorthand
//! for a single cluster secret. When the file configures the same thing
//! (`[security.static-tokens] file`, `[cluster.secret] file`), the file wins and
//! a startup warning names the overridden variable (never its value).
//!
//! The loader parses the file's SHAPE ([`FileConfig`]) and hands every section
//! to its module's `from_config` constructor, unchanged: `[cluster.secret]` to
//! `secret::ClusterSecretSet::from_config`, `[cluster.mtls]` to
//! `cluster_tls::from_config`; the `[security]` sections go through the
//! provider registry and `security_gate`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use nano_server_net::cluster_tls::{self, ClusterTls, ClusterTlsContext};
use nano_server_net::remote_auth::API_TOKEN_ENV;
use nano_server_net::secret::{CLUSTER_SECRET_ENV, ClusterSecretSet, SharedClusterSecrets};
use nano_server_net::security::config::FileConfig;
use nano_server_net::security::{ConfigError, WatchedFileFactory};

/// The environment variable naming the security config file.
pub const CONFIG_ENV: &str = "NANOBPM_CONFIG";

/// Resolves the config file path from the CLI args (after the program name)
/// and the `NANOBPM_CONFIG` value. `--config <p>` / `--config=<p>` counts only
/// when `<p>` ends in `.toml`.
pub fn config_path(args: &[String], env: Option<&str>) -> Option<PathBuf> {
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let value = if a == "--config" {
            it.next().map(String::as_str)
        } else {
            a.strip_prefix("--config=")
        };
        if let Some(v) = value
            && nano_server_runtime::runtime_config::is_security_config_path(v)
        {
            return Some(PathBuf::from(v));
        }
    }
    env.filter(|s| !s.trim().is_empty()).map(PathBuf::from)
}

/// Parses and shape-validates the file's text.
pub fn parse(text: &str) -> Result<FileConfig, ConfigError> {
    let cfg: FileConfig = toml::from_str(text).map_err(|e| redacted_parse_error(text, &e))?;
    cfg.validate()?;
    Ok(cfg)
}

/// A parse error that carries only the error's LOCATION, never its message.
///
/// Both the TOML source excerpt and Serde's messages embed rejected values
/// (e.g. `invalid type: string "https://user:pass@host", expected a sequence`),
/// and this error is logged and printed at startup, so any value-bearing text
/// could leak credentials. The location is enough to find the mistake.
fn redacted_parse_error(text: &str, e: &toml::de::Error) -> ConfigError {
    match e.span() {
        Some(span) => {
            let start = span.start.min(text.len());
            let before = text.get(..start).unwrap_or("");
            let line = before.matches('\n').count().saturating_add(1);
            let col = before
                .rsplit('\n')
                .next()
                .map_or(0, |l| l.chars().count())
                .saturating_add(1);
            ConfigError::Invalid(format!(
                "config file: invalid TOML or unexpected value at line {line}, column {col} (value redacted)"
            ))
        }
        None => ConfigError::Invalid(
            "config file: invalid TOML or unexpected value (value redacted)".to_owned(),
        ),
    }
}

/// Reads and parses `path`; `None` = the default (empty) config.
pub fn load(path: Option<&Path>) -> Result<FileConfig, ConfigError> {
    let Some(path) = path else {
        return Ok(FileConfig::default());
    };
    let text = std::fs::read_to_string(path).map_err(|e| {
        ConfigError::Invalid(format!("cannot read config file `{}`: {e}", path.display()))
    })?;
    parse(&text)
}

/// The environment shorthands as seen at startup.
#[derive(Debug, Clone, Default)]
pub struct EnvShorthands {
    /// `NANOBPM_API_TOKEN`.
    pub api_token: Option<String>,
    /// `NANOBPMN_CLUSTER_SECRET`.
    pub cluster_secret: Option<String>,
}

impl EnvShorthands {
    pub fn from_env() -> Self {
        Self {
            api_token: std::env::var(API_TOKEN_ENV).ok(),
            cluster_secret: std::env::var(CLUSTER_SECRET_ENV).ok(),
        }
    }
}

/// Applies file > env precedence: returns the env values each module may use,
/// and one warning per overridden variable (naming it, never its value).
pub fn effective_env(file: &FileConfig, env: &EnvShorthands) -> (EnvShorthands, Vec<String>) {
    let mut out = env.clone();
    let mut warnings = Vec::new();
    let set = |v: &Option<String>| v.as_deref().is_some_and(|s| !s.is_empty());
    if file.security.static_tokens.file.is_some() && set(&env.api_token) {
        out.api_token = None;
        warnings.push(format!(
            "{API_TOKEN_ENV} is set but `[security.static-tokens] file` is configured; the file wins and {API_TOKEN_ENV} is ignored"
        ));
    }
    if file.cluster.secret.file.is_some() && set(&env.cluster_secret) {
        out.cluster_secret = None;
        warnings.push(format!(
            "{CLUSTER_SECRET_ENV} is set but `[cluster.secret] file` is configured; the file wins and {CLUSTER_SECRET_ENV} is ignored"
        ));
    }
    (out, warnings)
}

/// The cluster-channel half of the loaded config.
#[derive(Debug, Default)]
pub struct ClusterSetup {
    /// The swappable cluster secret set (`None` = no secret: single-node/dev).
    pub secrets: Option<Arc<SharedClusterSecrets>>,
    /// The resolved cluster transport (#2575): plaintext, off, files or auto.
    pub tls: ClusterTls,
}

/// Passes `[cluster.secret]` and `[cluster.mtls]` to their modules'
/// constructors, unchanged.
pub fn build_cluster(
    file: &FileConfig,
    env: &EnvShorthands,
    files: &WatchedFileFactory,
    tls_ctx: ClusterTlsContext,
) -> Result<ClusterSetup, ConfigError> {
    let secrets = ClusterSecretSet::from_config_with_env(
        &file.cluster.secret,
        files,
        env.cluster_secret.as_deref(),
    )?;
    let tls_ctx = ClusterTlsContext {
        has_peers: cluster_tls_has_peers(
            tls_ctx.has_peers,
            tls_ctx.has_probe_peers,
            secrets.is_some(),
        ),
        secrets: secrets.clone(),
        ..tls_ctx
    };
    let tls = cluster_tls::from_config(&file.cluster.mtls, files, &tls_ctx)?;
    Ok(ClusterSetup { secrets, tls })
}

/// Installs the cluster setup process-wide, so the cluster listener
/// (`falcon::cluster_router`), the peer dialler (`nano-server-raft`) and the
/// console read the same secret set and TLS paths.
pub fn install_cluster(setup: &ClusterSetup) {
    nano_server_net::secret::install_cluster_secrets(setup.secrets.clone());
    cluster_tls::install(setup.tls.clone());
}

/// Whether this process has cluster peers for the TLS mode decision: a
/// multi-node topology, or a standalone console whose probes carry a
/// configured cluster secret (#2629 review: never send it over plain HTTP).
/// A secret-less standalone console authenticates with the API bearer and
/// keeps its existing transport.
fn cluster_tls_has_peers(topology_peers: bool, probe_peers: bool, has_secret: bool) -> bool {
    topology_peers || (probe_peers && has_secret)
}

/// The loaded config, after precedence.
#[derive(Debug, Clone)]
pub struct Loaded {
    pub file: FileConfig,
    pub path: Option<PathBuf>,
    /// The env shorthands each module may use (file > env applied).
    pub env: EnvShorthands,
    pub files: WatchedFileFactory,
    /// Native TLS on the public listener (issue #2627): `[server.tls]` (wins)
    /// or the `NANOBPMN_TLS_*` variables. `None` = plaintext, as before.
    pub public_tls: Option<Arc<nano_server_net::public_tls::ServerConfigTls>>,
}

/// Startup: locate, read and validate the file, apply precedence (logging a
/// warning per overridden env var), build and install the cluster setup.
/// Every error refuses startup.
pub fn boot(args: &[String]) -> Result<Loaded, ConfigError> {
    let path = config_path(args, std::env::var(CONFIG_ENV).ok().as_deref());
    let file = load(path.as_deref())?;
    if let Some(p) = &path {
        tracing::info!(path = %p.display(), "loaded security config file");
    }
    let (env, warnings) = effective_env(&file, &EnvShorthands::from_env());
    for w in warnings {
        tracing::warn!("{w}");
    }
    let files = WatchedFileFactory::default();
    // Cluster TLS (#2575) defaults to auto mode when this process talks to
    // peers: a multi-node topology, or a standalone console's probe targets
    // (which carry the cluster secret too, so must never select plaintext).
    let topology = crate::layout_group::resolve_from_env()
        .map_err(ConfigError::Invalid)?
        .topology;
    let standalone =
        nano_server_runtime::runtime_config::ObservabilityConfig::resolve().is_standalone_console();
    let env_lookup = |name: &str| std::env::var(name).ok();
    let auto_options = nano_server_net::cluster_tls::AutoOptions::from_lookup(env_lookup)
        .map_err(|e| ConfigError::Invalid(format!("cluster TLS: {e}")))?;
    // Handshake admission on the /cluster listener (#2454): only configured
    // peers, each within a handshake rate, before any TLS signature.
    let admission = nano_server_net::cluster_link::Admission::from_lookup(
        if topology.is_single_node() {
            &[]
        } else {
            &topology.peers
        },
        env_lookup,
    )
    .map_err(|e| ConfigError::Invalid(format!("cluster TLS: {e}")))?;
    nano_server_net::cluster_link::install_admission(admission);
    let tls_ctx = ClusterTlsContext {
        has_probe_peers: standalone,
        auto_options,
        ..ClusterTlsContext::from_env(
            !topology.is_single_node() || crate::standby::has_standby_peer(args),
            None,
            topology.node_id.to_string(),
        )
    };
    let cluster = build_cluster(&file, &env, &files, tls_ctx)?;
    install_cluster(&cluster);
    let public_tls = build_public_tls(&file, |n| std::env::var(n).ok(), &files)?;
    Ok(Loaded {
        file,
        path,
        env,
        files,
        public_tls,
    })
}

/// Resolves the public listener's TLS from `[server.tls]` (wins) or the
/// `NANOBPMN_TLS_*` variables read through `env`. Loads the material now, so a
/// bad or half-configured certificate refuses startup.
pub fn build_public_tls(
    file: &FileConfig,
    env: impl Fn(&str) -> Option<String>,
    files: &WatchedFileFactory,
) -> Result<Option<Arc<nano_server_net::public_tls::ServerConfigTls>>, ConfigError> {
    use nano_server_net::public_tls;
    let section = public_tls::effective(&file.server.tls, public_tls::from_lookup(env))?;
    nano_server_net::security::client_cert::require_client_ca(
        file.security
            .provider_order()
            .contains(&nano_server_net::security::config::ProviderName::ClientCert),
        section.client_ca.is_some(),
    )?;
    public_tls::server_config(&section, files)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue #2627: no `[server.tls]` and no `NANOBPMN_TLS_*` = plaintext, as
    /// before; a certificate without its key refuses startup (boot exits 2).
    #[test]
    fn public_tls_is_off_by_default_and_all_or_nothing() {
        let files = WatchedFileFactory::default();
        let none = build_public_tls(&FileConfig::default(), |_| None, &files).unwrap();
        assert!(none.is_none(), "plaintext regression: TLS must stay off");
        let cert_only = build_public_tls(
            &FileConfig::default(),
            |n| (n == nano_server_net::public_tls::TLS_CERT_ENV).then(|| "/c.pem".to_string()),
            &files,
        );
        assert!(matches!(cert_only, Err(ConfigError::Invalid(_))));
        let file = parse("[server.tls]\nkey = \"/k.pem\"\n").unwrap();
        assert!(build_public_tls(&file, |_| None, &files).is_err());
    }

    /// #2630: listing `client-cert` without a client CA refuses startup (it
    /// could never admit anyone).
    #[test]
    fn client_cert_provider_needs_a_client_ca() {
        let files = WatchedFileFactory::default();
        let file = parse("[security]\nproviders = [\"client-cert\"]\n").unwrap();
        let err = build_public_tls(&file, |_| None, &files).unwrap_err();
        assert!(
            matches!(&err, ConfigError::Invalid(m) if m.contains("client-ca")),
            "{err:?}"
        );
    }

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    /// #2629 review: a standalone console's peers count as peers, so auto
    /// cluster TLS is selected instead of probing with the secret over HTTP.
    #[test]
    fn standalone_console_peers_count_for_cluster_tls() {
        for topo in [false, true] {
            for probe in [false, true] {
                for secret in [false, true] {
                    assert_eq!(
                        cluster_tls_has_peers(topo, probe, secret),
                        topo || (probe && secret),
                        "topo={topo} probe={probe} secret={secret}"
                    );
                }
            }
        }
        assert!(
            cluster_tls_has_peers(false, true, true),
            "standalone + secret"
        );
    }

    /// Malformed configs must never echo a rejected value (Serde messages and
    /// TOML excerpts both do), across the type-mismatch, syntax and
    /// unknown-variant shapes.
    #[test]
    fn parse_errors_never_echo_rejected_values() {
        const CRED: &str = "https://alice:s3cr3t-pw@idp.example/jwks";
        let cases = [
            format!("[security.oidc]\nadditional-jwks-uris = \"{CRED}\"\n"),
            format!("[security]\nprovider = 42\nx = \"{CRED}\n"),
            format!("[security.oidc]\nissuer = [\"{CRED}\"]\n"),
            format!("\"{CRED}\" = 1\n"),
        ];
        for text in &cases {
            let Err(ConfigError::Invalid(msg)) = parse(text) else {
                panic!("malformed config must be rejected: {text}");
            };
            assert!(!msg.contains("s3cr3t"), "leaked value: {msg}");
            assert!(!msg.contains("alice"), "leaked value: {msg}");
        }
        let Err(ConfigError::Invalid(msg)) = parse("a = 1\n[b\n") else {
            panic!("syntax error must be rejected");
        };
        assert!(msg.contains("line 2"), "location kept: {msg}");
    }

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn path_from_flag_env_or_none() {
        assert_eq!(config_path(&args(&[]), None), None);
        assert_eq!(
            config_path(&args(&["--config", "/etc/nano/security.toml"]), None),
            Some(PathBuf::from("/etc/nano/security.toml"))
        );
        assert_eq!(
            config_path(&args(&["--config=/x.toml"]), Some("/y.toml")),
            Some(PathBuf::from("/x.toml"))
        );
        // A YAML `--config` is the runtime config, not this file.
        assert_eq!(config_path(&args(&["--config", "/x.yaml"]), None), None);
        assert_eq!(
            config_path(&args(&["--config", "/x.yaml"]), Some("/y.toml")),
            Some(PathBuf::from("/y.toml"))
        );
        assert_eq!(config_path(&args(&[]), Some("  ")), None);
    }

    #[test]
    fn no_file_is_default_config() {
        assert_eq!(load(None).unwrap(), FileConfig::default());
    }

    #[test]
    fn unreadable_file_is_a_startup_error() {
        let err = load(Some(Path::new("/definitely/not/here.toml"))).unwrap_err();
        assert!(err.to_string().contains("cannot read config file"));
    }

    #[test]
    fn malformed_file_is_a_startup_error() {
        assert!(parse("[security\n").is_err());
        assert!(parse("[security]\nproviders = [\"bogus\"]\n").is_err());
        assert!(parse("[security]\nunknown-key = 1\n").is_err());
    }

    fn env(token: Option<&str>, secret: Option<&str>) -> EnvShorthands {
        EnvShorthands {
            api_token: token.map(str::to_string),
            cluster_secret: secret.map(str::to_string),
        }
    }

    #[test]
    fn precedence_env_only() {
        let (e, w) = effective_env(&FileConfig::default(), &env(Some(TOKEN), Some("s")));
        assert_eq!(e.api_token.as_deref(), Some(TOKEN));
        assert_eq!(e.cluster_secret.as_deref(), Some("s"));
        assert!(w.is_empty());
    }

    #[test]
    fn precedence_file_only() {
        let f = parse(
            "[security.static-tokens]\nfile = \"/t.toml\"\n[cluster.secret]\nfile = \"/s.toml\"\n",
        )
        .unwrap();
        let (e, w) = effective_env(&f, &env(None, None));
        assert!(e.api_token.is_none() && e.cluster_secret.is_none());
        assert!(w.is_empty());
    }

    #[test]
    fn precedence_both_file_wins_and_warning_names_var_not_value() {
        let f = parse(
            "[security.static-tokens]\nfile = \"/t.toml\"\n[cluster.secret]\nfile = \"/s.toml\"\n",
        )
        .unwrap();
        let (e, w) = effective_env(&f, &env(Some(TOKEN), Some("cluster-s3cret-value")));
        assert!(e.api_token.is_none() && e.cluster_secret.is_none());
        assert_eq!(w.len(), 2);
        assert!(w[0].contains(API_TOKEN_ENV) && !w[0].contains(TOKEN));
        assert!(w[1].contains(CLUSTER_SECRET_ENV) && !w[1].contains("cluster-s3cret-value"));
    }

    #[test]
    fn cluster_defaults_follow_env() {
        let f = FileConfig::default();
        let files = WatchedFileFactory::default();
        let s = build_cluster(&f, &env(None, None), &files, ClusterTlsContext::default()).unwrap();
        assert!(s.secrets.is_none() && matches!(s.tls, ClusterTls::Plaintext));
        let s = build_cluster(
            &f,
            &env(None, Some("abc")),
            &files,
            ClusterTlsContext::default(),
        )
        .unwrap();
        assert_eq!(s.secrets.unwrap().load().current(), b"abc");
    }

    #[test]
    fn cluster_sections_reach_their_modules() {
        // `[cluster.secret] file` / `[cluster.mtls]` are handed to their
        // modules' from_config (phase 5b): a missing file / incomplete mTLS
        // is a startup error from that module.
        let files = WatchedFileFactory::default();
        let f = parse("[cluster.secret]\nfile = \"/nonexistent/s.toml\"\n").unwrap();
        let err =
            build_cluster(&f, &env(None, None), &files, ClusterTlsContext::default()).unwrap_err();
        assert!(matches!(err, ConfigError::File { .. }), "{err:?}");
        let f = parse("[cluster.mtls]\nenabled = true\n").unwrap();
        let err =
            build_cluster(&f, &env(None, None), &files, ClusterTlsContext::default()).unwrap_err();
        assert!(matches!(err, ConfigError::Invalid(_)), "{err:?}");
    }
}
