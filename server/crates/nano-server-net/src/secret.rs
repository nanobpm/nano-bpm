//! The single canonical shared-secret comparison (issue #2302).
//!
//! Every shared-secret check in the gateway (the cluster secret on `/cluster`,
//! the remote bearer token, console trigger tokens) goes through
//! [`secret_eq`], so a timing fix lands once instead of drifting across copies.

use std::sync::{Arc, RwLock};

/// Compares a `presented` credential against the `expected` secret.
///
/// Both sides are reduced to fixed-size SHA-256 digests, which are compared
/// with `subtle`'s constant-time equality. The comparison itself is therefore
/// independent of where the inputs differ and of either length; only the
/// hashing cost scales (in 64-byte blocks) with the input sizes.
pub fn secret_eq(presented: &[u8], expected: &[u8]) -> bool {
    use sha2::{Digest, Sha256};
    use subtle::ConstantTimeEq;
    let p = Sha256::digest(presented);
    let e = Sha256::digest(expected);
    bool::from(p.as_slice().ct_eq(e.as_slice()))
}

/// The environment variable holding the single intra-cluster shared secret
/// (ADR 0039). The shorthand for a one-secret [`ClusterSecretSet`].
pub const CLUSTER_SECRET_ENV: &str = "NANOBPMN_CLUSTER_SECRET";

/// HTTP header a peer presents to authenticate as a cluster member: on the
/// `/cluster` handshake and on the read-only peer probes
/// ([`PEER_PROBE_PATHS`]).
pub const CLUSTER_SECRET_HEADER: &str = "x-nano-cluster-secret";

/// The read-only routes a node probes on its peers (console cluster health,
/// metrics aggregation, standalone topology discovery). A peer authenticates
/// on them with the cluster secret, as a cluster PEER rather than an API
/// client, so probes keep working whatever the API auth providers are
/// (file tokens, OIDC, basic). Only `GET` is admitted on these paths.
pub const PEER_PROBE_PATHS: [&str; 2] = ["/v2/topology", "/metrics"];

/// Whether `path` is one the cluster secret may admit: `/cluster` (any
/// method, the handshake) or a [`PEER_PROBE_PATHS`] entry (`GET` only).
pub fn cluster_secret_admits(method_is_get: bool, path: &str) -> bool {
    path == crate::remote_auth::CLUSTER_PATH || (method_is_get && PEER_PROBE_PATHS.contains(&path))
}

/// The console's peer metrics probe route, served on the internal listener
/// alongside [`PEER_PROBE_PATHS`] (issue #2674).
pub const CONSOLE_PEER_METRICS_PATH: &str = "/console/api/metrics";

/// Whether the dedicated internal cluster listener serves a request (#2674).
///
/// That listener is not guarded by the public listener's client-certificate
/// policy (files-mode cluster TLS may run without a client CA), so it never
/// serves the general app: only `/cluster` (which authenticates the secret
/// itself) and `GET` peer probes that present an accepted cluster secret.
/// Everything else fails closed.
pub fn internal_listener_admits(method_is_get: bool, path: &str, secret_accepted: bool) -> bool {
    if path == crate::remote_auth::CLUSTER_PATH {
        return true;
    }
    secret_accepted
        && method_is_get
        && (PEER_PROBE_PATHS.contains(&path) || path == CONSOLE_PEER_METRICS_PATH)
}

/// The cluster-secret header this node presents on its outbound peer probes:
/// `(header, value)`, or `None` when no cluster secret is configured.
pub fn outbound_peer_credential() -> Option<(&'static str, String)> {
    let secrets = cluster_secrets()?;
    let value = secrets.current_string();
    (!value.is_empty()).then_some((CLUSTER_SECRET_HEADER, value))
}

/// An immutable set of accepted intra-cluster secrets (epic #2533): peers may
/// present any of them, and this node presents [`current`](Self::current).
/// During a rotation the set holds the current and the next secret.
#[derive(Clone, PartialEq, Eq)]
pub struct ClusterSecretSet {
    current: Vec<u8>,
    /// Every accepted secret, `current` included.
    accepted: Vec<Vec<u8>>,
}

impl std::fmt::Debug for ClusterSecretSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterSecretSet")
            .field("accepted", &self.accepted.len())
            .finish_non_exhaustive()
    }
}

impl ClusterSecretSet {
    /// A set with one secret.
    pub fn single(secret: impl Into<Vec<u8>>) -> Self {
        let current = secret.into();
        Self {
            accepted: vec![current.clone()],
            current,
        }
    }

    /// A set signing with `current` and also accepting `others`.
    pub fn with_accepted(current: impl Into<Vec<u8>>, others: Vec<Vec<u8>>) -> Self {
        let current = current.into();
        let mut accepted = vec![current.clone()];
        accepted.extend(others);
        Self { current, accepted }
    }

    /// Whether `presented` matches any accepted secret. Constant time over
    /// every listed secret: all are compared, with no early exit.
    pub fn accept(&self, presented: &[u8]) -> bool {
        let mut ok = false;
        for s in &self.accepted {
            ok |= secret_eq(presented, s);
        }
        ok
    }

    /// The secret this node presents when dialling a peer.
    pub fn current(&self) -> &[u8] {
        &self.current
    }

    /// Every accepted secret, [`current`](Self::current) first. Auto-mode
    /// cluster TLS (#2575) trusts the CA derived from each of them, so a
    /// secret rotation does not split the cluster.
    pub fn accepted(&self) -> &[Vec<u8>] {
        &self.accepted
    }

    /// THE PLUG-IN SEAM for `[cluster.secret]`. Reads `NANOBPMN_CLUSTER_SECRET`
    /// from the process environment; see [`Self::from_config_with_env`].
    pub fn from_config(
        section: &crate::security::config::ClusterSecretSection,
        files: &crate::security::WatchedFileFactory,
    ) -> Result<Option<Arc<SharedClusterSecrets>>, crate::security::ConfigError> {
        Self::from_config_with_env(
            section,
            files,
            std::env::var(CLUSTER_SECRET_ENV).ok().as_deref(),
        )
    }

    /// [`Self::from_config`] with the env value passed in. A `file` wins: it
    /// is loaded through `files` (a [`WatchedFile`](crate::security::WatchedFile),
    /// so a rotation needs no restart) in the [`parse_secret_file`] format.
    /// Otherwise the env secret (blank = unset) backs a one-secret set, or
    /// `Ok(None)` when unset.
    pub fn from_config_with_env(
        section: &crate::security::config::ClusterSecretSection,
        files: &crate::security::WatchedFileFactory,
        env: Option<&str>,
    ) -> Result<Option<Arc<SharedClusterSecrets>>, crate::security::ConfigError> {
        if let Some(path) = &section.file {
            let watched = files.watch(path.clone(), parse_secret_file)?;
            return Ok(Some(Arc::new(SharedClusterSecrets::watched(watched))));
        }
        Ok(env
            .filter(|s| !s.is_empty())
            .map(|s| Arc::new(SharedClusterSecrets::new(Self::single(s.as_bytes())))))
    }
}

/// Parses a `[cluster.secret] file`: a TOML document (parsed by the `toml`
/// crate, so quoting, escapes, comments and duplicate keys follow the TOML
/// spec) with exactly two keys,
///
/// ```toml
/// current = "s3cr3t-presented-and-accepted"
/// next    = "s3cr3t-also-accepted-optional"
/// ```
///
/// Values are strings (basic or literal, escapes allowed) whose decoded value
/// is visible ASCII (0x21..=0x7E), so every value round-trips through the
/// cluster-secret HTTP header. `current` is required and non-empty; `next` is
/// optional and non-empty; any other key or a duplicate key is refused. The
/// error never quotes the file (TOML parse errors carry a source snippet, so
/// only the line number is kept).
pub fn parse_secret_file(bytes: &[u8]) -> Result<ClusterSecretSet, String> {
    let text = std::str::from_utf8(bytes).map_err(|_| "not UTF-8".to_string())?;
    let table: toml::Table = toml::from_str(text).map_err(|e| match e.span() {
        Some(span) => {
            let upto = text.get(..span.start).unwrap_or("");
            let lineno = upto.matches('\n').count().saturating_add(1);
            format!("line {lineno}: invalid TOML")
        }
        None => "invalid TOML".to_string(),
    })?;
    let mut current: Option<&str> = None;
    let mut next: Option<&str> = None;
    for (key, value) in &table {
        let slot = match key.as_str() {
            "current" => &mut current,
            "next" => &mut next,
            _ => return Err("unknown key (expected current/next)".to_string()),
        };
        let s = value
            .as_str()
            .filter(|v| v.bytes().all(|b| (0x21..=0x7e).contains(&b)))
            .ok_or_else(|| format!("`{key}` must be a string of visible ASCII without spaces"))?;
        *slot = Some(s);
    }
    let current = current
        .filter(|c| !c.is_empty())
        .ok_or_else(|| "`current` is required and non-empty".to_string())?;
    let others = match next {
        Some("") => return Err("`next`, when present, must be non-empty".to_string()),
        Some(n) => vec![n.as_bytes().to_vec()],
        None => Vec::new(),
    };
    Ok(ClusterSecretSet::with_accepted(current.as_bytes(), others))
}

#[derive(Debug)]
enum Source {
    Fixed(Arc<ClusterSecretSet>),
    Watched(crate::security::WatchedFile<ClusterSecretSet>),
}

/// A swappable handle to the live [`ClusterSecretSet`]: readers take an `Arc`
/// snapshot. It is either fixed (env shorthand, [`store`](Self::store)d by
/// hand) or backed by a hot-reloaded `[cluster.secret] file`, whose last good
/// value every read sees.
#[derive(Debug)]
pub struct SharedClusterSecrets {
    inner: RwLock<Source>,
}

impl SharedClusterSecrets {
    pub fn new(set: ClusterSecretSet) -> Self {
        Self {
            inner: RwLock::new(Source::Fixed(Arc::new(set))),
        }
    }

    /// A set that follows a hot-reloaded secret file.
    pub fn watched(file: crate::security::WatchedFile<ClusterSecretSet>) -> Self {
        Self {
            inner: RwLock::new(Source::Watched(file)),
        }
    }

    /// The current set.
    pub fn load(&self) -> Arc<ClusterSecretSet> {
        match &*self.inner.read().unwrap_or_else(|e| e.into_inner()) {
            Source::Fixed(set) => set.clone(),
            Source::Watched(file) => file.snapshot(),
        }
    }

    /// Replaces the set (rotation). Detaches a watched file.
    pub fn store(&self, set: ClusterSecretSet) {
        *self.inner.write().unwrap_or_else(|e| e.into_inner()) = Source::Fixed(Arc::new(set));
    }

    /// Shorthand for `load().accept(presented)`.
    pub fn accept(&self, presented: &[u8]) -> bool {
        self.load().accept(presented)
    }

    /// The secret to present, as an owned string (for header values).
    pub fn current_string(&self) -> String {
        String::from_utf8_lossy(self.load().current()).into_owned()
    }
}

static INSTALLED: std::sync::OnceLock<Option<Arc<SharedClusterSecrets>>> =
    std::sync::OnceLock::new();

/// Installs the process's cluster secrets (from the config loader) so every
/// reader (`/cluster` listener, peer dialler, console) sees the same swappable
/// set. The first install wins; later calls return `false`.
pub fn install_cluster_secrets(secrets: Option<Arc<SharedClusterSecrets>>) -> bool {
    INSTALLED.set(secrets).is_ok()
}

/// The process's cluster secrets: the installed set, or (when the loader never
/// ran, e.g. a library test) a one-secret set from `NANOBPMN_CLUSTER_SECRET`.
pub fn cluster_secrets() -> Option<Arc<SharedClusterSecrets>> {
    match INSTALLED.get() {
        Some(installed) => installed.clone(),
        None => std::env::var(CLUSTER_SECRET_ENV)
            .ok()
            .filter(|s| !s.is_empty())
            .map(|s| Arc::new(SharedClusterSecrets::new(ClusterSecretSet::single(s)))),
    }
}

/// The provider that admits a peer presenting an accepted cluster secret in
/// `header` on `path` (the `/cluster` handshake) and, for `GET`, on the
/// [`PEER_PROBE_PATHS`]. Abstains everywhere else (and when the
/// header is absent or wrong, so a valid bearer can still admit the peer).
pub struct ClusterSecretProvider {
    pub header: &'static str,
    pub path: &'static str,
    pub secrets: Arc<SharedClusterSecrets>,
}

/// The provider name recorded for an admitted cluster peer.
pub const CLUSTER_PROVIDER_NAME: &str = "cluster-secret";

impl crate::security::AuthProvider for ClusterSecretProvider {
    fn name(&self) -> &str {
        CLUSTER_PROVIDER_NAME
    }

    fn authenticate(
        &self,
        req: &crate::security::RequestParts<'_>,
    ) -> Option<Result<crate::security::Principal, crate::security::AuthError>> {
        // The method is not part of `RequestParts`: the gate refuses a
        // non-`GET` probe-path request admitted here
        // ([`cluster_secret_admits`]).
        if req.path != self.path && !PEER_PROBE_PATHS.contains(&req.path) {
            return None;
        }
        let presented = req.headers.get(self.header)?.to_str().ok()?;
        self.secrets.accept(presented.as_bytes()).then(|| {
            Ok(crate::security::Principal::new(
                "cluster-peer",
                crate::security::PrincipalKind::Client,
                CLUSTER_PROVIDER_NAME,
            ))
        })
    }

    fn serves_remote(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn internal_listener_serves_only_cluster_and_authenticated_probes() {
        use super::internal_listener_admits as a;
        assert!(a(true, "/cluster", false));
        assert!(a(false, "/cluster", false));
        for p in ["/v2/topology", "/metrics", "/console/api/metrics"] {
            assert!(a(true, p, true), "{p}");
            assert!(!a(true, p, false), "{p} without secret");
            assert!(!a(false, p, true), "{p} non-GET");
        }
        for p in [
            "/v2/process-instances",
            "/falcon",
            "/console",
            "/",
            "/v2/topology/x",
        ] {
            assert!(!a(true, p, true), "{p}");
            assert!(!a(false, p, true), "{p}");
        }
    }

    use super::secret_eq;

    #[test]
    fn equal_secrets_match() {
        assert!(secret_eq(b"s3cret", b"s3cret"));
        assert!(secret_eq(b"", b""));
    }

    #[test]
    fn any_difference_is_refused() {
        assert!(!secret_eq(b"s3creT", b"s3cret"));
        assert!(!secret_eq(b"", b"s3cret"));
        assert!(!secret_eq(b"s3cret", b""));
    }

    #[test]
    fn prefix_and_extension_are_refused() {
        // A zero-padded prefix must not compare equal: the length mismatch is
        // folded into the result, not ignored.
        assert!(!secret_eq(b"s3c", b"s3cret"));
        assert!(!secret_eq(b"s3cret\0", b"s3cret"));
        assert!(!secret_eq(b"ab", b"ab\0"));
        assert!(!secret_eq(b"s3cretXYZ", b"s3cret"));
    }

    #[test]
    fn cluster_secret_set_accepts_every_listed_secret() {
        use super::ClusterSecretSet;
        let set = ClusterSecretSet::with_accepted("cur", vec![b"next".to_vec()]);
        assert!(set.accept(b"cur"));
        assert!(set.accept(b"next"));
        assert!(!set.accept(b"other"));
        assert_eq!(set.current(), b"cur");
        assert!(!format!("{set:?}").contains("cur"));
    }

    #[test]
    fn cluster_secret_seam() {
        use super::{ClusterSecretSet, SharedClusterSecrets};
        use crate::security::WatchedFileFactory;
        use crate::security::config::ClusterSecretSection;
        let f = WatchedFileFactory::default();
        let none = ClusterSecretSection::default();
        assert!(
            ClusterSecretSet::from_config_with_env(&none, &f, None)
                .unwrap()
                .is_none()
        );
        assert!(
            ClusterSecretSet::from_config_with_env(&none, &f, Some(""))
                .unwrap()
                .is_none()
        );
        let s = ClusterSecretSet::from_config_with_env(&none, &f, Some("abc"))
            .unwrap()
            .unwrap();
        assert!(s.accept(b"abc"));
        let shared = SharedClusterSecrets::new(ClusterSecretSet::single("a"));
        shared.store(ClusterSecretSet::single("b"));
        assert!(shared.accept(b"b") && !shared.accept(b"a"));
        assert_eq!(shared.current_string(), "b");
    }

    #[test]
    fn secret_file_parses_current_and_next() {
        use super::parse_secret_file;
        let set =
            parse_secret_file(b"# rotation\ncurrent = \"old-secret\"\n\nnext = \"new-secret\"\n")
                .unwrap();
        assert_eq!(set.current(), b"old-secret");
        assert!(set.accept(b"old-secret") && set.accept(b"new-secret"));
        assert!(!set.accept(b"other"));
        let only = parse_secret_file(b"current = \"a\"").unwrap();
        assert!(only.accept(b"a") && !only.accept(b""));
    }

    #[test]
    fn malformed_secret_files_are_rejected_without_quoting_them() {
        use super::parse_secret_file;
        for bad in [
            &b""[..],
            b"next = \"n\"\n",
            b"current = \"\"\n",
            b"current = \"a\"\nnext = \"\"\n",
            b"current = \"a\"\ncurrent = \"b\"\n",
            b"current = a-secret-value\n",
            b"current = \"a-secret-value\\t\"\n",
            b"current = \"a-secret-value\\u0020x\"\n",
            b"current = 'a-secret-value'\ncurrent = 'b'\n",
            b"current = 7\n",
            b"[cluster]\ncurrent = \"a-secret-value\"\n",
            b"previous = \"a-secret-value\"\n",
            b"a-secret-value\n",
            b"\xff\xfe",
            b"current = \"a-secret-value\x00\"\n",
            b"current = \"a-secret-value\x07\"\n",
            b"current = \"a-secret-value\tx\"\n",
            b"current = \"a-secret-value x\"\n",
            "current = \"a-secret-value\u{e9}\"\n".as_bytes(),
            b"current = \"ok\"\nnext = \"a-secret-value\x01\"\n",
        ] {
            let err = parse_secret_file(bad).unwrap_err();
            assert!(!err.contains("a-secret-value"), "{err}");
        }
    }

    /// The file is real TOML: quoting styles, escapes and trailing comments
    /// decode as the spec says (the old hand-written subset parser refused
    /// these), and duplicate keys are refused by TOML itself.
    #[test]
    fn secret_file_is_parsed_as_toml() {
        use super::parse_secret_file;
        for (ok, cur, nxt) in [
            ("current = \"c\"\n", "c", None),
            (
                "  current=\"c-1_2\"  \n# x\nnext = \"n\"\n",
                "c-1_2",
                Some("n"),
            ),
            ("next = \"n\"\ncurrent = \"c\"\n", "c", Some("n")),
            ("current = \"c\" # trailing comment\n", "c", None),
            ("current = 'lit\\eral'\n", "lit\\eral", None),
            ("current = \"a\\u0041\\\"q\"\n", "aA\"q", None),
            ("current = \"\"\"\nmulti\"\"\"\n", "multi", None),
            ("\"current\" = \"quoted-key\"\n", "quoted-key", None),
        ] {
            let set = parse_secret_file(ok.as_bytes()).unwrap_or_else(|e| panic!("{ok:?}: {e}"));
            assert_eq!(set.current(), cur.as_bytes(), "{ok:?}");
            match nxt {
                Some(n) => assert!(set.accept(n.as_bytes()), "{ok:?}"),
                None => assert_eq!(set.accepted().len(), 1, "{ok:?}"),
            }
        }
    }

    proptest::proptest! {
        /// Any header-safe secret pair, serialized by the `toml` crate in
        /// whatever quoting it picks, parses back to the same set; errors
        /// never echo arbitrary file content.
        #[test]
        fn secret_file_round_trips_and_never_quotes(
            cur in "[!-~]{1,24}",
            nxt in proptest::option::of("[!-~]{1,24}"),
            junk in "[ -~\n]{0,64}",
        ) {
            use super::parse_secret_file;
            let mut t = toml::Table::new();
            t.insert("current".into(), toml::Value::String(cur.clone()));
            if let Some(n) = &nxt {
                t.insert("next".into(), toml::Value::String(n.clone()));
            }
            let text = toml::to_string(&t).unwrap();
            let set = parse_secret_file(text.as_bytes()).unwrap();
            proptest::prop_assert_eq!(set.current(), cur.as_bytes());
            if let Some(n) = &nxt {
                proptest::prop_assert!(set.accept(n.as_bytes()));
            }
            let marker = format!("{junk}ZZsecretZZ");
            if let Err(e) = parse_secret_file(marker.as_bytes()) {
                proptest::prop_assert!(!e.contains("ZZsecretZZ"), "{}", e);
            }
        }
    }

    /// The rotation runbook, node by node: every pair of nodes keeps
    /// accepting each other's presented secret at every step.
    #[test]
    fn nodes_rotated_one_at_a_time_keep_talking() {
        use super::parse_secret_file;
        let start = "current = \"old\"\n";
        let stage = "current = \"old\"\nnext = \"new\"\n";
        let flip = "current = \"new\"\nnext = \"old\"\n";
        let done = "current = \"new\"\n";
        let mut nodes = [start; 3];
        let check = |nodes: &[&str; 3]| {
            let sets: Vec<_> = nodes
                .iter()
                .map(|f| parse_secret_file(f.as_bytes()).unwrap())
                .collect();
            for a in &sets {
                for b in &sets {
                    assert!(b.accept(a.current()), "a peer stopped talking: {nodes:?}");
                }
            }
        };
        check(&nodes);
        for target in [stage, flip, done] {
            for i in 0..nodes.len() {
                nodes[i] = target;
                check(&nodes);
            }
        }
        // Only `new` is left: `old` is revoked.
        assert!(!parse_secret_file(done.as_bytes()).unwrap().accept(b"old"));
    }

    #[test]
    fn secret_file_backs_a_hot_reloaded_set_and_wins_over_env() {
        use std::time::{Duration, Instant};

        use super::ClusterSecretSet;
        use crate::security::WatchedFileFactory;
        use crate::security::config::ClusterSecretSection;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster-secret.toml");
        std::fs::write(&path, "current = \"old\"\nnext = \"new\"\n").unwrap();
        let f = WatchedFileFactory::new(Duration::from_millis(20));
        let section = ClusterSecretSection {
            file: Some(path.clone()),
        };
        let shared = ClusterSecretSet::from_config_with_env(&section, &f, Some("env-secret"))
            .unwrap()
            .unwrap();
        assert!(shared.accept(b"old") && shared.accept(b"new"));
        assert!(!shared.accept(b"env-secret"), "the file wins over the env");
        assert_eq!(shared.current_string(), "old");

        std::fs::write(&path, "current = \"new\"\n").unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while shared.accept(b"old") && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!shared.accept(b"old") && shared.accept(b"new"));
        assert_eq!(shared.current_string(), "new");

        // A malformed rewrite keeps the last good set.
        std::fs::write(&path, "current = oops\n").unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert!(shared.accept(b"new"));
        assert_eq!(shared.current_string(), "new");
    }

    #[test]
    fn unreadable_or_malformed_secret_file_fails_startup() {
        use super::ClusterSecretSet;
        use crate::security::config::ClusterSecretSection;
        use crate::security::{ConfigError, WatchedFileFactory};
        let dir = tempfile::tempdir().unwrap();
        let f = WatchedFileFactory::default();
        let missing = ClusterSecretSection {
            file: Some(dir.path().join("absent.toml")),
        };
        assert!(matches!(
            ClusterSecretSet::from_config_with_env(&missing, &f, None),
            Err(ConfigError::File { .. })
        ));
        let path = dir.path().join("bad.toml");
        std::fs::write(&path, "current = top-secret-value\n").unwrap();
        let bad = ClusterSecretSection { file: Some(path) };
        let err = ClusterSecretSet::from_config_with_env(&bad, &f, None).unwrap_err();
        assert!(!err.to_string().contains("top-secret-value"));
    }
}
