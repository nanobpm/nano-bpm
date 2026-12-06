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

    /// [`Self::from_config`] with the env value passed in. A `file` is not yet
    /// supported (phase 5b); otherwise the env secret (blank = unset) backs a
    /// one-secret set, or `Ok(None)` when unset.
    pub fn from_config_with_env(
        section: &crate::security::config::ClusterSecretSection,
        _files: &crate::security::WatchedFileFactory,
        env: Option<&str>,
    ) -> Result<Option<Arc<SharedClusterSecrets>>, crate::security::ConfigError> {
        if section.file.is_some() {
            return Err(crate::security::ConfigError::NotYetSupported(
                "cluster.secret.file",
            ));
        }
        Ok(env
            .filter(|s| !s.is_empty())
            .map(|s| Arc::new(SharedClusterSecrets::new(Self::single(s.as_bytes())))))
    }
}

/// A swappable handle to the live [`ClusterSecretSet`]: readers take an `Arc`
/// snapshot, a reloader [`store`](Self::store)s a new set.
#[derive(Debug)]
pub struct SharedClusterSecrets {
    inner: RwLock<Arc<ClusterSecretSet>>,
}

impl SharedClusterSecrets {
    pub fn new(set: ClusterSecretSet) -> Self {
        Self {
            inner: RwLock::new(Arc::new(set)),
        }
    }

    /// The current set.
    pub fn load(&self) -> Arc<ClusterSecretSet> {
        self.inner.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Replaces the set (rotation).
    pub fn store(&self, set: ClusterSecretSet) {
        *self.inner.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(set);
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
/// `header` on the `/cluster` path. Abstains everywhere else (and when the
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
        if req.path != self.path {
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
        let file = ClusterSecretSection {
            file: Some("/s".into()),
        };
        assert_eq!(
            ClusterSecretSet::from_config_with_env(&file, &f, Some("abc")).unwrap_err(),
            crate::security::ConfigError::NotYetSupported("cluster.secret.file")
        );
        let shared = SharedClusterSecrets::new(ClusterSecretSet::single("a"));
        shared.store(ClusterSecretSet::single("b"));
        assert!(shared.accept(b"b") && !shared.accept(b"a"));
        assert_eq!(shared.current_string(), "b");
    }
}
