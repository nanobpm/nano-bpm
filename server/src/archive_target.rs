//! Where evicted history is archived to, and how that target is resolved from
//! the environment (moved from `main.rs`, #3380).

use std::path::{Path, PathBuf};

/// Where archive-then-prune retention sends evicted history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ArchiveTarget {
    /// A local or mounted directory (`NANOBPMN_HISTORY_ARCHIVE_DIR`, #1781).
    Dir(std::path::PathBuf),
    /// nano-exporter's `POST /archive` URL
    /// (`NANOBPMN_HISTORY_ARCHIVE_ENDPOINT`, #2271): a batch is deleted only
    /// once nano-exporter acknowledges it.
    Exporter(String),
    /// An S3-compatible bucket (S3, R2, B2, MinIO;
    /// `NANOBPMN_HISTORY_ARCHIVE_S3_BUCKET` and friends, #2270): a batch is
    /// deleted only once every object of it is acknowledged by a PUT.
    S3(nano_server_storage::history_archive_s3::S3Config),
}

impl std::fmt::Display for ArchiveTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ArchiveTarget::Dir(d) => write!(f, "{}", d.display()),
            ArchiveTarget::S3(c) => write!(f, "{c}"),
            ArchiveTarget::Exporter(ep) => write!(
                f,
                "nano-exporter {}",
                crate::ReadExporterCfg::endpoint_for_log(Some(ep))
            ),
        }
    }
}

impl ArchiveTarget {
    /// What names this target in the read model's record of acknowledged
    /// batches: the same for one target across restarts, different for another.
    /// Holds no credential.
    pub(crate) fn identity(&self) -> String {
        match self {
            ArchiveTarget::Dir(d) => format!("dir:{}", d.display()),
            ArchiveTarget::S3(c) => format!("s3:{}/{}/{}", c.endpoint, c.bucket, c.prefix),
            ArchiveTarget::Exporter(ep) => format!(
                "exporter:{}",
                crate::ReadExporterCfg::endpoint_for_log(Some(ep))
            ),
        }
    }
}

/// The configured archive target (`NANOBPMN_HISTORY_ARCHIVE_DIR`, else
/// `NANOBPMN_HISTORY_ARCHIVE_ENDPOINT`), whatever the retention mode.
pub(crate) fn archive_target_from_env() -> Option<ArchiveTarget> {
    resolve_archive_target(
        std::env::var("NANOBPMN_HISTORY_ARCHIVE_DIR")
            .ok()
            .as_deref(),
        std::env::var("NANOBPMN_HISTORY_ARCHIVE_ENDPOINT")
            .ok()
            .as_deref(),
    )
}

/// The single resolution of the archive target from its two settings: the
/// directory wins; blank values are unset.
pub(crate) fn resolve_archive_target(
    archive_dir: Option<&str>,
    archive_endpoint: Option<&str>,
) -> Option<ArchiveTarget> {
    fn non_blank(v: Option<&str>) -> Option<&str> {
        v.map(str::trim).filter(|d| !d.is_empty())
    }
    match non_blank(archive_dir) {
        // A relative directory is resolved against the startup working
        // directory (#3051), so the archive identity stored with the
        // deletion-coverage boundary names one archive whatever directory a
        // later restart runs from. If it cannot be resolved there is no
        // archive target: no archiving and no cold reads, never a guess.
        // #3051 review: symlinks are resolved too, so retargeting a
        // configured symlink to another archive between restarts changes
        // the identity, and archive I/O uses the same pinned directory.
        Some(d) => resolve_archive_dir(Path::new(d)).map(ArchiveTarget::Dir),
        None => non_blank(archive_endpoint).map(|ep| ArchiveTarget::Exporter(ep.to_string())),
    }
}

/// Resolves an archive directory to the physical path it names now
/// (#3051): absolute, with every symlink in its existing prefix resolved.
/// A not-yet-created tail has no symlinks to resolve and is appended as
/// is. `None` when no prefix can be resolved (fail closed: no archive).
fn resolve_archive_dir(dir: &Path) -> Option<PathBuf> {
    let abs = std::path::absolute(dir).ok()?;
    let mut existing = abs.as_path();
    let mut tail: Vec<&std::ffi::OsStr> = Vec::new();
    loop {
        match std::fs::canonicalize(existing) {
            Ok(mut real) => {
                for part in tail.iter().rev() {
                    real.push(part);
                }
                return Some(real);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tail.push(existing.file_name()?);
                existing = existing.parent()?;
            }
            Err(_) => return None,
        }
    }
}

#[cfg(test)]
mod identity_tests {
    use nano_server_storage::history_archive_s3::S3Config;

    use super::ArchiveTarget;

    fn s3(bucket: &str, secret: &str) -> ArchiveTarget {
        ArchiveTarget::S3(S3Config {
            endpoint: "https://s3.example.com".into(),
            bucket: bucket.into(),
            region: "r".into(),
            prefix: "p".into(),
            access_key_id: "AKID-VALUE".into(),
            secret_access_key: secret.into(),
            session_token: None,
            path_style: true,
            max_attempts: 1,
        })
    }

    /// Another target has another identity, the same one keeps it, and no
    /// credential is in it (it is stored).
    #[test]
    fn archive_identity_tells_targets_apart_without_credentials() {
        let all = [
            ArchiveTarget::Dir("/a".into()),
            ArchiveTarget::Dir("/b".into()),
            s3("one", "SECRET-VALUE"),
            s3("two", "SECRET-VALUE"),
            ArchiveTarget::Exporter("https://user:pw@exp.example.com/archive".into()),
            ArchiveTarget::Exporter("https://other.example.com/archive".into()),
        ];
        for (i, a) in all.iter().enumerate() {
            let id = a.identity();
            assert_eq!(id, a.clone().identity());
            for leak in ["SECRET-VALUE", "AKID-VALUE", "pw@"] {
                assert!(!id.contains(leak), "{id}");
            }
            for b in &all[i + 1..] {
                assert_ne!(id, b.identity());
            }
        }
        assert_eq!(s3("one", "x").identity(), s3("one", "y").identity());
    }
}
