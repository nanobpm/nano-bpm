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
