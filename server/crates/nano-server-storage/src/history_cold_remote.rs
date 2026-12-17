//! Remote archive files for bounded cold reads (#2678).
//!
//! When the history archive target is nano-exporter
//! (`NANOBPMN_HISTORY_ARCHIVE_ENDPOINT`), the exporter keeps the archive in the
//! same directory format a node writes locally (`NANO_EXPORTER_ARCHIVE_DIR`:
//! per-partition manifests and gzip NDJSON segments) and serves it read-only:
//!
//! * `GET {endpoint}/files` — a JSON array `[{"name", "bytes"}, …]` of every
//!   manifest and segment file;
//! * `GET {endpoint}/files/{name}` — one file's bytes.
//!
//! Both need the shared `x-nano-exporter-secret`. This module fetches those
//! files for [`crate::history_cold`], which reads them exactly as it reads a
//! local archive directory: one reader, one [`crate::history_cold::ColdBudget`]
//! (segments, bytes, records, wall time), one completeness report. A fetched
//! file is staged under a private temporary directory that is removed when the
//! read ends; nothing is cached across reads, so a read always sees the
//! exporter's current archive.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Response header on `GET …/files`: the exporter's archive coverage start
/// (unix ms), present when the readable archive was created after history may
/// already have reached the exporter's downstream target (#2678). Records
/// archived before it are held only downstream, so a lookup that misses in
/// the readable archive is not a definitive "not archived".
pub const COVERAGE_START_HEADER: &str = "x-nano-archive-coverage-start-ms";

/// The marker file in an exporter archive directory that records
/// [`COVERAGE_START_HEADER`]: `{"coverageStartMs": <unix ms>}`. It is not a
/// servable archive file, so it is never listed or fetched.
pub const COVERAGE_MARKER_FILE: &str = "coverage-start.json";

/// Reads `dir`'s coverage marker: `Ok(None)` when there is none. An
/// unreadable or malformed marker is an error, never "no marker" (that would
/// turn misses into definitive 404s).
pub fn read_coverage_marker(dir: &Path) -> io::Result<Option<u64>> {
    let body = match std::fs::read(dir.join(COVERAGE_MARKER_FILE)) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let v: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|e| io::Error::other(format!("coverage marker unreadable: {e}")))?;
    v.get("coverageStartMs")
        .and_then(serde_json::Value::as_u64)
        .map(Some)
        .ok_or_else(|| io::Error::other("coverage marker has no numeric coverageStartMs"))
}

/// Records `dir`'s coverage start as `now_ms` (durably: file and directory
/// fsynced) if `dir` holds no archive file and no marker yet, i.e. the
/// readable archive starts now while earlier history may live elsewhere.
/// An existing marker is kept. Returns the marker in force.
pub fn ensure_coverage_marker(dir: &Path, now_ms: u64) -> io::Result<Option<u64>> {
    if let Some(at) = read_coverage_marker(dir)? {
        return Ok(Some(at));
    }
    if !list_archive_dir(dir)?.is_empty() {
        // Archive files from before markers existed: their coverage start is
        // unknown, so record none rather than invent one.
        return Ok(None);
    }
    let tmp = dir.join(format!(".{COVERAGE_MARKER_FILE}.tmp"));
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(
            serde_json::json!({ "coverageStartMs": now_ms })
                .to_string()
                .as_bytes(),
        )?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, dir.join(COVERAGE_MARKER_FILE))?;
    // Directory handles cannot be opened/fsynced on Windows (see
    // `history_archive::sync_dir`); the marker file itself is synced.
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(Some(now_ms))
}

/// Parses a [`COVERAGE_START_HEADER`] value; a malformed one is an error.
fn parse_coverage_start(headers: &reqwest::header::HeaderMap) -> io::Result<Option<u64>> {
    match headers.get(COVERAGE_START_HEADER) {
        None => Ok(None),
        Some(v) => v
            .to_str()
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .map(Some)
            .ok_or_else(|| io::Error::other("malformed archive coverage-start header")),
    }
}

/// Most bytes accepted for the `GET …/files` listing.
const MAX_LISTING_BYTES: u64 = 16 * 1024 * 1024;

/// `{endpoint}/files[/{name}]`, appended to the URL *path* (any query string,
/// e.g. a credential, is kept as the query).
fn files_url(endpoint: &str, name: Option<&str>) -> io::Result<String> {
    let mut u = reqwest::Url::parse(endpoint)
        .map_err(|_| io::Error::other("invalid archive endpoint URL"))?;
    {
        let mut segs = u
            .path_segments_mut()
            .map_err(|()| io::Error::other("archive endpoint URL cannot take a path"))?;
        segs.pop_if_empty().push("files");
        if let Some(n) = name {
            segs.push(n);
        }
    }
    Ok(u.to_string())
}

/// Where a node reads an exporter-held archive: the archive endpoint the node
/// writes to (`NANOBPMN_HISTORY_ARCHIVE_ENDPOINT`) and the shared secret.
#[derive(Clone, PartialEq, Eq)]
pub struct ExporterSource {
    /// The archive URL, e.g. `https://exporter:9700/archive`.
    pub endpoint: String,
    /// The shared `x-nano-exporter-secret`.
    pub secret: Option<String>,
}

// Never print the secret (coverage and sources are logged with `?`).
impl std::fmt::Debug for ExporterSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExporterSource")
            .field("endpoint", &redacted_url(&self.endpoint))
            .field("secret", &self.secret.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// `url` without userinfo, query or fragment: safe to show and log.
pub fn redacted_url(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(mut u) => {
            let _ = u.set_username("");
            let _ = u.set_password(None);
            u.set_query(None);
            u.set_fragment(None);
            u.to_string()
        }
        Err(_) => "<invalid archive endpoint URL>".to_string(),
    }
}

/// A file name the exporter may serve: a bare manifest or segment name.
pub fn servable_name(name: &str) -> bool {
    !name.is_empty()
        && !name.contains(['/', '\\'])
        && !name.starts_with('.')
        && (name.starts_with("manifest-p") && name.ends_with(".ndjson")
            || name.starts_with("history-p") && name.ends_with(".ndjson.gz"))
}

/// One cold read's view of an exporter-held archive: the listing (fetched
/// once) and the staging directory for fetched files.
pub(crate) struct RemoteFiles {
    source: ExporterSource,
    client: reqwest::Client,
    rt: tokio::runtime::Runtime,
    listing: Option<BTreeMap<String, u64>>,
    coverage_start_ms: Option<u64>,
    staging: Option<PathBuf>,
}

impl RemoteFiles {
    pub(crate) fn new(source: &ExporterSource) -> io::Result<Self> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let client = {
            let _guard = rt.enter();
            crate::remote_sink::build_exporter_client().map_err(io::Error::other)?
        };
        Ok(Self {
            source: source.clone(),
            client,
            rt,
            listing: None,
            coverage_start_ms: None,
            staging: None,
        })
    }

    /// What the completeness notice names: the endpoint, without credentials.
    pub(crate) fn label(&self) -> String {
        redacted_url(&self.source.endpoint)
    }

    fn url(&self, name: Option<&str>) -> io::Result<String> {
        files_url(&self.source.endpoint, name)
    }

    /// GETs `url` before `deadline`, handing each body chunk to `sink`; at most
    /// `cap` bytes are accepted (`Ok(false)` when the body was longer: what
    /// fit was delivered, the rest is never read).
    fn get(
        &self,
        url: String,
        cap: u64,
        deadline: Instant,
        on_headers: impl FnOnce(&reqwest::header::HeaderMap) -> io::Result<()>,
        mut sink: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<bool> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "cold read deadline",
            ));
        }
        let mut req = self.client.get(url).timeout(left);
        if let Some(secret) = &self.source.secret {
            req = req.header(crate::remote_sink::EXPORTER_SECRET_HEADER, secret.as_str());
        }
        self.rt.block_on(async move {
            let fetch = async {
                // Strip the URL: it may carry credentials, and callers log errors.
                let mut resp = req
                    .send()
                    .await
                    .map_err(|e| io::Error::other(e.without_url()))?;
                let status = resp.status();
                if !status.is_success() {
                    // Report only the status: an exporter or proxy error body
                    // may echo the URL or the secret header, and callers log
                    // and surface this error.
                    return Err(error_for_status(status));
                }
                on_headers(resp.headers())?;
                let mut got = 0u64;
                while let Some(chunk) = resp
                    .chunk()
                    .await
                    .map_err(|e| io::Error::other(e.without_url()))?
                {
                    let n = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                    if got.saturating_add(n) > cap {
                        let keep = usize::try_from(cap.saturating_sub(got)).unwrap_or(0);
                        sink(chunk.get(..keep).unwrap_or_default())?;
                        return Ok(false);
                    }
                    got = got.saturating_add(n);
                    sink(&chunk)?;
                }
                Ok(true)
            };
            match tokio::time::timeout(left, fetch).await {
                Ok(r) => r,
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "cold read deadline",
                )),
            }
        })
    }

    /// The archive's files and their sizes (fetched once per read).
    pub(crate) fn list(&mut self, deadline: Instant) -> io::Result<&BTreeMap<String, u64>> {
        if self.listing.is_none() {
            let mut body = Vec::new();
            let mut start = None;
            let whole = self.get(
                self.url(None)?,
                MAX_LISTING_BYTES,
                deadline,
                |h| {
                    start = parse_coverage_start(h)?;
                    Ok(())
                },
                |c| {
                    body.extend_from_slice(c);
                    Ok(())
                },
            )?;
            if !whole {
                return Err(io::Error::other(format!(
                    "archive listing exceeds {MAX_LISTING_BYTES} bytes"
                )));
            }
            self.listing = Some(parse_listing(&body)?);
            self.coverage_start_ms = start;
        }
        Ok(self.listing.get_or_insert_with(BTreeMap::new))
    }

    /// The exporter's archive coverage start from the listing (see
    /// [`COVERAGE_START_HEADER`]); meaningful once [`Self::list`] succeeded.
    pub(crate) fn coverage_start_ms(&self) -> Option<u64> {
        self.coverage_start_ms
    }

    fn staging(&mut self) -> io::Result<PathBuf> {
        if let Some(dir) = &self.staging {
            return Ok(dir.clone());
        }
        let dir = create_private_staging_dir(&std::env::temp_dir())?;
        self.staging = Some(dir.clone());
        Ok(dir)
    }

    /// Fetches `name` (a listed file) into the staging directory, accepting at
    /// most `cap` bytes; returns its local path. A body longer than `cap` is
    /// cut there: `Ok((path, false))`.
    pub(crate) fn fetch(
        &mut self,
        name: &str,
        cap: u64,
        deadline: Instant,
    ) -> io::Result<(PathBuf, bool)> {
        if !servable_name(name) {
            return Err(io::Error::other(format!(
                "not an archive file name: {name}"
            )));
        }
        let path = self.staging()?.join(name);
        // The staging dir is private (0700, created exclusively), but never
        // follow a pre-existing entry: remove it, then create the file new.
        match std::fs::remove_file(&path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let created = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        // A complete download must hold at least what the listing advertised
        // (up to `cap`): files only grow, so a shorter body (an empty or
        // truncated manifest ending at a line boundary) would make missing
        // entries look like a complete archive and turn misses into
        // definitive 404s. Fail closed: the file is unavailable.
        let listed = self.list(deadline)?.get(name).copied().ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("not listed: {name}"))
        })?;
        let expected = listed.min(cap);
        let mut file = std::io::BufWriter::new(created);
        let mut got = 0u64;
        let whole = self.get(
            self.url(Some(name))?,
            cap,
            deadline,
            |_| Ok(()),
            |c| {
                got = got.saturating_add(u64::try_from(c.len()).unwrap_or(u64::MAX));
                file.write_all(c)
            },
        )?;
        file.flush()?;
        if whole {
            check_complete(name, got, expected)?;
        }
        Ok((path, whole))
    }
}

/// A download that ended (HTTP EOF) with fewer than the `expected` bytes the
/// listing advertised is truncated: an error, never a complete file.
fn check_complete(name: &str, got: u64, expected: u64) -> io::Result<()> {
    if got < expected {
        return Err(io::Error::other(format!(
            "archive file {name} truncated: got {got} of {expected} listed bytes"
        )));
    }
    Ok(())
}

/// Creates a fresh staging directory under `base`, exclusively (never reusing
/// an existing path, which another local user could have planted with
/// symlinks) and, on unix, with mode 0700. Retries a bounded number of names.
fn create_private_staging_dir(base: &std::path::Path) -> io::Result<PathBuf> {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut attempts = 0u32;
    loop {
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = base.join(format!("nanobpm-cold-{}-{seq}", std::process::id()));
        #[cfg(unix)]
        let builder = {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = std::fs::DirBuilder::new();
            builder.mode(0o700);
            builder
        };
        #[cfg(not(unix))]
        let builder = std::fs::DirBuilder::new();
        match builder.create(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && attempts < 64 => {
                attempts = attempts.saturating_add(1);
            }
            Err(e) => return Err(e),
        }
    }
}

impl Drop for RemoteFiles {
    fn drop(&mut self) {
        if let Some(dir) = &self.staging {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// Parses the `GET …/files` body. Names that are not bare archive file names
/// are rejected: a listing must never point outside the archive.
fn parse_listing(body: &[u8]) -> io::Result<BTreeMap<String, u64>> {
    let entries: Vec<ListedFile> = serde_json::from_slice(body)
        .map_err(|e| io::Error::other(format!("archive listing unreadable: {e}")))?;
    let mut out = BTreeMap::new();
    for e in entries {
        if !servable_name(&e.name) {
            return Err(io::Error::other(format!(
                "archive listing names a non-archive file: {}",
                e.name
            )));
        }
        out.insert(e.name, e.bytes);
    }
    Ok(out)
}

/// One entry of the `GET …/files` listing.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ListedFile {
    /// Bare file name.
    pub name: String,
    /// Size in bytes.
    pub bytes: u64,
}

/// Lists the servable archive files in `dir` (the exporter side of
/// `GET …/files`), sorted by name.
pub fn list_archive_dir(dir: &Path) -> io::Result<Vec<ListedFile>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !servable_name(&name) {
            continue;
        }
        let meta = entry.metadata()?;
        if meta.is_file() {
            out.push(ListedFile {
                name,
                bytes: meta.len(),
            });
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

#[cfg(test)]
mod tests {
    #[test]
    fn staging_dir_never_reuses_a_preexisting_path() {
        let base = std::env::temp_dir().join(format!("nanobpm-stage-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir(&base).unwrap();
        // Plant every name the next few attempts could pick.
        let first = super::create_private_staging_dir(&base).unwrap();
        let next_seq: u64 = first
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .rsplit('-')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let planted: Vec<_> = (1..=8)
            .map(|i| {
                base.join(format!(
                    "nanobpm-cold-{}-{}",
                    std::process::id(),
                    next_seq + i
                ))
            })
            .collect();
        for p in &planted {
            std::fs::create_dir(p).unwrap();
        }
        let dir = super::create_private_staging_dir(&base).unwrap();
        assert!(
            !planted.contains(&dir),
            "reused a pre-existing staging path"
        );
        assert_ne!(dir, first);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700);
        }
        std::fs::remove_dir_all(&base).unwrap();
    }

    use super::*;

    #[test]
    fn a_download_shorter_than_listed_is_rejected() {
        assert!(check_complete("manifest-p1.ndjson", 0, 10).is_err());
        assert!(check_complete("manifest-p1.ndjson", 9, 10).is_err());
        assert!(check_complete("manifest-p1.ndjson", 10, 10).is_ok());
        // Grown since the listing: fine.
        assert!(check_complete("manifest-p1.ndjson", 12, 10).is_ok());
    }

    #[test]
    fn only_bare_archive_names_are_servable() {
        assert!(servable_name("manifest-p1.ndjson"));
        assert!(servable_name("history-p1-20260101-0.ndjson.gz"));
        for bad in [
            "",
            "../manifest-p1.ndjson",
            "a/history-p1-1-0.ndjson.gz",
            ".lock-p1",
            "history-p1-1-0.ndjson.gz.sealed",
            "secret.txt",
        ] {
            assert!(!servable_name(bad), "{bad}");
        }
    }

    #[test]
    fn a_listing_naming_a_foreign_file_is_rejected() {
        assert!(parse_listing(br#"[{"name":"manifest-p1.ndjson","bytes":3}]"#).is_ok());
        assert!(parse_listing(br#"[{"name":"../etc/passwd","bytes":3}]"#).is_err());
        assert!(parse_listing(b"not json").is_err());
    }

    #[test]
    fn files_url_appends_to_the_path_not_the_query() {
        assert_eq!(
            files_url("https://e:9700/archive?token=t", None).unwrap(),
            "https://e:9700/archive/files?token=t"
        );
        assert_eq!(
            files_url(
                "https://e:9700/archive/?token=t",
                Some("manifest-p1.ndjson")
            )
            .unwrap(),
            "https://e:9700/archive/files/manifest-p1.ndjson?token=t"
        );
        assert_eq!(files_url("http://e/a", None).unwrap(), "http://e/a/files");
        assert!(files_url("not a url", None).is_err());
    }

    #[test]
    fn debug_and_label_never_show_credentials() {
        let s = ExporterSource {
            endpoint: "https://user:pw@exporter:9700/archive?token=t".into(),
            secret: Some("s3cret".into()),
        };
        let shown = format!("{s:?}");
        assert!(!shown.contains("s3cret") && !shown.contains("pw") && !shown.contains("token"));
        assert_eq!(redacted_url(&s.endpoint), "https://exporter:9700/archive");
    }
}

/// The error for a non-success archive read: the status only, never the body
/// (it may echo request credentials).
fn error_for_status(status: reqwest::StatusCode) -> io::Error {
    io::Error::other(format!("nano-exporter archive read returned {status}"))
}

#[cfg(test)]
mod error_status_tests {
    #[test]
    fn non_success_error_carries_only_the_status() {
        let e = super::error_for_status(reqwest::StatusCode::UNAUTHORIZED);
        assert_eq!(
            e.to_string(),
            "nano-exporter archive read returned 401 Unauthorized"
        );
    }
}
