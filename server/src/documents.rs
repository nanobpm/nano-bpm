//! Camunda `/v2/documents` API (issue #2905): upload, batch upload, download,
//! delete and time-limited links.
//!
//! Camunda 8.8+ clients (the connectors runtime's `CamundaDocumentStoreImpl`,
//! the AI Agent connector's `camunda-document` conversation store, the
//! orchestration-cluster-api / Java client document commands) store files
//! through these endpoints. nano mirrors Camunda's `document-store` backends:
//!
//! * `in-memory` (the default, like Camunda) — documents live in the gateway
//!   process and are lost on restart;
//! * `local` — documents are files under a directory, so they survive a restart
//!   and can be shared by every node of a cluster that mounts the same path.
//!
//! The backend, size limit, link secret and expiry sweep are configured through
//! environment variables (see [`DocumentConfig::from_env`]). A document carries
//! a SHA-256 `contentHash`; a download or link that names a hash must match it.
//! Expired documents (`metadata.expiresAt` in the past) are invisible at once and
//! removed by the background [`sweep_expired`] task.
//!
//! A **link** is a time-limited, HMAC-signed gateway URL
//! (`/document-links/{token}`). The token itself is the credential, so the path
//! is exempt from the security gate (like a cloud store's presigned URL): anyone
//! holding the URL may download the document until the link expires, and nobody
//! can forge or extend one without the link secret.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};

use axum::body::Body;
use axum::extract::Multipart;
use axum::http::{Response, StatusCode, header};
use chrono::{DateTime, Utc};
use nanobpm_gateway_rest::{apis, models, types};
use nanobpmn_document_store::MULTIPART_OVERHEAD_BYTES;
use nanobpmn_document_store::{
    BATCH_METADATA_HEADER, BatchFile, MemoryDocuments, batch_document, batch_failure, batch_names,
    link_expiry, new_document, parse_metadata, parse_metadata_list, reference,
    validate_document_id,
};
pub use nanobpmn_document_store::{
    DEFAULT_MAX_SIZE_BYTES, DocumentError, IN_MEMORY_STORE_ID, LINK_PREFIX, MAX_BATCH_DOCUMENTS,
    NewDocument, StoredMetadata,
};
#[cfg(test)]
use nanobpmn_document_store::{MAX_DOCUMENT_ID_LEN, content_hash};
#[cfg(test)]
use nanobpmn_document_store::{link_scheme, link_url_for};
use nanobpmn_engine_core::ProblemKind;

use crate::document_tail::{self, DocumentTail, HeldDir, document_files, remove_if_present};
use crate::{ServerImpl, problem, rejection};

/// Store id of the local-filesystem backend.
pub const LOCAL_STORE_ID: &str = "local";

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Which backend holds the documents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Backend {
    InMemory,
    Local(PathBuf),
}

/// Document-store configuration.
#[derive(Debug, Clone)]
pub struct DocumentConfig {
    pub backend: Backend,
    /// Largest accepted document, in bytes.
    pub max_size_bytes: u64,
    /// HMAC key that signs links. Random per process unless configured, so set
    /// `NANOBPM_DOCUMENT_LINK_SECRET` for links that survive a restart or are
    /// served by any node of a cluster.
    pub link_secret: Vec<u8>,
    /// Operator-configured external base URL (`NANOBPM_DOCUMENT_LINK_BASE_URL`)
    /// that links are built on, e.g. when TLS terminates at a reverse proxy.
    /// `None` derives the link from the request's `Host` and the listener.
    pub link_base_url: Option<String>,
}

impl DocumentConfig {
    /// An in-memory store with the default limits and a random link secret.
    pub fn in_memory() -> Self {
        Self {
            backend: Backend::InMemory,
            max_size_bytes: DEFAULT_MAX_SIZE_BYTES,
            link_secret: random_secret(),
            link_base_url: None,
        }
    }

    /// Reads the configuration:
    ///
    /// * `NANOBPM_DOCUMENT_STORE` — `in-memory` (default) or `local`;
    /// * `NANOBPM_DOCUMENT_STORE_PATH` — the directory of the `local` store
    ///   (required for it);
    /// * `NANOBPM_DOCUMENT_MAX_SIZE_BYTES` — per-document limit (default 10 MiB);
    /// * `NANOBPM_DOCUMENT_LINK_SECRET` — link signing secret (default random);
    ///   when set it must be randomly generated and at least
    ///   [`MIN_API_TOKEN_LEN`](nano_server_net::remote_auth::MIN_API_TOKEN_LEN)
    ///   characters, since anyone holding a link can attack it offline;
    /// * `NANOBPM_DOCUMENT_LINK_BASE_URL` — external `http(s)://host[:port][/path]`
    ///   links are advertised on (set it behind a TLS-terminating proxy).
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// [`from_env`](Self::from_env) over an injectable lookup (for tests).
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let get = |k: &str| {
            get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let backend = match get("NANOBPM_DOCUMENT_STORE").as_deref() {
            None | Some("in-memory") | Some("inmemory") => Backend::InMemory,
            Some("local") => match get("NANOBPM_DOCUMENT_STORE_PATH") {
                Some(p) => Backend::Local(PathBuf::from(p)),
                None => {
                    return Err("NANOBPM_DOCUMENT_STORE=local requires \
                                NANOBPM_DOCUMENT_STORE_PATH (the document directory)"
                        .to_string());
                }
            },
            Some(other) => {
                return Err(format!(
                    "NANOBPM_DOCUMENT_STORE={other:?} is not a document store \
                     (expected `in-memory` or `local`)"
                ));
            }
        };
        let max_size_bytes = match get("NANOBPM_DOCUMENT_MAX_SIZE_BYTES") {
            None => DEFAULT_MAX_SIZE_BYTES,
            Some(v) => match v.parse::<u64>() {
                Ok(n) if n > 0 => n,
                _ => {
                    return Err(format!(
                        "NANOBPM_DOCUMENT_MAX_SIZE_BYTES={v:?} is not a positive byte count"
                    ));
                }
            },
        };
        let link_secret = match get("NANOBPM_DOCUMENT_LINK_SECRET") {
            Some(s) if s.chars().count() < nano_server_net::remote_auth::MIN_API_TOKEN_LEN => {
                return Err(format!(
                    "NANOBPM_DOCUMENT_LINK_SECRET is too short: use at least {} randomly \
                     generated characters (e.g. `openssl rand -hex 32`)",
                    nano_server_net::remote_auth::MIN_API_TOKEN_LEN
                ));
            }
            Some(s) => s.into_bytes(),
            None => random_secret(),
        };
        let link_base_url = match get("NANOBPM_DOCUMENT_LINK_BASE_URL") {
            None => None,
            Some(v) => Some(parse_link_base_url(&v).ok_or_else(|| {
                format!(
                    "NANOBPM_DOCUMENT_LINK_BASE_URL={v:?} is not an absolute http(s) URL \
                     without query or fragment"
                )
            })?),
        };
        Ok(Self {
            backend,
            max_size_bytes,
            link_secret,
            link_base_url,
        })
    }
}

/// Validates an external link base URL, returning it without a trailing `/`.
fn parse_link_base_url(v: &str) -> Option<String> {
    let rest = v
        .strip_prefix("https://")
        .or_else(|| v.strip_prefix("http://"))?;
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty()
        || authority.contains('@')
        || v.contains(['?', '#'])
        || v.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return None;
    }
    // Lexical checks alone accept `host:abc`, `host:70000`, `[broken`: a full
    // URL parse rejects every malformed authority (bad port, bad IP literal,
    // bad host) so no unusable base is embedded in generated links.
    let parsed = reqwest::Url::parse(v).ok()?;
    if parsed.host_str().is_none_or(str::is_empty)
        || parsed.username() != ""
        || parsed.password().is_some()
    {
        return None;
    }
    Some(v.trim_end_matches('/').to_string())
}

fn random_secret() -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
    out.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
    out
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

/// The problem for an endpoint that only knows 400 (create/link).
fn bad_request(e: &DocumentError) -> models::ProblemDetail {
    match e.server_failure() {
        Some((status, title)) => problem(title, status, e.detail()),
        None => rejection(ProblemKind::InvalidArgument, e.detail()),
    }
}

/// The document store: one backend plus the limits that govern it.
pub struct DocumentStore {
    config: DocumentConfig,
    memory: Mutex<MemoryDocuments>,
    /// The `local` store's changes, recorded while a standby is held (#4454).
    tail: DocumentTail,
    /// Set while this node hands over (#4548): the `local` store refuses every
    /// change. Writers read it under the store's exclusive lock.
    paused: AtomicBool,
    /// The data directories whose handover record must name a document change
    /// before the first one is made; emptied by it.
    unnoted: Mutex<Vec<PathBuf>>,
    /// Names this process in the directory of the `local` store; see
    /// [`Self::directory_marks`].
    mark: String,
}

/// The marks in a document directory: see [`DocumentStore::directory_marks`].
#[derive(Debug)]
pub(crate) struct DirectoryMarks {
    /// The mark of this process.
    pub(crate) own: String,
    /// All marks in the directory, with that of this process.
    pub(crate) found: BTreeSet<String>,
}

/// The documents linked for a base copy ([`DocumentStore::pin_for_copy`]).
pub(crate) struct PinnedDocuments {
    pub(crate) store: PathBuf,
    pub(crate) held: HeldDir,
    /// The change the links follow: every later one is in the change log.
    pub(crate) from: u64,
}

/// Name of the `local` store's lock file. It starts with `.`, which no
/// document id may, so it can never collide with a document's files.
const LOCAL_LOCK_FILE: &str = ".store.lock";

impl DocumentStore {
    /// The store of `config`. It creates nothing: see [`Self::create_dir`].
    pub(crate) fn new(config: DocumentConfig) -> Self {
        Self {
            config,
            memory: Mutex::new(MemoryDocuments::default()),
            tail: DocumentTail::default(),
            paused: AtomicBool::new(false),
            unnoted: Mutex::new(Vec::new()),
            mark: uuid::Uuid::new_v4().to_string(),
        }
    }

    /// Creates the `local` store's directory. Called at boot once every data
    /// directory passed its checks: one that took a document store over
    /// refuses to start without it, and an empty one would hide its loss
    /// (#4548).
    pub(crate) fn create_dir(&self) -> Result<(), String> {
        let Some(dir) = self.local_dir() else {
            return Ok(());
        };
        document_tail::create_dirs(dir).map_err(|e| {
            format!(
                "cannot create document store directory {}: {e}",
                dir.display()
            )
        })
    }

    /// Refuses every change of the `local` store from now on, until
    /// [`Self::resume`]. One already under way ends before
    /// [`Self::settle`] returns.
    pub(crate) fn pause(&self) {
        self.paused.store(true, Ordering::SeqCst);
    }

    /// Lifts [`Self::pause`].
    pub(crate) fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
    }

    /// While paused: waits for the changes under way, then returns the last
    /// one's number and the store's [`document_tail::inventory`]. `None` for
    /// the in-memory store, which is not handed over.
    ///
    /// All of it is durable then, as a rollback returns to these documents
    /// also after a power loss: [`Self::pin_for_copy`] synced those from before
    /// the standby, and [`Self::create`] each one since. The directory is
    /// synced here for the expiry sweep, which does not wait for that.
    pub(crate) fn settle(&self) -> Result<Option<(u64, String)>, DocumentError> {
        let Some(dir) = self.local_dir() else {
            return Ok(None);
        };
        let _lock = Self::lock_local(dir, true)?;
        document_tail::sync_dir(dir).map_err(Self::io)?;
        let digest = document_tail::inventory(dir).map_err(Self::io)?;
        Ok(Some((self.tail.head(), digest)))
    }

    /// Has the first document change noted in the handover record of the data
    /// directory `dir`, which this node serves.
    pub(crate) fn note_changes_in(&self, dir: &Path) {
        let mut unnoted = self.unnoted.lock().unwrap_or_else(|e| e.into_inner());
        unnoted.push(dir.to_path_buf());
    }

    /// Durably notes that this node changes a document, before it does: after a
    /// go-live that rules out the rollback (#4548). The change must not be made
    /// when this fails.
    fn note_change(&self) -> Result<(), DocumentError> {
        let mut unnoted = self.unnoted.lock().unwrap_or_else(|e| e.into_inner());
        while let Some(dir) = unnoted.last() {
            nano_server_storage::handover::note_document_change(dir).map_err(Self::io)?;
            unnoted.pop();
        }
        Ok(())
    }

    /// The exclusive lock for a change, refused while the store is paused.
    fn lock_for_change(&self, dir: &Path) -> Result<std::fs::File, DocumentError> {
        let lock = Self::lock_local(dir, true)?;
        if self.paused.load(Ordering::SeqCst) {
            return Err(DocumentError::Paused);
        }
        Ok(lock)
    }

    /// The directory of the `local` store.
    pub(crate) fn local_dir(&self) -> Option<&Path> {
        match &self.config.backend {
            Backend::InMemory => None,
            Backend::Local(dir) => Some(dir),
        }
    }

    /// Leaves the mark of this process in the directory of the `local` store, and
    /// returns the marks of all. Two processes use one directory when each finds
    /// the mark of the other. An id kept in the directory would not show that: a
    /// copy of the directory has the same one. `None` for the in-memory store.
    pub(crate) fn directory_marks(&self) -> Result<Option<DirectoryMarks>, DocumentError> {
        let Some(dir) = self.local_dir() else {
            return Ok(None);
        };
        let _lock = Self::lock_local(dir, true)?;
        let own = dir.join(format!("{MARK_PREFIX}{}", self.mark));
        std::fs::write(&own, &self.mark).map_err(Self::io)?;
        let written = |path: &Path| std::fs::metadata(path)?.modified();
        // Both times are from the clock of the file system.
        let now = written(&own).map_err(Self::io)?;
        let mut found = BTreeSet::new();
        for entry in std::fs::read_dir(dir).map_err(Self::io)? {
            let entry = entry.map_err(Self::io)?;
            let name = entry.file_name();
            let Some(mark) = name.to_str().and_then(|n| n.strip_prefix(MARK_PREFIX)) else {
                continue;
            };
            let age = written(&entry.path())
                .ok()
                .and_then(|at| now.duration_since(at).ok());
            if age.is_some_and(|age| age > MARK_LIFETIME) {
                // One that stays is only listed once more.
                let _ = std::fs::remove_file(entry.path());
                continue;
            }
            found.insert(mark.to_string());
        }
        Ok(Some(DirectoryMarks {
            own: self.mark.clone(),
            found,
        }))
    }

    /// The change log of the `local` store; `None` for the in-memory one,
    /// whose documents do not outlive the process and are not copied.
    pub(crate) fn tail(&self) -> Option<&DocumentTail> {
        self.local_dir().map(|_| &self.tail)
    }

    /// Records a change made under the exclusive lock; see [`Self::changed`].
    fn record(&self, id: &str, stored: Option<(&[u8], &Path)>) -> bool {
        self.tail.record(id, stored)
    }

    /// After the lock is released: a recorded change counts against the
    /// standby's hold budget, which may end the hold.
    fn changed(&self, recorded: bool) {
        if recorded {
            crate::standby::check_hold();
        }
    }

    /// Starts recording changes, then links every document of the `local`
    /// store into a private directory: no content is read, and uploads go on
    /// between any two documents. The links are the documents at `from` plus
    /// some of the changes since, which a replay of the log settles.
    pub(crate) fn pin_for_copy(
        &self,
        position: document_tail::Position,
    ) -> Result<Option<PinnedDocuments>, DocumentError> {
        let Some(dir) = self.local_dir() else {
            return Ok(None);
        };
        let (from, held) = {
            let _lock = Self::lock_local(dir, true)?;
            (
                self.tail.start(dir, position).map_err(Self::io)?,
                HeldDir::create(dir).map_err(Self::io)?,
            )
        };
        let files = held.files();
        for entry in std::fs::read_dir(dir).map_err(Self::io)? {
            let path = entry.map_err(Self::io)?.path();
            let Some(id) = document_tail::metadata_id(&path) else {
                continue;
            };
            Self::pin_document(dir, &files, id)?;
        }
        document_tail::sync_dir(dir).map_err(Self::io)?;
        Ok(Some(PinnedDocuments {
            store: dir.to_path_buf(),
            held,
            from,
        }))
    }

    /// Links the current version of document `id` into `files`, its content
    /// and metadata together. One deleted since the listing is fine: the log
    /// has it. A listing may name a document twice when others come and go
    /// meanwhile, so an earlier version's links are replaced. The document is
    /// synced, since an earlier release stored it without that.
    pub(crate) fn pin_document(dir: &Path, files: &Path, id: &str) -> Result<(), DocumentError> {
        let (bin, json) = document_files(dir, id);
        let (to_bin, to_json) = document_files(files, id);
        let lock = Self::lock_local(dir, false)?;
        if json.exists() && bin.exists() {
            remove_if_present(&to_json).map_err(Self::io)?;
            remove_if_present(&to_bin).map_err(Self::io)?;
            document_tail::link_or_copy(&bin, &to_bin).map_err(Self::io)?;
            document_tail::link_or_copy(&json, &to_json).map_err(Self::io)?;
            let open = |p: &Path| std::fs::File::open(p).map_err(Self::io);
            let stored = [open(&bin)?, open(&json)?];
            // Clients do not wait for the disk.
            drop(lock);
            for file in &stored {
                document_tail::sync_opened(file).map_err(Self::io)?;
            }
        }
        Ok(())
    }

    pub fn store_id(&self) -> &'static str {
        match self.config.backend {
            Backend::InMemory => IN_MEMORY_STORE_ID,
            Backend::Local(_) => LOCAL_STORE_ID,
        }
    }

    /// Rejects a `storeId` naming any store but this one.
    pub fn check_store_id(&self, store_id: Option<&str>) -> Result<(), DocumentError> {
        match store_id {
            None => Ok(()),
            Some(s) if s.is_empty() || s == self.store_id() => Ok(()),
            Some(s) => Err(DocumentError::StoreNotFound(s.to_string())),
        }
    }

    /// Takes the `local` store's directory-wide lock: exclusive for writers
    /// (create/delete/sweep), shared for readers. It is an OS file lock on a file
    /// inside the store directory, so it coordinates every process (every
    /// gateway node) sharing that directory, not just this one: a reader always
    /// sees one document's metadata and content together, and a check-then-act
    /// step (duplicate-id check, expiry sweep) cannot interleave with another
    /// node's write. Released when the returned file is dropped.
    fn lock_local(dir: &Path, exclusive: bool) -> Result<std::fs::File, DocumentError> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(LOCAL_LOCK_FILE))
            .map_err(Self::io)?;
        if exclusive {
            file.lock().map_err(Self::io)?;
        } else {
            file.lock_shared().map_err(Self::io)?;
        }
        Ok(file)
    }

    fn io(e: impl std::fmt::Display) -> DocumentError {
        DocumentError::Io(e.to_string())
    }

    /// Stores a document; returns its metadata (with the content hash).
    pub fn create(
        &self,
        doc: NewDocument,
        now: DateTime<Utc>,
    ) -> Result<(String, StoredMetadata), DocumentError> {
        let doc = nanobpmn_document_store::prepare(doc, self.config.max_size_bytes, now, || {
            uuid::Uuid::new_v4().to_string()
        })?;
        match &self.config.backend {
            Backend::InMemory => self
                .memory
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(doc, now),
            Backend::Local(dir) => {
                let lock = self.lock_for_change(dir)?;
                let (bin, json) = document_files(dir, &doc.id);
                match self.read_local_meta(&json) {
                    Ok(Some(existing)) if !existing.expired(now) => {
                        return Err(DocumentError::AlreadyExists(doc.id));
                    }
                    Err(e) => return Err(e),
                    _ => {}
                }
                // Content first, metadata last: a document is visible only once
                // its metadata exists, so a torn write never serves partial data.
                let encoded = serde_json::to_vec(&doc.meta).map_err(Self::io)?;
                self.note_change()?;
                publish_local(&bin, &json, &doc.content, &encoded, write_atomic)
                    .and_then(|()| {
                        // Acknowledged only once a power loss keeps it.
                        document_tail::sync_dir(dir).inspect_err(|_| {
                            let _ = std::fs::remove_file(&json);
                            let _ = std::fs::remove_file(&bin);
                        })
                    })
                    .map_err(Self::io)?;
                let recorded = self.record(&doc.id, Some((&encoded, &bin)));
                drop(lock);
                self.changed(recorded);
                Ok((doc.id, doc.meta))
            }
        }
    }

    fn read_local_meta(&self, json: &Path) -> Result<Option<StoredMetadata>, DocumentError> {
        match std::fs::read(json) {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(Self::io),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Self::io(e)),
        }
    }

    /// The document's metadata and content. An expired document is not found;
    /// a supplied hash must match.
    pub fn get(
        &self,
        id: &str,
        expected_hash: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<(StoredMetadata, Vec<u8>), DocumentError> {
        self.lookup(id, expected_hash, now, true)
            .map(|(m, c)| (m, c.unwrap_or_default()))
    }

    /// The document's metadata only — the same existence, expiry and hash
    /// checks as [`Self::get`] (including that the local content file
    /// exists), without reading or cloning the content.
    pub fn metadata(
        &self,
        id: &str,
        expected_hash: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<StoredMetadata, DocumentError> {
        self.lookup(id, expected_hash, now, false).map(|(m, _)| m)
    }

    fn lookup(
        &self,
        id: &str,
        expected_hash: Option<&str>,
        now: DateTime<Utc>,
        with_content: bool,
    ) -> Result<(StoredMetadata, Option<Vec<u8>>), DocumentError> {
        if validate_document_id(id).is_err() {
            return Err(DocumentError::NotFound(id.to_string()));
        }
        let not_found = || DocumentError::NotFound(id.to_string());
        // Every check (existence, expiry, hash) runs on the metadata alone,
        // BEFORE the content is read: an invalid request never reads or
        // buffers a possibly large payload.
        match &self.config.backend {
            Backend::InMemory => self
                .memory
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .lookup(id, expected_hash, now, with_content),
            Backend::Local(dir) => {
                let _lock = Self::lock_local(dir, false)?;
                let (bin, json) = document_files(dir, id);
                let Some(meta) = self.read_local_meta(&json)? else {
                    return Err(not_found());
                };
                meta.check(id, expected_hash, now)?;
                let content = if with_content {
                    std::fs::read(&bin).map(Some)
                } else {
                    std::fs::metadata(&bin).map(|_| None)
                };
                match content {
                    Ok(c) => Ok((meta, c)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(not_found()),
                    Err(e) => Err(Self::io(e)),
                }
            }
        }
    }

    /// Deletes a document; an absent (or already expired) one is not found.
    pub fn delete(&self, id: &str, now: DateTime<Utc>) -> Result<(), DocumentError> {
        if validate_document_id(id).is_err() {
            return Err(DocumentError::NotFound(id.to_string()));
        }
        match &self.config.backend {
            Backend::InMemory => self
                .memory
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .delete(id, now),
            Backend::Local(dir) => {
                let lock = self.lock_for_change(dir)?;
                let (bin, json) = document_files(dir, id);
                let meta = self.read_local_meta(&json)?;
                if meta.is_some() {
                    self.note_change()?;
                }
                // Removing the metadata is what deletes the document (it is
                // the visibility marker), so its failure is the request's.
                // The content is cleanup: a failure there is logged and the
                // orphaned `.bin` is removed by the next sweep.
                remove_if_present(&json).map_err(Self::io)?;
                if let Err(e) = remove_if_present(&bin) {
                    tracing::warn!(
                        id,
                        error = %e,
                        "document store: could not remove deleted content; the next sweep retries"
                    );
                }
                let recorded = meta.is_some() && self.record(id, None);
                // Acknowledged only once a power loss keeps it. The document is
                // gone either way, so the standby gets the change either way.
                let durable = match meta {
                    Some(_) => document_tail::sync_dir(dir).map_err(Self::io),
                    None => Ok(()),
                };
                drop(lock);
                self.changed(recorded);
                match meta {
                    Some(m) if !m.expired(now) => durable,
                    _ => Err(DocumentError::NotFound(id.to_string())),
                }
            }
        }
    }

    /// Removes every expired document; returns how many were removed.
    pub fn sweep(&self, now: DateTime<Utc>) -> usize {
        match &self.config.backend {
            Backend::InMemory => self
                .memory
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sweep(now),
            Backend::Local(dir) => {
                let entries = match std::fs::read_dir(dir) {
                    Ok(entries) => entries,
                    Err(e) => {
                        tracing::warn!(error = %e, "document store: sweep could not list the store; retrying next sweep");
                        return 0;
                    }
                };
                let mut removed = 0;
                for entry in entries.flatten() {
                    let path = entry.path();
                    if is_staging_file(&path) {
                        // Every staging write happens under the exclusive
                        // lock, so a `.tmp-*` seen while holding it is an
                        // interrupted (e.g. crashed) upload's leftover.
                        match Self::lock_local(dir, true) {
                            Ok(_lock) => match remove_if_present(&path) {
                                Ok(()) => removed += 1,
                                Err(e) => {
                                    tracing::warn!(error = %e, "document store: could not remove an abandoned staging file; retrying next sweep")
                                }
                            },
                            Err(e) => {
                                tracing::warn!(error = %e.detail(), "document store: sweep could not lock the store; retrying next sweep")
                            }
                        }
                        continue;
                    }
                    if document_tail::is_held_dir(&path) {
                        // Files held for a standby by a process that ended.
                        if let Ok(_lock) = Self::lock_local(dir, true)
                            && document_tail::remove_stale(&path)
                        {
                            removed += 1;
                        }
                        continue;
                    }
                    let ext = path.extension().and_then(|e| e.to_str());
                    if ext != Some("json") && ext != Some("bin") {
                        continue;
                    }
                    let Some(id) = path.file_stem().and_then(|s| s.to_str()) else {
                        continue;
                    };
                    if validate_document_id(id).is_err() {
                        continue;
                    }
                    // One short exclusive lock per entry, never across the
                    // whole sweep, so the store stays responsive. Re-read under
                    // the lock: another node may have replaced the document.
                    let lock = match self.lock_for_change(dir) {
                        Ok(lock) => lock,
                        // Documents expire on the node that leads next.
                        Err(DocumentError::Paused) => return removed,
                        Err(e) => {
                            tracing::warn!(id, error = %e.detail(), "document store: sweep could not lock the store; retrying next sweep");
                            continue;
                        }
                    };
                    let (bin, json) = document_files(dir, id);
                    let mut recorded = false;
                    let target = if ext == Some("bin") {
                        // Content whose metadata is gone: a delete (or sweep)
                        // whose content removal failed. Remove the orphan.
                        if json.exists() || !bin.exists() {
                            continue;
                        }
                        &bin
                    } else {
                        match self.read_local_meta(&json) {
                            Ok(Some(m)) if m.expired(now) => {}
                            _ => continue,
                        }
                        if let Err(e) = self.note_change() {
                            tracing::warn!(id, error = %e.detail(), "document store: could not note an expiry; retrying next sweep");
                            continue;
                        }
                        if let Err(e) = remove_if_present(&json) {
                            tracing::warn!(id, error = %e, "document store: could not remove expired metadata; retrying next sweep");
                            continue;
                        }
                        recorded = self.record(id, None);
                        &bin
                    };
                    match remove_if_present(target) {
                        Ok(()) => removed += 1,
                        Err(e) => tracing::warn!(
                            id,
                            error = %e,
                            "document store: could not remove document content; retrying next sweep"
                        ),
                    }
                    drop(lock);
                    self.changed(recorded);
                }
                removed
            }
        }
    }

    // -- links ---------------------------------------------------------------

    /// Creates the signed link token for a document (after checking it exists
    /// and matches `expected_hash`). Returns the token and its expiry.
    pub fn create_link(
        &self,
        id: &str,
        expected_hash: Option<&str>,
        ttl_ms: Option<i64>,
        now: DateTime<Utc>,
    ) -> Result<(String, DateTime<Utc>), DocumentError> {
        // The ttl is validated before the lookup, as Camunda does.
        link_expiry(ttl_ms, None, now)?;
        let meta = self.metadata(id, expected_hash, now)?;
        let expires = link_expiry(ttl_ms, meta.expires_at, now)?;
        let claims = nanobpmn_document_store::LinkClaims {
            s: self.store_id().to_string(),
            d: id.to_string(),
            h: meta.content_hash,
            e: expires.timestamp_millis(),
        };
        let token = nanobpmn_document_store::sign_link(&self.config.link_secret, &claims)?;
        Ok((token, expires))
    }

    /// Resolves a link token to its document, verifying signature and expiry.
    pub fn resolve_link(
        &self,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<(StoredMetadata, Vec<u8>), DocumentError> {
        let claims = nanobpmn_document_store::verify_link(
            &self.config.link_secret,
            token,
            self.store_id(),
            now,
        )
        .ok_or_else(|| DocumentError::NotFound("<link>".to_string()))?;
        self.get(&claims.d, Some(&claims.h), now)
    }
}

const STAGING_PREFIX: &str = ".tmp-";

/// Begins the name of a mark ([`DocumentStore::directory_marks`]). It is no
/// document: an id has no leading dot.
const MARK_PREFIX: &str = ".nano-mark-";

/// A mark this old is from a process that ended. One that still runs writes its
/// mark again each time it looks.
const MARK_LIFETIME: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// Whether `path` names a staging file written by [`write_atomic`].
fn is_staging_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.starts_with(STAGING_PREFIX))
}

/// Replaces `path`. The content is durable then, the name only after a
/// [`document_tail::sync_dir`].
fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    // The temporary name is independent of the target's (and so of the id's
    // length); its leading `.` keeps it out of the id namespace.
    let tmp = path.with_file_name(format!("{STAGING_PREFIX}{}", uuid::Uuid::new_v4()));
    stage_and_publish(&tmp, path, |t| document_tail::write_synced(t, bytes))
}

/// Stages via `stage` at `tmp`, then renames onto `path`. On ANY failure
/// (a partial staging write as much as the rename) the staging file is
/// removed at once; one a crash leaves behind is removed by the next sweep.
fn stage_and_publish(
    tmp: &Path,
    path: &Path,
    stage: impl FnOnce(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    stage(tmp)
        .and_then(|()| std::fs::rename(tmp, path))
        .inspect_err(|_| {
            let _ = std::fs::remove_file(tmp);
        })
}

/// Publishes a local document: content first, metadata last. If the
/// metadata write fails the content is rolled back, since without a `.json`
/// entry the sweeper would never find (and remove) the bytes.
fn publish_local(
    bin: &Path,
    json: &Path,
    content: &[u8],
    meta: &[u8],
    write: impl Fn(&Path, &[u8]) -> std::io::Result<()>,
) -> std::io::Result<()> {
    write(bin, content)?;
    write(json, meta).inspect_err(|_| {
        let _ = std::fs::remove_file(bin);
    })
}

// ---------------------------------------------------------------------------
// Process-wide store
// ---------------------------------------------------------------------------

static STORE: OnceLock<DocumentStore> = OnceLock::new();
static LINK_SCHEME: OnceLock<&'static str> = OnceLock::new();

/// The process-wide store. Boot installs the configured one
/// ([`install_from_env`]); anything earlier (unit tests) gets the default
/// in-memory store.
pub fn store() -> &'static DocumentStore {
    STORE.get_or_init(|| DocumentStore::new(DocumentConfig::in_memory()))
}

/// The directory of the `local` store the environment configures.
pub(crate) fn configured_dir() -> Result<Option<PathBuf>, String> {
    Ok(match DocumentConfig::from_env()?.backend {
        Backend::InMemory => None,
        Backend::Local(dir) => Some(dir),
    })
}

/// Installs the store configured by the environment. Called once at boot,
/// before the listener accepts requests; a bad configuration is a boot error.
/// [`DocumentStore::create_dir`] makes its directory later in the boot.
pub fn install_from_env() -> Result<(), String> {
    let config = DocumentConfig::from_env()?;
    let store = DocumentStore::new(config);
    tracing::info!(
        store_id = store.store_id(),
        max_size_bytes = store.config.max_size_bytes,
        "document store ready"
    );
    STORE
        .set(store)
        .map_err(|_| "document store already installed".to_string())
}

/// Records the public scheme (`http`/`https`) links are advertised with.
pub fn set_link_scheme(scheme: &'static str) {
    let _ = LINK_SCHEME.set(scheme);
}

/// Background sweep removing expired documents and abandoned staging files,
/// every `interval`. The first tick fires immediately, so staging files left
/// by uploads interrupted before a restart are removed at startup.
pub fn spawn_sweeper(interval: std::time::Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let removed = tokio::task::spawn_blocking(|| sweep_expired(Utc::now()))
                .await
                .unwrap_or(0);
            if removed > 0 {
                tracing::debug!(removed, "document store: swept expired documents");
            }
        }
    });
}

/// One sweep of the process-wide store.
pub fn sweep_expired(now: DateTime<Utc>) -> usize {
    store().sweep(now)
}

/// The request body limit for a `/v2/documents` upload path, derived from the
/// per-document limit; `None` for every other path.
pub fn upload_body_limit(method: &axum::http::Method, path: &str) -> Option<usize> {
    if method != axum::http::Method::POST {
        return None;
    }
    let max = store().config.max_size_bytes;
    let limit = match path.trim_end_matches('/') {
        "/v2/documents" => nanobpmn_document_store::upload_body_limit(max, false),
        "/v2/documents/batch" => nanobpmn_document_store::upload_body_limit(max, true),
        _ => return None,
    };
    Some(usize::try_from(limit).unwrap_or(usize::MAX))
}

/// Middleware raising the body limit of the upload routes to the configured
/// document size (axum's default 2 MiB would otherwise cap every upload).
pub async fn body_limit_layer(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if let Some(limit) = upload_body_limit(req.method(), req.uri().path()) {
        axum::extract::DefaultBodyLimit::max(limit).apply(&mut req);
    }
    let remap = has_no_5xx_variant(req.method(), req.uri().path())
        || (req.method() == axum::http::Method::DELETE
            && req.uri().path().starts_with("/v2/documents/"));
    let resp = next.run(req).await;
    if remap {
        server_errors_as_5xx(resp).await
    } else {
        resp
    }
}

/// Whether `path` is a document endpoint whose generated response enum has no
/// 5xx variant (uploads and link creation): their handlers answer a store I/O
/// failure as a problem body with `status: 500`, which
/// [`body_limit_layer`] turns into the real HTTP status.
fn has_no_5xx_variant(method: &axum::http::Method, path: &str) -> bool {
    if method != axum::http::Method::POST {
        return false;
    }
    let path = path.trim_end_matches('/');
    path == "/v2/documents"
        || path == "/v2/documents/batch"
        || path
            .strip_prefix("/v2/documents/")
            .and_then(|rest| rest.strip_suffix("/links"))
            .is_some_and(|id| !id.is_empty() && !id.contains('/'))
}

/// Re-statuses a `400` or `500` whose problem body names another 5xx status (a
/// store failure on an endpoint whose generated enum lacks that status) to that
/// one, so clients classify and retry a server failure correctly.
async fn server_errors_as_5xx(resp: axum::response::Response) -> axum::response::Response {
    if !matches!(
        resp.status(),
        StatusCode::BAD_REQUEST | StatusCode::INTERNAL_SERVER_ERROR
    ) {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, MULTIPART_OVERHEAD_BYTES as usize).await else {
        parts.status = StatusCode::INTERNAL_SERVER_ERROR;
        return Response::from_parts(parts, Body::empty());
    };
    let server_error = serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()
        .and_then(|v| v.get("status").and_then(serde_json::Value::as_u64))
        .and_then(|s| StatusCode::from_u16(u16::try_from(s).ok()?).ok())
        .filter(StatusCode::is_server_error);
    if let Some(status) = server_error {
        parts.status = status;
    }
    Response::from_parts(parts, Body::from(bytes))
}

/// `GET /document-links/{token}`: serves a document through a signed link.
pub async fn link_handler(
    axum::extract::Path(token): axum::extract::Path<String>,
) -> axum::response::Response {
    let resolved = tokio::task::spawn_blocking(move || store().resolve_link(&token, Utc::now()))
        .await
        .unwrap_or_else(|e| Err(DocumentError::Io(e.to_string())));
    match resolved {
        Ok((meta, content)) => content_response(&meta, content),
        Err(DocumentError::Io(e)) => plain(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(_) => plain(
            StatusCode::NOT_FOUND,
            nanobpmn_document_store::INVALID_LINK_DETAIL.to_string(),
        ),
    }
}

fn content_response(meta: &StoredMetadata, content: Vec<u8>) -> axum::response::Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, meta.content_type.as_str())
        .header(
            header::CONTENT_DISPOSITION,
            nanobpmn_document_store::content_disposition(&meta.file_name),
        )
        .body(Body::from(content))
        .unwrap_or_else(|_| {
            // An unrepresentable stored content type: fall back to bytes.
            let mut r = Response::new(Body::empty());
            *r.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            r
        })
}

fn plain(status: StatusCode, detail: String) -> axum::response::Response {
    let mut r = Response::new(Body::from(detail));
    *r.status_mut() = status;
    r
}

// ---------------------------------------------------------------------------
// REST handlers (delegated from the generated `Document` trait)
// ---------------------------------------------------------------------------

/// The link URL for `token`, on the host the client addressed.
fn link_url(host: &str, token: &str) -> String {
    let tls = LINK_SCHEME.get().copied() == Some("https");
    nanobpmn_document_store::link_url_for(store().config.link_base_url.as_deref(), host, tls, token)
}

/// Reads one multipart part fully, enforcing the document size limit.
async fn read_part(
    field: &mut axum::extract::multipart::Field<'_>,
    max: u64,
) -> Result<Vec<u8>, DocumentError> {
    let mut out = Vec::new();
    loop {
        match field.chunk().await {
            Ok(Some(chunk)) => {
                out.extend_from_slice(&chunk);
                if out.len() as u64 > max {
                    return Err(DocumentError::TooLarge {
                        size: out.len() as u64,
                        max,
                    });
                }
            }
            Ok(None) => return Ok(out),
            Err(e) => {
                return Err(DocumentError::unreadable_part(e));
            }
        }
    }
}

async fn run_blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, DocumentError> + Send + 'static,
) -> Result<T, DocumentError> {
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Err(DocumentError::Io(e.to_string())))
}

impl ServerImpl {
    pub(crate) async fn create_document_impl(
        &self,
        query_params: &models::CreateDocumentQueryParams,
        mut body: Multipart,
    ) -> Result<apis::document::CreateDocumentResponse, ()> {
        use apis::document::CreateDocumentResponse as Resp;
        let store = store();
        if let Err(e) = store.check_store_id(query_params.store_id.as_deref()) {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(bad_request(&e)));
        }
        let max = store.config.max_size_bytes;
        let mut file: Option<(Vec<u8>, Option<String>, Option<String>)> = None;
        let mut metadata = nanobpmn_document_store::MetadataIn::default();
        loop {
            match body.next_field().await {
                Ok(Some(mut field)) => {
                    let name = field.name().unwrap_or_default().to_string();
                    match name.as_str() {
                        "file" => {
                            if file.is_some() {
                                return Ok(Resp::Status400_TheProvidedDataIsNotValid(bad_request(
                                    &DocumentError::multiple_file_parts(),
                                )));
                            }
                            let content_type = field.content_type().map(str::to_string);
                            let file_name = field.file_name().map(str::to_string);
                            match read_part(&mut field, max).await {
                                Ok(bytes) => file = Some((bytes, content_type, file_name)),
                                Err(e) => {
                                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                                        bad_request(&e),
                                    ));
                                }
                            }
                        }
                        "metadata" => {
                            let parsed = match read_part(&mut field, MULTIPART_OVERHEAD_BYTES)
                                .await
                                .and_then(|b| parse_metadata(&b))
                            {
                                Ok(m) => m,
                                Err(e) => {
                                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                                        bad_request(&e),
                                    ));
                                }
                            };
                            metadata = parsed;
                        }
                        // Unknown parts are ignored, as Spring's binder does.
                        _ => {}
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(bad_request(
                        &DocumentError::malformed_multipart(e),
                    )));
                }
            }
        }
        let Some((content, content_type, file_name)) = file else {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(bad_request(
                &DocumentError::no_file_part(),
            )));
        };
        let doc = match new_document(
            query_params.document_id.clone(),
            content,
            content_type,
            file_name,
            metadata,
        ) {
            Ok(d) => d,
            Err(e) => return Ok(Resp::Status400_TheProvidedDataIsNotValid(bad_request(&e))),
        };
        match run_blocking(move || store.create(doc, Utc::now())).await {
            Ok((id, meta)) => Ok(Resp::Status201_TheDocumentWasUploadedSuccessfully(
                reference(store.store_id(), id, meta),
            )),
            Err(e) => Ok(Resp::Status400_TheProvidedDataIsNotValid(bad_request(&e))),
        }
    }

    pub(crate) async fn create_documents_impl(
        &self,
        query_params: &models::CreateDocumentsQueryParams,
        mut body: Multipart,
    ) -> Result<apis::document::CreateDocumentsResponse, ()> {
        use apis::document::CreateDocumentsResponse as Resp;
        let bad = |e: DocumentError| Ok(Resp::Status400_TheProvidedDataIsNotValid(bad_request(&e)));
        let store = store();
        if let Err(e) = store.check_store_id(query_params.store_id.as_deref()) {
            return bad(e);
        }
        let max = store.config.max_size_bytes;
        // Parts may arrive in any order (`metadataList` after the files), so
        // the whole request is read before any document is stored.
        let mut files: Vec<BatchFile> = Vec::new();
        let mut metadata_list: Option<Vec<serde_json::Value>> = None;
        loop {
            match body.next_field().await {
                Ok(Some(mut field)) => match field.name() {
                    Some("files") => {
                        if files.len() as u64 >= MAX_BATCH_DOCUMENTS {
                            return bad(DocumentError::too_many_batch_documents());
                        }
                        let content_type = field.content_type().map(str::to_string);
                        let file_name = field.file_name().map(str::to_string);
                        // Deprecated per-part metadata (prefer `metadataList`).
                        let header_meta = field
                            .headers()
                            .get(BATCH_METADATA_HEADER)
                            .map(|v| v.as_bytes().to_vec());
                        let content = match read_part(&mut field, max).await {
                            Ok(c) => Ok(c),
                            // One oversized file fails alone (207), the rest go on.
                            Err(e @ DocumentError::TooLarge { .. }) => {
                                // Drain the rest of the part so the next one parses.
                                while let Ok(Some(_)) = field.chunk().await {}
                                Err(e)
                            }
                            Err(e) => return bad(e),
                        };
                        files.push(BatchFile {
                            content,
                            content_type,
                            file_name,
                            header_meta,
                        });
                    }
                    Some("metadataList") => {
                        let parsed = read_part(&mut field, MULTIPART_OVERHEAD_BYTES)
                            .await
                            .and_then(|b| parse_metadata_list(&b));
                        match parsed {
                            Ok(list) => metadata_list = Some(list),
                            Err(e) => return bad(e),
                        }
                    }
                    _ => {}
                },
                Ok(None) => break,
                Err(e) => {
                    return bad(DocumentError::malformed_multipart(e));
                }
            }
        }
        let names = match batch_names(&files, metadata_list.as_deref()) {
            Ok(n) => n,
            Err(e) => return bad(e),
        };
        let mut list = metadata_list.map(Vec::into_iter);
        let mut created = Vec::new();
        let mut failed = Vec::new();
        for (file, display_name) in files.into_iter().zip(names) {
            let listed = list.as_mut().and_then(Iterator::next);
            let outcome = async {
                let doc = batch_document(file, listed)?;
                run_blocking(move || store.create(doc, Utc::now())).await
            }
            .await;
            match outcome {
                Ok((id, meta)) => created.push(reference(store.store_id(), id, meta)),
                // The rest would be refused too.
                Err(e @ DocumentError::Paused) if created.is_empty() => return bad(e),
                Err(e) => {
                    let p = bad_request(&e);
                    failed.push(batch_failure(display_name, p.status, p.title, p.detail));
                }
            }
        }
        let partial = !failed.is_empty();
        let batch = models::DocumentCreationBatchResponse::new(failed, created);
        Ok(if partial {
            Resp::Status207_SomeDocumentsWereUploadedSuccessfully(batch)
        } else {
            Resp::Status201_AllDocumentsWereUploadedSuccessfully(batch)
        })
    }

    pub(crate) async fn get_document_impl(
        &self,
        path_params: &models::GetDocumentPathParams,
        query_params: &models::GetDocumentQueryParams,
    ) -> Result<apis::document::GetDocumentResponse, ()> {
        use apis::document::GetDocumentResponse as Resp;
        let store = store();
        let id = path_params.document_id.clone();
        let hash = query_params.content_hash.clone();
        let result = match store.check_store_id(query_params.store_id.as_deref()) {
            Err(e) => Err(e),
            Ok(()) => run_blocking(move || store.get(&id, hash.as_deref(), Utc::now())).await,
        };
        Ok(match result {
            Ok((_, content)) => {
                Resp::Status200_TheDocumentWasDownloadedSuccessfully(types::ByteArray(content))
            }
            Err(DocumentError::Io(e)) => {
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                    "Internal Server Error",
                    500,
                    DocumentError::Io(e).detail(),
                ))
            }
            Err(e) => Resp::Status404_TheDocumentWithTheGivenIDWasNotFound(rejection(
                ProblemKind::NotFound,
                e.detail(),
            )),
        })
    }

    pub(crate) async fn delete_document_impl(
        &self,
        path_params: &models::DeleteDocumentPathParams,
        query_params: &models::DeleteDocumentQueryParams,
    ) -> Result<apis::document::DeleteDocumentResponse, ()> {
        use apis::document::DeleteDocumentResponse as Resp;
        let store = store();
        let id = path_params.document_id.clone();
        let result = match store.check_store_id(query_params.store_id.as_deref()) {
            Err(e) => Err(e),
            Ok(()) => run_blocking(move || store.delete(&id, Utc::now())).await,
        };
        Ok(match result {
            Ok(()) => Resp::Status204_TheDocumentWasDeletedSuccessfully,
            // `body_limit_layer` answers the status the problem names.
            Err(e) if e.server_failure().is_some() => {
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(bad_request(&e))
            }
            Err(e) => Resp::Status404_TheDocumentWithTheGivenIDWasNotFound(rejection(
                ProblemKind::NotFound,
                e.detail(),
            )),
        })
    }

    pub(crate) async fn create_document_link_impl(
        &self,
        host: &headers::Host,
        path_params: &models::CreateDocumentLinkPathParams,
        query_params: &models::CreateDocumentLinkQueryParams,
        body: &models::DocumentLinkRequest,
    ) -> Result<apis::document::CreateDocumentLinkResponse, ()> {
        use apis::document::CreateDocumentLinkResponse as Resp;
        let store = store();
        if let Err(e) = store.check_store_id(query_params.store_id.as_deref()) {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(bad_request(&e)));
        }
        let id = path_params.document_id.clone();
        let hash = query_params.content_hash.clone();
        let ttl = body.time_to_live;
        match run_blocking(move || store.create_link(&id, hash.as_deref(), ttl, Utc::now())).await {
            Ok((token, expires_at)) => Ok(Resp::Status201_TheDocumentLinkWasCreatedSuccessfully(
                models::DocumentLink::new(link_url(&host.to_string(), &token), expires_at),
            )),
            Err(e) => Ok(Resp::Status400_TheProvidedDataIsNotValid(bad_request(&e))),
        }
    }
}

#[cfg(test)]
#[path = "documents_tests.rs"]
mod tests;
