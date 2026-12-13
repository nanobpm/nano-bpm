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

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use axum::body::Body;
use axum::extract::Multipart;
use axum::http::{Response, StatusCode, header};
use base64::Engine as _;
use chrono::{DateTime, Utc};
use nanobpm_gateway_rest::{apis, models, types};
use nanobpmn_engine_core::ProblemKind;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{ServerImpl, problem, rejection};

/// The path prefix of signed document links (gate-exempt, see module docs).
pub const LINK_PREFIX: &str = "/document-links/";
/// Store id of the in-memory backend (Camunda's default store id).
pub const IN_MEMORY_STORE_ID: &str = "in-memory";
/// Store id of the local-filesystem backend.
pub const LOCAL_STORE_ID: &str = "local";
/// Camunda's `camunda.document-type` discriminator on a document reference.
pub const CAMUNDA_DOCUMENT_TYPE: &str = "camunda";
/// Default maximum size of one document (10 MiB).
pub const DEFAULT_MAX_SIZE_BYTES: u64 = 10 * 1024 * 1024;
/// Default link lifetime when the request omits `timeToLive` (1 hour, as Camunda).
pub const DEFAULT_LINK_TTL_MS: i64 = 3_600_000;
/// Headroom over the per-document limit for multipart framing and metadata.
const MULTIPART_OVERHEAD_BYTES: u64 = 1024 * 1024;
/// Most documents a single batch request may carry (bounds its body limit).
pub const MAX_BATCH_DOCUMENTS: u64 = 16;
/// Per-part header carrying a batch file's metadata (Camunda's wire contract).
const BATCH_METADATA_HEADER: &str = "X-Document-Metadata";
const DEFAULT_CONTENT_TYPE: &str = "application/octet-stream";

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

/// A document's metadata as stored (and answered as `DocumentMetadataResponse`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredMetadata {
    pub content_type: String,
    pub file_name: String,
    pub expires_at: Option<DateTime<Utc>>,
    pub size: i64,
    pub process_definition_id: Option<String>,
    pub process_instance_key: Option<String>,
    pub custom_properties: serde_json::Map<String, serde_json::Value>,
    pub content_hash: String,
}

impl StoredMetadata {
    fn expired(&self, now: DateTime<Utc>) -> bool {
        self.expires_at.is_some_and(|at| at <= now)
    }
}

/// Why a store operation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DocumentError {
    InvalidInput(String),
    AlreadyExists(String),
    NotFound(String),
    HashMismatch(String),
    TooLarge { size: u64, max: u64 },
    StoreNotFound(String),
    Io(String),
}

impl DocumentError {
    fn detail(&self) -> String {
        match self {
            Self::InvalidInput(d) => d.clone(),
            Self::AlreadyExists(id) => format!("Document with id '{id}' already exists."),
            Self::NotFound(id) => format!("Document with id '{id}' not found."),
            Self::HashMismatch(id) => {
                format!("The content hash of document '{id}' does not match the provided hash.")
            }
            Self::TooLarge { size, max } => format!(
                "The document is {size} bytes, larger than the maximum document size of {max} bytes."
            ),
            Self::StoreNotFound(s) => format!("Document store with id '{s}' does not exist."),
            Self::Io(e) => format!("The document store failed: {e}."),
        }
    }

    /// The problem for an endpoint that only knows 400 (create/link).
    fn bad_request(&self) -> models::ProblemDetail {
        match self {
            Self::Io(_) => problem("Internal Server Error", 500, self.detail()),
            _ => rejection(ProblemKind::InvalidArgument, self.detail()),
        }
    }
}

/// The document store: one backend plus the limits that govern it.
pub struct DocumentStore {
    config: DocumentConfig,
    memory: Mutex<HashMap<String, (StoredMetadata, Vec<u8>)>>,
}

/// Name of the `local` store's lock file. It starts with `.`, which no
/// document id may, so it can never collide with a document's files.
const LOCAL_LOCK_FILE: &str = ".store.lock";

/// Longest accepted document id. The `local` store names files `<id>.json` /
/// `<id>.bin` (temporary files use an id-independent name), so this keeps every
/// file name within the common 255-byte filesystem limit.
pub const MAX_DOCUMENT_ID_LEN: usize = 250;

/// Content hash: lowercase hex SHA-256 of the content.
pub fn content_hash(content: &[u8]) -> String {
    hex_lower(&Sha256::digest(content))
}

fn hex_lower(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// A document id must be a safe single path segment (it names a file in the
/// `local` store and appears in URLs).
fn validate_document_id(id: &str) -> Result<(), DocumentError> {
    if is_reserved_document_id(id) {
        return Err(DocumentError::InvalidInput(format!(
            "Document id '{id}' is reserved: it names a documents API route."
        )));
    }
    let ok = !id.is_empty()
        && id.len() <= MAX_DOCUMENT_ID_LEN
        && !id.starts_with('.')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if ok {
        Ok(())
    } else {
        Err(DocumentError::InvalidInput(format!(
            "Document id '{id}' is invalid: use 1-{MAX_DOCUMENT_ID_LEN} characters of \
             [A-Za-z0-9._-], not starting with '.'."
        )))
    }
}

/// Ids that name a fixed segment of the documents API (`/documents/batch`), so
/// a document stored under one could be shadowed by, or shadow, that route.
/// Compared case-insensitively: they are refused at upload and never resolve.
pub const RESERVED_DOCUMENT_IDS: &[&str] = &["batch"];

fn is_reserved_document_id(id: &str) -> bool {
    RESERVED_DOCUMENT_IDS
        .iter()
        .any(|r| r.eq_ignore_ascii_case(id))
}

/// Input for [`DocumentStore::create`].
#[derive(Debug, Default, Clone)]
pub struct NewDocument {
    pub document_id: Option<String>,
    pub content: Vec<u8>,
    pub content_type: Option<String>,
    pub file_name: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub process_definition_id: Option<String>,
    pub process_instance_key: Option<String>,
    pub custom_properties: serde_json::Map<String, serde_json::Value>,
}

impl DocumentStore {
    pub fn new(config: DocumentConfig) -> Result<Self, String> {
        if let Backend::Local(dir) = &config.backend {
            std::fs::create_dir_all(dir).map_err(|e| {
                format!(
                    "cannot create document store directory {}: {e}",
                    dir.display()
                )
            })?;
        }
        Ok(Self {
            config,
            memory: Mutex::new(HashMap::new()),
        })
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

    fn paths(dir: &Path, id: &str) -> (PathBuf, PathBuf) {
        (
            dir.join(format!("{id}.bin")),
            dir.join(format!("{id}.json")),
        )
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
        let size = doc.content.len() as u64;
        if size > self.config.max_size_bytes {
            return Err(DocumentError::TooLarge {
                size,
                max: self.config.max_size_bytes,
            });
        }
        if let Some(at) = doc.expires_at
            && at <= now
        {
            return Err(DocumentError::InvalidInput(
                "The document expiration date must be in the future.".to_string(),
            ));
        }
        let id = match doc.document_id {
            Some(id) => {
                validate_document_id(&id)?;
                id
            }
            None => uuid::Uuid::new_v4().to_string(),
        };
        let content_type = doc
            .content_type
            .filter(|c| !c.is_empty())
            .unwrap_or_else(|| DEFAULT_CONTENT_TYPE.to_string());
        // Stored content types are served back as a header: reject one that
        // is not a valid header value / media type, or the document could
        // never be downloaded.
        if axum::http::HeaderValue::from_str(&content_type).is_err() {
            return Err(DocumentError::InvalidInput(format!(
                "The content type '{}' is not a valid header value.",
                content_type.escape_debug()
            )));
        }
        let meta = StoredMetadata {
            content_type,
            file_name: doc.file_name.unwrap_or_else(|| id.clone()),
            expires_at: doc.expires_at,
            size: i64::try_from(size).unwrap_or(i64::MAX),
            process_definition_id: doc.process_definition_id,
            process_instance_key: doc.process_instance_key,
            custom_properties: doc.custom_properties,
            content_hash: content_hash(&doc.content),
        };
        match &self.config.backend {
            Backend::InMemory => {
                let mut map = self.memory.lock().unwrap_or_else(|e| e.into_inner());
                if map.get(&id).is_some_and(|(m, _)| !m.expired(now)) {
                    return Err(DocumentError::AlreadyExists(id));
                }
                map.insert(id.clone(), (meta.clone(), doc.content));
            }
            Backend::Local(dir) => {
                let _lock = Self::lock_local(dir, true)?;
                let (bin, json) = Self::paths(dir, &id);
                match self.read_local_meta(&json) {
                    Ok(Some(existing)) if !existing.expired(now) => {
                        return Err(DocumentError::AlreadyExists(id));
                    }
                    Err(e) => return Err(e),
                    _ => {}
                }
                // Content first, metadata last: a document is visible only once
                // its metadata exists, so a torn write never serves partial data.
                let encoded = serde_json::to_vec(&meta).map_err(Self::io)?;
                publish_local(&bin, &json, &doc.content, &encoded, write_atomic)
                    .map_err(Self::io)?;
            }
        }
        Ok((id, meta))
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
        let check = |meta: &StoredMetadata| -> Result<(), DocumentError> {
            if meta.expired(now) {
                return Err(not_found());
            }
            if let Some(h) = expected_hash.filter(|h| !h.is_empty())
                && !h.eq_ignore_ascii_case(&meta.content_hash)
            {
                return Err(DocumentError::HashMismatch(id.to_string()));
            }
            Ok(())
        };
        match &self.config.backend {
            Backend::InMemory => {
                let map = self.memory.lock().unwrap_or_else(|e| e.into_inner());
                let Some((m, c)) = map.get(id) else {
                    return Err(not_found());
                };
                check(m)?;
                Ok((m.clone(), with_content.then(|| c.clone())))
            }
            Backend::Local(dir) => {
                let _lock = Self::lock_local(dir, false)?;
                let (bin, json) = Self::paths(dir, id);
                let Some(meta) = self.read_local_meta(&json)? else {
                    return Err(not_found());
                };
                check(&meta)?;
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
            Backend::InMemory => {
                let mut map = self.memory.lock().unwrap_or_else(|e| e.into_inner());
                match map.remove(id) {
                    Some((m, _)) if !m.expired(now) => Ok(()),
                    _ => Err(DocumentError::NotFound(id.to_string())),
                }
            }
            Backend::Local(dir) => {
                let _lock = Self::lock_local(dir, true)?;
                let (bin, json) = Self::paths(dir, id);
                let meta = self.read_local_meta(&json)?;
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
                match meta {
                    Some(m) if !m.expired(now) => Ok(()),
                    _ => Err(DocumentError::NotFound(id.to_string())),
                }
            }
        }
    }

    /// Removes every expired document; returns how many were removed.
    pub fn sweep(&self, now: DateTime<Utc>) -> usize {
        match &self.config.backend {
            Backend::InMemory => {
                let mut map = self.memory.lock().unwrap_or_else(|e| e.into_inner());
                let before = map.len();
                map.retain(|_, (m, _)| !m.expired(now));
                before - map.len()
            }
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
                    let _lock = match Self::lock_local(dir, true) {
                        Ok(lock) => lock,
                        Err(e) => {
                            tracing::warn!(id, error = %e.detail(), "document store: sweep could not lock the store; retrying next sweep");
                            continue;
                        }
                    };
                    let (bin, json) = Self::paths(dir, id);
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
                        if let Err(e) = remove_if_present(&json) {
                            tracing::warn!(id, error = %e, "document store: could not remove expired metadata; retrying next sweep");
                            continue;
                        }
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
                }
                removed
            }
        }
    }

    // -- links ---------------------------------------------------------------

    fn sign(&self, payload: &[u8]) -> Vec<u8> {
        hmac_sha256(&self.config.link_secret, payload).to_vec()
    }

    /// Creates the signed link token for a document (after checking it exists
    /// and matches `expected_hash`). Returns the token and its expiry.
    pub fn create_link(
        &self,
        id: &str,
        expected_hash: Option<&str>,
        ttl_ms: Option<i64>,
        now: DateTime<Utc>,
    ) -> Result<(String, DateTime<Utc>), DocumentError> {
        let ttl = ttl_ms.unwrap_or(DEFAULT_LINK_TTL_MS);
        if ttl <= 0 {
            return Err(DocumentError::InvalidInput(format!(
                "The link timeToLive must be a positive number of milliseconds, got {ttl}."
            )));
        }
        let meta = self.metadata(id, expected_hash, now)?;
        let mut expires = now
            .checked_add_signed(chrono::TimeDelta::milliseconds(ttl))
            .unwrap_or(DateTime::<Utc>::MAX_UTC);
        // A link never outlives its document.
        if let Some(doc_expiry) = meta.expires_at {
            expires = expires.min(doc_expiry);
        }
        let claims = LinkClaims {
            s: self.store_id().to_string(),
            d: id.to_string(),
            h: meta.content_hash,
            e: expires.timestamp_millis(),
        };
        let payload = serde_json::to_vec(&claims).map_err(Self::io)?;
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let token = format!(
            "{}.{}",
            b64.encode(&payload),
            b64.encode(self.sign(&payload))
        );
        Ok((token, expires))
    }

    /// Resolves a link token to its document, verifying signature and expiry.
    pub fn resolve_link(
        &self,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<(StoredMetadata, Vec<u8>), DocumentError> {
        let invalid = || DocumentError::NotFound("<link>".to_string());
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let (p, s) = token.split_once('.').ok_or_else(invalid)?;
        let payload = b64.decode(p).map_err(|_| invalid())?;
        let sig = b64.decode(s).map_err(|_| invalid())?;
        if !nano_server_net::secret_eq(&sig, &self.sign(&payload)) {
            return Err(invalid());
        }
        let claims: LinkClaims = serde_json::from_slice(&payload).map_err(|_| invalid())?;
        if claims.s != self.store_id() || claims.e <= now.timestamp_millis() {
            return Err(invalid());
        }
        self.get(&claims.d, Some(&claims.h), now)
    }
}

#[derive(Serialize, Deserialize)]
struct LinkClaims {
    /// Store id.
    s: String,
    /// Document id.
    d: String,
    /// Content hash at link time (a replaced document invalidates the link).
    h: String,
    /// Expiry, epoch milliseconds.
    e: i64,
}

const STAGING_PREFIX: &str = ".tmp-";

/// Whether `path` names a staging file written by [`write_atomic`].
fn is_staging_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.starts_with(STAGING_PREFIX))
}

fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    // The temporary name is independent of the target's (and so of the id's
    // length); its leading `.` keeps it out of the id namespace.
    let tmp = path.with_file_name(format!("{STAGING_PREFIX}{}", uuid::Uuid::new_v4()));
    stage_and_publish(&tmp, path, |t| std::fs::write(t, bytes))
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

fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(k.map(|b| b ^ 0x36));
    inner.update(msg);
    let mut outer = Sha256::new();
    outer.update(k.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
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
    STORE.get_or_init(|| DocumentStore {
        config: DocumentConfig::in_memory(),
        memory: Mutex::new(HashMap::new()),
    })
}

/// Installs the store configured by the environment. Called once at boot,
/// before the listener accepts requests; a bad configuration is a boot error.
pub fn install_from_env() -> Result<(), String> {
    let config = DocumentConfig::from_env()?;
    let store = DocumentStore::new(config)?;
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

/// Background sweep removing expired documents, every `interval`.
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
        "/v2/documents" => max.saturating_add(MULTIPART_OVERHEAD_BYTES),
        "/v2/documents/batch" => max
            .saturating_mul(MAX_BATCH_DOCUMENTS)
            .saturating_add(MULTIPART_OVERHEAD_BYTES),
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
    let remap = has_no_5xx_variant(req.method(), req.uri().path());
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

/// Re-statuses a `400` whose problem body says `status: 500` (a store I/O
/// failure on an endpoint whose generated enum only knows 400) to a real 500,
/// so clients classify and retry a server failure correctly.
async fn server_errors_as_5xx(resp: axum::response::Response) -> axum::response::Response {
    if resp.status() != StatusCode::BAD_REQUEST {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, MULTIPART_OVERHEAD_BYTES as usize).await else {
        parts.status = StatusCode::INTERNAL_SERVER_ERROR;
        return Response::from_parts(parts, Body::empty());
    };
    let is_server_error = serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()
        .and_then(|v| v.get("status").and_then(serde_json::Value::as_u64))
        .is_some_and(|s| (500..600).contains(&s));
    if is_server_error {
        parts.status = StatusCode::INTERNAL_SERVER_ERROR;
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
            "The document link is invalid or has expired.".to_string(),
        ),
    }
}

fn content_response(meta: &StoredMetadata, content: Vec<u8>) -> axum::response::Response {
    let file_name: String = meta
        .file_name
        .chars()
        .map(|c| {
            if c == '"' || c == '\\' || c.is_control() {
                '_'
            } else {
                c
            }
        })
        .collect();
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, meta.content_type.as_str())
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{file_name}\""),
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

/// One `files` part of a batch upload, read but not yet stored.
struct BatchFile {
    content: Result<Vec<u8>, DocumentError>,
    content_type: Option<String>,
    file_name: Option<String>,
    header_meta: Option<Vec<u8>>,
}

/// `metadata` as sent by clients (`DocumentMetadata`). Parsed leniently from the
/// JSON part so unknown fields from newer clients do not fail an upload.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MetadataIn {
    content_type: Option<String>,
    file_name: Option<String>,
    expires_at: Option<DateTime<Utc>>,
    #[allow(
        dead_code,
        reason = "accepted for parity; the stored size is the real one"
    )]
    size: Option<i64>,
    process_definition_id: Option<String>,
    process_instance_key: Option<serde_json::Value>,
    custom_properties: Option<serde_json::Map<String, serde_json::Value>>,
}

fn parse_metadata(bytes: &[u8]) -> Result<MetadataIn, DocumentError> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(MetadataIn::default());
    }
    serde_json::from_slice(bytes).map_err(|e| {
        DocumentError::InvalidInput(format!("The document metadata is not valid JSON: {e}."))
    })
}

fn new_document(
    document_id: Option<String>,
    content: Vec<u8>,
    part_content_type: Option<String>,
    part_file_name: Option<String>,
    meta: MetadataIn,
) -> Result<NewDocument, DocumentError> {
    let process_instance_key = match meta.process_instance_key {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) => Some(s),
        Some(serde_json::Value::Number(n)) => Some(n.to_string()),
        Some(other) => {
            return Err(DocumentError::InvalidInput(format!(
                "processInstanceKey must be a key, got {other}."
            )));
        }
    };
    if let Some(declared) = meta.size
        && u64::try_from(declared).ok() != Some(content.len() as u64)
    {
        return Err(DocumentError::InvalidInput(format!(
            "The declared document size {declared} does not match the uploaded {} bytes.",
            content.len()
        )));
    }
    if let Some(k) = &process_instance_key
        && k.parse::<i64>().is_err()
    {
        return Err(DocumentError::InvalidInput(format!(
            "processInstanceKey '{k}' is not a valid key."
        )));
    }
    if let Some(id) = &meta.process_definition_id
        && !is_process_definition_id(id)
    {
        return Err(DocumentError::InvalidInput(format!(
            "processDefinitionId '{id}' is not a valid process definition id."
        )));
    }
    Ok(NewDocument {
        document_id,
        content,
        content_type: meta.content_type.or(part_content_type),
        file_name: meta.file_name.or(part_file_name),
        expires_at: meta.expires_at,
        process_definition_id: meta.process_definition_id,
        process_instance_key,
        custom_properties: meta.custom_properties.unwrap_or_default(),
    })
}

/// `ProcessDefinitionId` (spec/identifiers.yaml): `^[\p{L}_][\p{L}\p{N}_\-\.]*$`.
fn is_process_definition_id(id: &str) -> bool {
    let mut chars = id.chars();
    chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
        && chars.all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// The `DocumentReference` answered for a stored document.
fn reference(store_id: &str, id: String, meta: StoredMetadata) -> models::DocumentReference {
    let opt = |o: Option<String>| o.map_or(types::Nullable::Null, types::Nullable::Present);
    models::DocumentReference::new(
        CAMUNDA_DOCUMENT_TYPE.to_string(),
        store_id.to_string(),
        id,
        types::Nullable::Present(meta.content_hash),
        models::DocumentMetadataResponse::new(
            meta.content_type,
            meta.file_name,
            meta.expires_at
                .map_or(types::Nullable::Null, types::Nullable::Present),
            meta.size,
            opt(meta.process_definition_id),
            meta.process_instance_key
                .map(models::ProcessInstanceKey)
                .map_or(types::Nullable::Null, types::Nullable::Present),
            meta.custom_properties
                .into_iter()
                .map(|(k, v)| (k, types::Object(v)))
                .collect(),
        ),
    )
}

/// The link URL for `token`, on the host the client addressed.
fn link_url(host: &str, token: &str) -> String {
    let tls = LINK_SCHEME.get().copied() == Some("https");
    link_url_for(store().config.link_base_url.as_deref(), host, tls, token)
}

/// [`link_url`] over explicit inputs: an operator-configured base URL wins
/// (TLS terminated at a proxy); otherwise the request host and listener.
fn link_url_for(base: Option<&str>, host: &str, public_tls: bool, token: &str) -> String {
    match base {
        Some(base) => format!("{base}{LINK_PREFIX}{token}"),
        None => format!(
            "{}://{host}{LINK_PREFIX}{token}",
            link_scheme(host, public_tls)
        ),
    }
}

/// The scheme a link on `host` is advertised with. Every loopback listener
/// (the plaintext loopback companion, and the TLS listener's loopback
/// plaintext path) serves `http`, so a client that addressed a loopback host
/// always gets `http`; only remote hosts get `https` when public TLS is on.
fn link_scheme(host: &str, public_tls: bool) -> &'static str {
    if public_tls && !is_loopback_host(host) {
        "https"
    } else {
        "http"
    }
}

/// Whether a `Host` header value (`name[:port]`, `[v6]:port`) names loopback.
fn is_loopback_host(host: &str) -> bool {
    let name = if let Some(rest) = host.strip_prefix('[') {
        rest.split(']').next().unwrap_or("")
    } else if host.matches(':').count() > 1 {
        host
    } else {
        host.rsplit_once(':').map_or(host, |(h, _)| h)
    };
    let name = name.trim_end_matches('.');
    if name.eq_ignore_ascii_case("localhost") || name.to_ascii_lowercase().ends_with(".localhost") {
        return true;
    }
    name.parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.to_canonical().is_loopback())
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
                return Err(DocumentError::InvalidInput(format!(
                    "Could not read the multipart request: {e}."
                )));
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
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(e.bad_request()));
        }
        let max = store.config.max_size_bytes;
        let mut file: Option<(Vec<u8>, Option<String>, Option<String>)> = None;
        let mut metadata = MetadataIn::default();
        loop {
            match body.next_field().await {
                Ok(Some(mut field)) => {
                    let name = field.name().unwrap_or_default().to_string();
                    match name.as_str() {
                        "file" => {
                            if file.is_some() {
                                return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                                    ProblemKind::InvalidArgument,
                                    "Exactly one `file` part is allowed; use \
                                         /v2/documents/batch for several documents."
                                        .to_string(),
                                )));
                            }
                            let content_type = field.content_type().map(str::to_string);
                            let file_name = field.file_name().map(str::to_string);
                            match read_part(&mut field, max).await {
                                Ok(bytes) => file = Some((bytes, content_type, file_name)),
                                Err(e) => {
                                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                                        e.bad_request(),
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
                                        e.bad_request(),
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
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        format!("Malformed multipart request: {e}."),
                    )));
                }
            }
        }
        let Some((content, content_type, file_name)) = file else {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                "The multipart request has no `file` part.".to_string(),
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
            Err(e) => return Ok(Resp::Status400_TheProvidedDataIsNotValid(e.bad_request())),
        };
        match run_blocking(move || store.create(doc, Utc::now())).await {
            Ok((id, meta)) => Ok(Resp::Status201_TheDocumentWasUploadedSuccessfully(
                reference(store.store_id(), id, meta),
            )),
            Err(e) => Ok(Resp::Status400_TheProvidedDataIsNotValid(e.bad_request())),
        }
    }

    pub(crate) async fn create_documents_impl(
        &self,
        query_params: &models::CreateDocumentsQueryParams,
        mut body: Multipart,
    ) -> Result<apis::document::CreateDocumentsResponse, ()> {
        use apis::document::CreateDocumentsResponse as Resp;
        let bad = |e: DocumentError| Ok(Resp::Status400_TheProvidedDataIsNotValid(e.bad_request()));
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
                            return bad(DocumentError::InvalidInput(format!(
                                "A batch may carry at most {MAX_BATCH_DOCUMENTS} documents."
                            )));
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
                            .and_then(|b| {
                                serde_json::from_slice::<Vec<serde_json::Value>>(&b).map_err(|e| {
                                    DocumentError::InvalidInput(format!(
                                        "metadataList is not a JSON array of document metadata: {e}."
                                    ))
                                })
                            });
                        match parsed {
                            Ok(list) => metadata_list = Some(list),
                            Err(e) => return bad(e),
                        }
                    }
                    _ => {}
                },
                Ok(None) => break,
                Err(e) => {
                    return bad(DocumentError::InvalidInput(format!(
                        "Malformed multipart request: {e}."
                    )));
                }
            }
        }
        if files.is_empty() {
            return bad(DocumentError::InvalidInput(
                "The multipart request has no `files` part.".to_string(),
            ));
        }
        if let Some(list) = &metadata_list
            && list.len() != files.len()
        {
            return bad(DocumentError::InvalidInput(format!(
                "metadataList has {} entries but the request carries {} files; \
                 they must align by index.",
                list.len(),
                files.len()
            )));
        }
        // Every file must be named (spec: the name identifies a failed file
        // in a 207), so an unnamed one rejects the batch before anything is
        // stored. The metadata's fileName takes precedence, as on success.
        let mut names = Vec::with_capacity(files.len());
        for (i, file) in files.iter().enumerate() {
            let listed = metadata_list.as_ref().and_then(|l| l.get(i));
            let name = match listed {
                Some(v) => v
                    .get("fileName")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
                None => file
                    .header_meta
                    .as_deref()
                    .and_then(|b| serde_json::from_slice::<serde_json::Value>(b).ok())
                    .and_then(|v| v.get("fileName")?.as_str().map(str::to_string)),
            }
            .or_else(|| file.file_name.clone())
            .filter(|n| !n.is_empty());
            match name {
                Some(n) => names.push(n),
                None => {
                    return bad(DocumentError::InvalidInput(format!(
                        "File {i} of the batch has no name: give it a Content-Disposition \
                         filename or a metadata fileName."
                    )));
                }
            }
        }
        let mut list = metadata_list.map(Vec::into_iter);
        let mut created = Vec::new();
        let mut failed = Vec::new();
        for (file, display_name) in files.into_iter().zip(names) {
            let listed = list.as_mut().and_then(Iterator::next);
            let outcome = async {
                let meta = match (listed, file.header_meta) {
                    (Some(v), _) => serde_json::from_value::<MetadataIn>(v).map_err(|e| {
                        DocumentError::InvalidInput(format!(
                            "A metadataList entry is not valid document metadata: {e}."
                        ))
                    })?,
                    (None, Some(b)) => parse_metadata(&b)?,
                    (None, None) => MetadataIn::default(),
                };
                let doc =
                    new_document(None, file.content?, file.content_type, file.file_name, meta)?;
                run_blocking(move || store.create(doc, Utc::now())).await
            }
            .await;
            match outcome {
                Ok((id, meta)) => created.push(reference(store.store_id(), id, meta)),
                Err(e) => {
                    let p = e.bad_request();
                    failed.push(models::DocumentCreationFailureDetail::new(
                        display_name,
                        i32::from(p.status),
                        p.title,
                        p.detail,
                    ));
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
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(e.bad_request()));
        }
        let id = path_params.document_id.clone();
        let hash = query_params.content_hash.clone();
        let ttl = body.time_to_live;
        match run_blocking(move || store.create_link(&id, hash.as_deref(), ttl, Utc::now())).await {
            Ok((token, expires_at)) => Ok(Resp::Status201_TheDocumentLinkWasCreatedSuccessfully(
                models::DocumentLink::new(link_url(&host.to_string(), &token), expires_at),
            )),
            Err(e) => Ok(Resp::Status400_TheProvidedDataIsNotValid(e.bad_request())),
        }
    }
}

#[cfg(test)]
#[path = "documents_tests.rs"]
mod tests;
