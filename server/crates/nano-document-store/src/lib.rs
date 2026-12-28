//! The Camunda `/v2/documents` core shared by the gateway server and the
//! in-browser engine-wasm `handle()` driver (#2905, #3200).
//!
//! Everything a documents request DECIDES lives here, once: document-id and
//! metadata validation, the request-to-[`NewDocument`] mapping (single and
//! batch uploads), the pre-store checks ([`prepare`]), the `in-memory`
//! backend ([`MemoryDocuments`]), signed link tokens, and the generated
//! `DocumentReference` answered for a stored document. Each transport keeps
//! only what is genuinely transport-specific: the server its axum multipart
//! streaming, `local` filesystem backend and process-global store; the wasm
//! driver its per-engine store. So the two documents surfaces cannot drift
//! (`server/conformance/rest-parity.json` runs every documents fixture against
//! both).
//!
//! The crate reads no clock and draws no randomness: callers pass `now` and
//! supply generated ids and link secrets, so it builds for `wasm32` and the
//! in-browser engine stays deterministic.

use std::collections::HashMap;

use base64::Engine as _;
/// Re-exported so callers build the `now` they pass with the same `chrono`.
pub use chrono;
use chrono::{DateTime, Utc};
use nanobpm_gateway_rest::{models, types};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The path prefix of signed document links (gate-exempt on the server).
pub const LINK_PREFIX: &str = "/document-links/";
/// Store id of the in-memory backend (Camunda's default store id).
pub const IN_MEMORY_STORE_ID: &str = "in-memory";
/// Camunda's `camunda.document-type` discriminator on a document reference.
pub const CAMUNDA_DOCUMENT_TYPE: &str = "camunda";
/// Default maximum size of one document (10 MiB).
pub const DEFAULT_MAX_SIZE_BYTES: u64 = 10 * 1024 * 1024;
/// Default link lifetime when the request omits `timeToLive` (1 hour, as Camunda).
pub const DEFAULT_LINK_TTL_MS: i64 = 3_600_000;
/// Largest accepted `metadata` / `metadataList` part (1 MiB).
pub const METADATA_PART_MAX_BYTES: u64 = 1024 * 1024;
/// Most documents a single batch request may carry.
pub const MAX_BATCH_DOCUMENTS: u64 = 16;
/// Room a multipart upload body gets beyond its documents' bytes (part
/// headers, boundaries and the metadata parts); it also caps each metadata
/// part.
pub const MULTIPART_OVERHEAD_BYTES: u64 = METADATA_PART_MAX_BYTES;

/// The whole-request body limit of an upload, derived from the per-document
/// limit: one document for `POST /documents`, [`MAX_BATCH_DOCUMENTS`] for the
/// batch. Every transport enforces this one bound before buffering a body.
pub fn upload_body_limit(max_size_bytes: u64, batch: bool) -> u64 {
    let docs = if batch {
        max_size_bytes.saturating_mul(MAX_BATCH_DOCUMENTS)
    } else {
        max_size_bytes
    };
    docs.saturating_add(MULTIPART_OVERHEAD_BYTES)
}
/// Per-part header carrying a batch file's metadata (Camunda's wire contract).
pub const BATCH_METADATA_HEADER: &str = "X-Document-Metadata";
/// Content type stored when neither the metadata nor the part names one.
pub const DEFAULT_CONTENT_TYPE: &str = "application/octet-stream";
/// Longest accepted document id. The server's `local` store names files
/// `<id>.json` / `<id>.bin`, so this keeps every file name within the common
/// 255-byte filesystem limit.
pub const MAX_DOCUMENT_ID_LEN: usize = 250;
/// Ids that name a fixed segment of the documents API (`/documents/batch`), so
/// a document stored under one could be shadowed by, or shadow, that route.
/// Compared case-insensitively: they are refused at upload and never resolve.
pub const RESERVED_DOCUMENT_IDS: &[&str] = &["batch"];

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Why a documents operation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DocumentError {
    InvalidInput(String),
    AlreadyExists(String),
    NotFound(String),
    HashMismatch(String),
    TooLarge {
        size: u64,
        max: u64,
    },
    StoreNotFound(String),
    Io(String),
    /// The store takes no changes for now: its node hands over to another one.
    Paused,
}

impl DocumentError {
    /// The HTTP status and title when the server, not the request, is at fault.
    pub fn server_failure(&self) -> Option<(u16, &'static str)> {
        match self {
            Self::Io(_) => Some((500, "Internal Server Error")),
            Self::Paused => Some((503, "Service Unavailable")),
            _ => None,
        }
    }

    /// The problem detail both transports answer for this failure.
    pub fn detail(&self) -> String {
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
            Self::Paused => {
                "The document store takes no changes while this node hands over; retry.".to_string()
            }
        }
    }

    /// A second `file` part on a single-document upload.
    pub fn multiple_file_parts() -> Self {
        Self::InvalidInput(
            "Exactly one `file` part is allowed; use /v2/documents/batch for several documents."
                .to_string(),
        )
    }

    /// A single-document upload without a `file` part.
    pub fn no_file_part() -> Self {
        Self::InvalidInput("The multipart request has no `file` part.".to_string())
    }

    /// A batch upload without a `files` part.
    pub fn no_files_part() -> Self {
        Self::InvalidInput("The multipart request has no `files` part.".to_string())
    }

    /// A batch carrying more than [`MAX_BATCH_DOCUMENTS`] files.
    pub fn too_many_batch_documents() -> Self {
        Self::InvalidInput(format!(
            "A batch may carry at most {MAX_BATCH_DOCUMENTS} documents."
        ))
    }

    /// A multipart body the parser rejected.
    pub fn malformed_multipart(e: impl std::fmt::Display) -> Self {
        Self::InvalidInput(format!("Malformed multipart request: {e}."))
    }

    /// A multipart part whose content could not be read.
    pub fn unreadable_part(e: impl std::fmt::Display) -> Self {
        Self::InvalidInput(format!("Could not read the multipart request: {e}."))
    }

    /// A batch `metadataList` part that is not a JSON array.
    pub fn bad_metadata_list(e: impl std::fmt::Display) -> Self {
        Self::InvalidInput(format!(
            "metadataList is not a JSON array of document metadata: {e}."
        ))
    }
}

// ---------------------------------------------------------------------------
// Documents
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
    /// Whether the document has expired at `now` (and so is invisible).
    pub fn expired(&self, now: DateTime<Utc>) -> bool {
        self.expires_at.is_some_and(|at| at <= now)
    }

    /// The existence-independent lookup checks: an expired document is not
    /// found, and a supplied (non-empty) hash must match.
    pub fn check(
        &self,
        id: &str,
        expected_hash: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<(), DocumentError> {
        if self.expired(now) {
            return Err(DocumentError::NotFound(id.to_string()));
        }
        if let Some(h) = expected_hash.filter(|h| !h.is_empty())
            && !h.eq_ignore_ascii_case(&self.content_hash)
        {
            return Err(DocumentError::HashMismatch(id.to_string()));
        }
        Ok(())
    }
}

/// Content hash: lowercase hex SHA-256 of the content.
pub fn content_hash(content: &[u8]) -> String {
    use std::fmt::Write as _;
    let digest = Sha256::digest(content);
    let mut s = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// A document id must be a safe single path segment (it names a file in the
/// server's `local` store and appears in URLs), and not a reserved route name.
pub fn validate_document_id(id: &str) -> Result<(), DocumentError> {
    if RESERVED_DOCUMENT_IDS
        .iter()
        .any(|r| r.eq_ignore_ascii_case(id))
    {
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

/// Whether `v` is a valid HTTP header value (visible ASCII, space or tab):
/// `http::HeaderValue::from_str`'s rule. Stored content types are served back
/// as a header, so one that is not could never be downloaded.
pub fn is_header_value(v: &str) -> bool {
    v.bytes().all(|b| b == b'\t' || (0x20..0x7f).contains(&b))
}

/// Input for [`prepare`].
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

/// A validated document, ready for a backend to store.
#[derive(Debug, Clone)]
pub struct Prepared {
    pub id: String,
    pub meta: StoredMetadata,
    pub content: Vec<u8>,
}

/// Every backend-independent check of a create: size limit, future expiry,
/// document id (or a fresh one from `new_id`), content type; and the stored
/// metadata, content hash included.
pub fn prepare(
    doc: NewDocument,
    max_size_bytes: u64,
    now: DateTime<Utc>,
    new_id: impl FnOnce() -> String,
) -> Result<Prepared, DocumentError> {
    let size = doc.content.len() as u64;
    if size > max_size_bytes {
        return Err(DocumentError::TooLarge {
            size,
            max: max_size_bytes,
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
        None => new_id(),
    };
    let content_type = doc
        .content_type
        .filter(|c| !c.is_empty())
        .unwrap_or_else(|| DEFAULT_CONTENT_TYPE.to_string());
    if !is_header_value(&content_type) {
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
    Ok(Prepared {
        id,
        meta,
        content: doc.content,
    })
}

/// The `in-memory` backend: documents keyed by id, with their content.
#[derive(Debug, Default)]
pub struct MemoryDocuments {
    docs: HashMap<String, (StoredMetadata, Vec<u8>)>,
}

impl MemoryDocuments {
    /// Stores a prepared document; a live document with the same id is a
    /// conflict (an expired one is replaced).
    pub fn insert(
        &mut self,
        doc: Prepared,
        now: DateTime<Utc>,
    ) -> Result<(String, StoredMetadata), DocumentError> {
        if self.docs.get(&doc.id).is_some_and(|(m, _)| !m.expired(now)) {
            return Err(DocumentError::AlreadyExists(doc.id));
        }
        self.docs
            .insert(doc.id.clone(), (doc.meta.clone(), doc.content));
        Ok((doc.id, doc.meta))
    }

    /// The document's metadata, and its content when `with_content`. An
    /// invalid id, absent or expired document is not found; a supplied hash
    /// must match.
    pub fn lookup(
        &self,
        id: &str,
        expected_hash: Option<&str>,
        now: DateTime<Utc>,
        with_content: bool,
    ) -> Result<(StoredMetadata, Option<Vec<u8>>), DocumentError> {
        if validate_document_id(id).is_err() {
            return Err(DocumentError::NotFound(id.to_string()));
        }
        let Some((m, c)) = self.docs.get(id) else {
            return Err(DocumentError::NotFound(id.to_string()));
        };
        m.check(id, expected_hash, now)?;
        Ok((m.clone(), with_content.then(|| c.clone())))
    }

    /// Deletes a document; an absent (or already expired) one is not found.
    pub fn delete(&mut self, id: &str, now: DateTime<Utc>) -> Result<(), DocumentError> {
        if validate_document_id(id).is_err() {
            return Err(DocumentError::NotFound(id.to_string()));
        }
        match self.docs.remove(id) {
            Some((m, _)) if !m.expired(now) => Ok(()),
            _ => Err(DocumentError::NotFound(id.to_string())),
        }
    }

    /// How many documents are held, expired ones included.
    pub fn len(&self) -> usize {
        self.docs.len()
    }

    /// Whether no document is held.
    pub fn is_empty(&self) -> bool {
        self.docs.is_empty()
    }

    /// Whether a live (unexpired) document holds `id`.
    pub fn is_live(&self, id: &str, now: DateTime<Utc>) -> bool {
        self.docs.get(id).is_some_and(|(m, _)| !m.expired(now))
    }

    /// Removes every expired document; returns how many were removed.
    pub fn sweep(&mut self, now: DateTime<Utc>) -> usize {
        let before = self.docs.len();
        self.docs.retain(|_, (m, _)| !m.expired(now));
        before - self.docs.len()
    }
}

// ---------------------------------------------------------------------------
// Request metadata
// ---------------------------------------------------------------------------

/// `metadata` as sent by clients (`DocumentMetadata`). Parsed leniently so
/// unknown fields from newer clients do not fail an upload.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetadataIn {
    content_type: Option<String>,
    file_name: Option<String>,
    expires_at: Option<DateTime<Utc>>,
    size: Option<i64>,
    process_definition_id: Option<String>,
    process_instance_key: Option<serde_json::Value>,
    custom_properties: Option<serde_json::Map<String, serde_json::Value>>,
}

/// Parses a `metadata` part; a blank one is no metadata.
pub fn parse_metadata(bytes: &[u8]) -> Result<MetadataIn, DocumentError> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(MetadataIn::default());
    }
    serde_json::from_slice(bytes).map_err(|e| {
        DocumentError::InvalidInput(format!("The document metadata is not valid JSON: {e}."))
    })
}

/// Parses a batch `metadataList` part.
pub fn parse_metadata_list(bytes: &[u8]) -> Result<Vec<serde_json::Value>, DocumentError> {
    serde_json::from_slice(bytes).map_err(DocumentError::bad_metadata_list)
}

/// Maps an upload (its part's content type / file name plus the parsed
/// metadata, which takes precedence) to a [`NewDocument`], validating the
/// metadata's declared size and process references.
pub fn new_document(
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
        && !is_long_key(k)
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

/// Longest `LongKey` (spec/keys.yaml `maxLength`).
pub const MAX_LONG_KEY_LEN: usize = 25;

/// `LongKey` (spec/keys.yaml): `^-?[0-9]+$`, at most [`MAX_LONG_KEY_LEN`]
/// characters, and within the signed 64-bit (Java `long`) range. Parsing as
/// `i64` alone also admits `+5` and arbitrarily many leading zeros, which the
/// schema rejects.
pub fn is_long_key(k: &str) -> bool {
    let digits = k.strip_prefix('-').unwrap_or(k);
    k.len() <= MAX_LONG_KEY_LEN
        && !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && k.parse::<i64>().is_ok()
}

/// `ProcessDefinitionId` (spec/identifiers.yaml): `^[\p{L}_][\p{L}\p{N}_\-\.]*$`.
fn is_process_definition_id(id: &str) -> bool {
    let mut chars = id.chars();
    chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
        && chars.all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

// ---------------------------------------------------------------------------
// Batch uploads
// ---------------------------------------------------------------------------

/// One `files` part of a batch upload, read but not yet stored. `content` is
/// an error when the part alone failed (e.g. too large): it fails alone (207).
#[derive(Debug)]
pub struct BatchFile {
    pub content: Result<Vec<u8>, DocumentError>,
    pub content_type: Option<String>,
    pub file_name: Option<String>,
    /// The deprecated per-part [`BATCH_METADATA_HEADER`] value.
    pub header_meta: Option<Vec<u8>>,
}

/// The display name of every batch file, validated before anything is
/// stored: the batch must not be empty, a `metadataList` must align with the
/// files by index, and every file must be named (the name identifies a failed
/// file in a 207). The metadata's `fileName` takes precedence, as on success.
pub fn batch_names(
    files: &[BatchFile],
    metadata_list: Option<&[serde_json::Value]>,
) -> Result<Vec<String>, DocumentError> {
    if files.is_empty() {
        return Err(DocumentError::no_files_part());
    }
    if let Some(list) = metadata_list
        && list.len() != files.len()
    {
        return Err(DocumentError::InvalidInput(format!(
            "metadataList has {} entries but the request carries {} files; \
             they must align by index.",
            list.len(),
            files.len()
        )));
    }
    let mut names = Vec::with_capacity(files.len());
    for (i, file) in files.iter().enumerate() {
        let listed = metadata_list.and_then(|l| l.get(i));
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
                return Err(DocumentError::InvalidInput(format!(
                    "File {i} of the batch has no name: give it a Content-Disposition \
                     filename or a metadata fileName."
                )));
            }
        }
    }
    Ok(names)
}

/// The [`NewDocument`] for one batch file: its `metadataList` entry, else its
/// per-part header metadata, else none.
pub fn batch_document(
    file: BatchFile,
    listed: Option<serde_json::Value>,
) -> Result<NewDocument, DocumentError> {
    let meta = match (listed, file.header_meta) {
        (Some(v), _) => serde_json::from_value::<MetadataIn>(v).map_err(|e| {
            DocumentError::InvalidInput(format!(
                "A metadataList entry is not valid document metadata: {e}."
            ))
        })?,
        (None, Some(b)) => parse_metadata(&b)?,
        (None, None) => MetadataIn::default(),
    };
    new_document(None, file.content?, file.content_type, file.file_name, meta)
}

/// One batch file's failure entry, from the problem the transport answers.
pub fn batch_failure(
    file_name: String,
    status: u16,
    title: String,
    detail: String,
) -> models::DocumentCreationFailureDetail {
    models::DocumentCreationFailureDetail::new(file_name, i32::from(status), title, detail)
}

// ---------------------------------------------------------------------------
// Responses
// ---------------------------------------------------------------------------

/// The `DocumentReference` answered for a stored document.
pub fn reference(store_id: &str, id: String, meta: StoredMetadata) -> models::DocumentReference {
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

/// The `Content-Disposition` header of a download: the stored file name with
/// quotes, backslashes and control characters replaced.
pub fn content_disposition(file_name: &str) -> String {
    let safe: String = file_name
        .chars()
        .map(|c| {
            if c == '"' || c == '\\' || c.is_control() {
                '_'
            } else {
                c
            }
        })
        .collect();
    format!("attachment; filename=\"{safe}\"")
}

// ---------------------------------------------------------------------------
// Links
// ---------------------------------------------------------------------------

/// The signed claims of a link token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkClaims {
    /// Store id.
    pub s: String,
    /// Document id.
    pub d: String,
    /// Content hash at link time (a replaced document invalidates the link).
    pub h: String,
    /// Expiry, epoch milliseconds.
    pub e: i64,
}

/// The expiry of a new link to a document: `now + ttl` (default
/// [`DEFAULT_LINK_TTL_MS`]), never past the document's own expiry. A
/// non-positive ttl is rejected.
pub fn link_expiry(
    ttl_ms: Option<i64>,
    document_expiry: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, DocumentError> {
    let ttl = ttl_ms.unwrap_or(DEFAULT_LINK_TTL_MS);
    if ttl <= 0 {
        return Err(DocumentError::InvalidInput(format!(
            "The link timeToLive must be a positive number of milliseconds, got {ttl}."
        )));
    }
    let expires = now
        .checked_add_signed(chrono::TimeDelta::milliseconds(ttl))
        .unwrap_or(DateTime::<Utc>::MAX_UTC);
    Ok(document_expiry.map_or(expires, |d| expires.min(d)))
}

/// Signs `claims` into a link token (`<payload>.<hmac>`, URL-safe base64).
pub fn sign_link(secret: &[u8], claims: &LinkClaims) -> Result<String, DocumentError> {
    let payload = serde_json::to_vec(claims).map_err(|e| DocumentError::Io(e.to_string()))?;
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    Ok(format!(
        "{}.{}",
        b64.encode(&payload),
        b64.encode(hmac_sha256(secret, &payload))
    ))
}

/// Verifies a link token's signature, store and expiry, returning its
/// claims; `None` for any invalid, foreign or expired token.
pub fn verify_link(
    secret: &[u8],
    token: &str,
    store_id: &str,
    now: DateTime<Utc>,
) -> Option<LinkClaims> {
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let (p, s) = token.split_once('.')?;
    let payload = b64.decode(p).ok()?;
    let sig = b64.decode(s).ok()?;
    if !nanobpmn_secret_eq::secret_eq(&sig, &hmac_sha256(secret, &payload)) {
        return None;
    }
    let claims: LinkClaims = serde_json::from_slice(&payload).ok()?;
    (claims.s == store_id && claims.e > now.timestamp_millis()).then_some(claims)
}

/// The detail of a link that does not resolve (invalid, expired or gone).
pub const INVALID_LINK_DETAIL: &str = "The document link is invalid or has expired.";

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

/// The link URL for `token`: an operator-configured base URL wins (TLS
/// terminated at a proxy); otherwise the request host and listener scheme.
pub fn link_url_for(base: Option<&str>, host: &str, public_tls: bool, token: &str) -> String {
    match base {
        Some(base) => format!("{base}{LINK_PREFIX}{token}"),
        None => format!(
            "{}://{host}{LINK_PREFIX}{token}",
            link_scheme(host, public_tls)
        ),
    }
}

/// The scheme a link on `host` is advertised with. Every loopback listener
/// serves `http`, so a client that addressed a loopback host always gets
/// `http`; only remote hosts get `https` when public TLS is on.
pub fn link_scheme(host: &str, public_tls: bool) -> &'static str {
    if public_tls && !is_loopback_host(host) {
        "https"
    } else {
        "http"
    }
}

/// Whether a `Host` header value (`name[:port]`, `[v6]:port`) names loopback.
pub fn is_loopback_host(host: &str) -> bool {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> DateTime<Utc> {
        DateTime::from_timestamp_millis(1_000_000).unwrap()
    }

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    #[test]
    fn hmac_matches_rfc4231_test_case_2() {
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex(&mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // A key longer than the block is hashed first (RFC 4231 test case 6).
        let mac = hmac_sha256(
            &[0xaa; 131],
            b"Test Using Larger Than Block-Size Key - Hash Key First",
        );
        assert_eq!(
            hex(&mac),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }

    #[test]
    fn header_value_rule_matches_http() {
        assert!(is_header_value("text/plain; charset=utf-8"));
        assert!(is_header_value("a\tb"));
        assert!(!is_header_value("a\nb"));
        assert!(!is_header_value("caf\u{e9}"));
        assert!(!is_header_value("\u{7f}"));
    }

    #[test]
    fn memory_store_round_trips_and_rejects_duplicates() {
        let mut m = MemoryDocuments::default();
        let doc = |id: &str| NewDocument {
            document_id: Some(id.to_string()),
            content: b"hello".to_vec(),
            ..NewDocument::default()
        };
        let p = prepare(doc("a"), 10, now(), || unreachable!()).unwrap();
        let (_, meta) = m.insert(p, now()).unwrap();
        assert_eq!(meta.content_hash, content_hash(b"hello"));
        let p = prepare(doc("a"), 10, now(), || unreachable!()).unwrap();
        assert_eq!(
            m.insert(p, now()),
            Err(DocumentError::AlreadyExists("a".into()))
        );
        assert!(matches!(
            m.lookup("a", Some("dead"), now(), false),
            Err(DocumentError::HashMismatch(_))
        ));
        assert_eq!(
            m.lookup("a", None, now(), true).unwrap().1.unwrap(),
            b"hello"
        );
        m.delete("a", now()).unwrap();
        assert!(matches!(
            m.delete("a", now()),
            Err(DocumentError::NotFound(_))
        ));
        assert!(matches!(
            prepare(doc("batch"), 10, now(), String::new),
            Err(DocumentError::InvalidInput(_))
        ));
        assert!(matches!(
            prepare(doc("big"), 2, now(), String::new),
            Err(DocumentError::TooLarge { size: 5, max: 2 })
        ));
    }

    #[test]
    fn link_tokens_verify_only_untampered_and_unexpired() {
        let claims = LinkClaims {
            s: IN_MEMORY_STORE_ID.into(),
            d: "a".into(),
            h: "h".into(),
            e: now().timestamp_millis() + 1,
        };
        let token = sign_link(b"k", &claims).unwrap();
        assert_eq!(
            verify_link(b"k", &token, IN_MEMORY_STORE_ID, now()),
            Some(claims)
        );
        assert_eq!(
            verify_link(b"other", &token, IN_MEMORY_STORE_ID, now()),
            None
        );
        assert_eq!(verify_link(b"k", &token, "local", now()), None);
        let later = now() + chrono::TimeDelta::milliseconds(1);
        assert_eq!(verify_link(b"k", &token, IN_MEMORY_STORE_ID, later), None);
    }
}
