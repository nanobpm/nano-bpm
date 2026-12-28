//! The Camunda `/v2/documents` API in the `handle()` driver (#3200).
//!
//! Every decision (id and metadata validation, the request-to-document
//! mapping, the `in-memory` backend, link signing and the response shape) is
//! `nanobpmn_document_store`, the crate the native gateway serves the same
//! API through. This module only adapts the driver's transport: the
//! multipart body is parsed with `multer` (the parser axum's `Multipart`
//! wraps), and the store lives on the [`TestEngine`], one per session.
//!
//! `handle()` carries bodies as strings, so an uploaded document is always
//! valid UTF-8 and downloads round-trip losslessly.

use std::collections::BTreeMap;

use nanobpmn_document_store::{self as docs, chrono, BatchFile, DocumentError, IN_MEMORY_STORE_ID};
use nanobpmn_engine_core::ProblemKind;
use nanobpmn_request_diagnostics::sanitize_detail;
use nanobpmn_search::models;

use super::{header, poll_ready, required_body, Problem, Reply, INVALID_BOUNDARY_REJECTION};
use crate::TestEngine;

/// The documents operations `handle()` serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DocumentOp {
    Create,
    CreateBatch,
    Get,
    Delete,
    CreateLink,
}

/// The key the in-browser engine signs document links with. Links only
/// resolve through the same in-process `handle()` (no network boundary, and
/// the store itself is in the caller's own memory), so the key guards
/// against tampered tokens, not against an outside attacker; the native
/// gateway keeps its configured or random secret.
const LINK_KEY: &[u8] = b"nanobpm-engine-wasm-document-links";

/// The problem for an endpoint that only knows 400 (create/link): the same
/// mapping as the native gateway's.
fn bad_request(e: &DocumentError) -> Problem {
    match e.server_failure() {
        Some((status, title)) => Problem {
            status,
            title: title.to_string(),
            detail: e.detail(),
            untagged_mismatch: false,
        },
        None => Problem::of(ProblemKind::InvalidArgument, e.detail()),
    }
}

/// The problem for a lookup endpoint (get/delete): 404 unless the store failed.
fn not_found(e: &DocumentError) -> Problem {
    match e.server_failure() {
        Some(_) => bad_request(e),
        None => Problem::of(ProblemKind::NotFound, e.detail()),
    }
}

/// One multipart part: its content within the part's bound, or the bound it
/// broke (an ignored part keeps no content).
struct Part {
    name: String,
    content_type: Option<String>,
    file_name: Option<String>,
    metadata_header: Option<Vec<u8>>,
    data: Result<Vec<u8>, DocumentError>,
}

/// One upload operation's multipart form, fed part by part in body order as
/// the native handlers stream them: each check fires at the same point in
/// the stream, so a bad early part is reported before a later malformed one.
trait Form {
    /// The most a part named `name` may hold, for THIS operation: `None` for
    /// a part the operation ignores (drained, never buffered).
    fn bound(&self, name: &str) -> Option<u64>;
    /// Checks made before a part's content is read (native order).
    fn begin(&self, _name: &str) -> Result<(), DocumentError> {
        Ok(())
    }
    /// Consume one fully read part.
    fn accept(&mut self, part: Part) -> Result<(), DocumentError>;
}

/// `POST /documents`: exactly one `file` part plus optional `metadata`.
#[derive(Default)]
struct CreateForm {
    file: Option<(Vec<u8>, Option<String>, Option<String>)>,
    metadata: docs::MetadataIn,
}

impl Form for CreateForm {
    fn bound(&self, name: &str) -> Option<u64> {
        match name {
            "file" => Some(docs::DEFAULT_MAX_SIZE_BYTES),
            "metadata" => Some(docs::MULTIPART_OVERHEAD_BYTES),
            _ => None,
        }
    }

    fn begin(&self, name: &str) -> Result<(), DocumentError> {
        if name == "file" && self.file.is_some() {
            return Err(DocumentError::multiple_file_parts());
        }
        Ok(())
    }

    fn accept(&mut self, part: Part) -> Result<(), DocumentError> {
        match part.name.as_str() {
            "file" => self.file = Some((part.data?, part.content_type, part.file_name)),
            "metadata" => self.metadata = docs::parse_metadata(&part.data?)?,
            // Unknown parts are ignored, as Spring's binder does.
            _ => {}
        }
        Ok(())
    }
}

impl CreateForm {
    fn finish(self, document_id: Option<String>) -> Result<docs::NewDocument, DocumentError> {
        let (content, content_type, file_name) =
            self.file.ok_or_else(DocumentError::no_file_part)?;
        docs::new_document(document_id, content, content_type, file_name, self.metadata)
    }
}

/// `POST /documents/batch`: `files` parts plus an optional `metadataList`.
#[derive(Default)]
struct BatchForm {
    files: Vec<BatchFile>,
    metadata_list: Option<Vec<serde_json::Value>>,
}

impl Form for BatchForm {
    fn bound(&self, name: &str) -> Option<u64> {
        match name {
            "files" => Some(docs::DEFAULT_MAX_SIZE_BYTES),
            "metadataList" => Some(docs::MULTIPART_OVERHEAD_BYTES),
            _ => None,
        }
    }

    fn begin(&self, name: &str) -> Result<(), DocumentError> {
        if name == "files" && self.files.len() as u64 >= docs::MAX_BATCH_DOCUMENTS {
            return Err(DocumentError::too_many_batch_documents());
        }
        Ok(())
    }

    fn accept(&mut self, part: Part) -> Result<(), DocumentError> {
        match part.name.as_str() {
            "files" => self.files.push(BatchFile {
                // One oversized file fails alone (207), the rest go on.
                content: part.data,
                content_type: part.content_type,
                file_name: part.file_name,
                header_meta: part.metadata_header,
            }),
            "metadataList" => {
                self.metadata_list = Some(part.data.and_then(|b| docs::parse_metadata_list(&b))?);
            }
            _ => {}
        }
        Ok(())
    }
}

/// Parse a `multipart/form-data` body with `multer`, as the native
/// `Multipart` extractor does (a missing boundary is axum's rejection), into
/// `form`. The whole body is held to the upload's limit before it is copied;
/// each part is read chunk by chunk within the operation's bound for it, as
/// the native `read_part` does (an oversized part keeps only its error), and
/// handed to `form` before the next part is parsed.
fn read_form<F: Form>(
    headers: &BTreeMap<String, String>,
    raw: &str,
    batch: bool,
    form: &mut F,
) -> Result<(), Problem> {
    let boundary = header(headers, "content-type")
        .and_then(|ct| multer::parse_boundary(ct).ok())
        .ok_or_else(|| {
            Problem::decode(
                INVALID_BOUNDARY_REJECTION,
                sanitize_detail(INVALID_BOUNDARY_REJECTION),
            )
        })?;
    let limit = docs::upload_body_limit(docs::DEFAULT_MAX_SIZE_BYTES, batch);
    if raw.len() as u64 > limit {
        return Err(bad_request(&DocumentError::malformed_multipart(
            "length limit exceeded",
        )));
    }
    let body = bytes::Bytes::copy_from_slice(raw.as_bytes());
    let stream =
        futures_util::stream::once(std::future::ready(Ok::<_, std::convert::Infallible>(body)));
    let mut multipart = multer::Multipart::new(stream, boundary);
    let malformed = |e: multer::Error| bad_request(&DocumentError::malformed_multipart(e));
    let unreadable = |e: multer::Error| bad_request(&DocumentError::unreadable_part(e));
    while let Some(mut field) = poll_ready(multipart.next_field())?.map_err(malformed)? {
        let name = field.name().unwrap_or_default().to_string();
        form.begin(&name).map_err(|e| bad_request(&e))?;
        let content_type = field.content_type().map(ToString::to_string);
        let file_name = field.file_name().map(str::to_string);
        let metadata_header = field
            .headers()
            .get(docs::BATCH_METADATA_HEADER)
            .map(|v| v.as_bytes().to_vec());
        let bound = form.bound(&name);
        let mut data: Result<Vec<u8>, DocumentError> = Ok(Vec::new());
        while let Some(chunk) = poll_ready(field.chunk())?.map_err(unreadable)? {
            let (Some(max), Ok(buf)) = (bound, data.as_mut()) else {
                continue;
            };
            buf.extend_from_slice(&chunk);
            let size = buf.len() as u64;
            if size > max {
                data = Err(DocumentError::TooLarge { size, max });
            }
        }
        form.accept(Part {
            name,
            content_type,
            file_name,
            metadata_header,
            data,
        })
        .map_err(|e| bad_request(&e))?;
    }
    Ok(())
}

fn json_reply<T: serde::Serialize>(status: u16, value: &T) -> Result<Reply, Problem> {
    serde_json::to_string(value)
        .map(|body| Reply::json(status, body))
        .map_err(|e| Problem::internal(format!("serialize error: {e}")))
}

impl TestEngine {
    /// The engine's virtual clock as the store's `now`.
    fn document_now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp_millis(i64::try_from(self.now).unwrap_or(i64::MAX))
            .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC)
    }

    /// Drop every expired document's payload. Run whenever the virtual clock
    /// moves and before each upload (the native gateway's background
    /// sweeper), so expired content never outlives its expiry until `reset`.
    pub(crate) fn sweep_documents(&mut self) -> usize {
        let now = self.document_now();
        self.documents.sweep(now)
    }

    /// Store a document, generating an id when the request names none.
    fn store_document(
        &mut self,
        doc: docs::NewDocument,
    ) -> Result<(String, docs::StoredMetadata), DocumentError> {
        let now = self.document_now();
        self.sweep_documents();
        let (seq, store) = (&mut self.document_seq, &self.documents);
        let prepared = docs::prepare(doc, docs::DEFAULT_MAX_SIZE_BYTES, now, || loop {
            // Skip ids a caller supplied explicitly: a generated id never
            // conflicts (the live set is finite, so this ends).
            *seq = seq.saturating_add(1);
            let id = format!("document-{seq}");
            if !store.is_live(&id, now) {
                break id;
            }
        })?;
        self.documents.insert(prepared, now)
    }

    /// Dispatch a documents operation.
    pub(super) fn document_op(
        &mut self,
        op: DocumentOp,
        params: &[String],
        query: &BTreeMap<String, String>,
        headers: &BTreeMap<String, String>,
        raw: &str,
    ) -> Result<Reply, Problem> {
        let id = params.first().map(String::as_str).unwrap_or_default();
        let store_id = query.get("storeId").map(String::as_str);
        let check_store = || match store_id {
            Some(s) if !s.is_empty() && s != IN_MEMORY_STORE_ID => {
                Err(DocumentError::StoreNotFound(s.to_string()))
            }
            _ => Ok(()),
        };
        let hash = query.get("contentHash").map(String::as_str);
        match op {
            DocumentOp::Create => {
                check_store().map_err(|e| bad_request(&e))?;
                let mut form = CreateForm::default();
                read_form(headers, raw, false, &mut form)?;
                let doc = form
                    .finish(query.get("documentId").cloned())
                    .map_err(|e| bad_request(&e))?;
                let (id, meta) = self.store_document(doc).map_err(|e| bad_request(&e))?;
                json_reply(201, &docs::reference(IN_MEMORY_STORE_ID, id, meta))
            }
            DocumentOp::CreateBatch => {
                check_store().map_err(|e| bad_request(&e))?;
                let mut form = BatchForm::default();
                read_form(headers, raw, true, &mut form)?;
                self.create_batch(form)
            }
            DocumentOp::Get => {
                let now = self.document_now();
                let (meta, content) = check_store()
                    .and_then(|()| self.documents.lookup(id, hash, now, true))
                    .map_err(|e| not_found(&e))?;
                let body = String::from_utf8(content.unwrap_or_default())
                    .map_err(|_| Problem::internal("the document content is not UTF-8 text"))?;
                Ok(Reply {
                    status: 200,
                    content_disposition: Some(docs::content_disposition(&meta.file_name)),
                    content_type: Some("application/octet-stream".to_string()),
                    body,
                })
            }
            DocumentOp::Delete => {
                let now = self.document_now();
                check_store()
                    .and_then(|()| self.documents.delete(id, now))
                    .map_err(|e| not_found(&e))?;
                Ok(Reply {
                    status: 204,
                    content_disposition: None,
                    content_type: None,
                    body: String::new(),
                })
            }
            DocumentOp::CreateLink => {
                // The JSON body is decoded before the store is checked, as
                // the native route extracts it before its handler runs
                // (#3433): a malformed body wins over an unknown store.
                let req = required_body::<models::DocumentLinkRequest>(raw)?;
                check_store().map_err(|e| bad_request(&e))?;
                let now = self.document_now();
                let ttl = req.time_to_live;
                let link = docs::link_expiry(ttl, None, now)
                    .and_then(|_| self.documents.lookup(id, hash, now, false))
                    .and_then(|(meta, _)| {
                        let expires = docs::link_expiry(ttl, meta.expires_at, now)?;
                        let token = docs::sign_link(
                            LINK_KEY,
                            &docs::LinkClaims {
                                s: IN_MEMORY_STORE_ID.to_string(),
                                d: id.to_string(),
                                h: meta.content_hash,
                                e: expires.timestamp_millis(),
                            },
                        )?;
                        Ok((token, expires))
                    })
                    .map_err(|e| bad_request(&e))?;
                let host = header(headers, "host").unwrap_or("localhost");
                let url = docs::link_url_for(None, host, false, &link.0);
                json_reply(201, &models::DocumentLink::new(url, link.1))
            }
        }
    }

    /// `POST /documents/batch`: every file is validated and named before any
    /// is stored; one failing file fails alone (207).
    fn create_batch(&mut self, form: BatchForm) -> Result<Reply, Problem> {
        let bad = |e: DocumentError| bad_request(&e);
        let BatchForm {
            files,
            metadata_list,
        } = form;
        let names = docs::batch_names(&files, metadata_list.as_deref()).map_err(bad)?;
        let mut list = metadata_list.map(Vec::into_iter);
        let mut created = Vec::new();
        let mut failed = Vec::new();
        for (file, name) in files.into_iter().zip(names) {
            let listed = list.as_mut().and_then(Iterator::next);
            match docs::batch_document(file, listed).and_then(|d| self.store_document(d)) {
                Ok((id, meta)) => created.push(docs::reference(IN_MEMORY_STORE_ID, id, meta)),
                Err(e) => {
                    let p = bad_request(&e);
                    failed.push(docs::batch_failure(name, p.status, p.title, p.detail));
                }
            }
        }
        let status = if failed.is_empty() { 201 } else { 207 };
        json_reply(
            status,
            &models::DocumentCreationBatchResponse::new(failed, created),
        )
    }

    /// `GET /document-links/{token}`: a signed link, as the native gateway
    /// serves it (the document's bytes, or a plain-text 404).
    pub(super) fn document_link(&self, token: &str) -> Reply {
        let now = self.document_now();
        let resolved = docs::verify_link(LINK_KEY, token, IN_MEMORY_STORE_ID, now)
            .ok_or_else(|| DocumentError::NotFound("<link>".to_string()))
            .and_then(|c| self.documents.lookup(&c.d, Some(&c.h), now, true));
        match resolved.map(|(meta, c)| (meta, String::from_utf8(c.unwrap_or_default()))) {
            Ok((meta, Ok(body))) => Reply {
                status: 200,
                content_disposition: Some(docs::content_disposition(&meta.file_name)),
                content_type: Some(meta.content_type),
                body,
            },
            _ => Reply {
                status: 404,
                content_disposition: None,
                content_type: None,
                body: docs::INVALID_LINK_DETAIL.to_string(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BatchForm, CreateForm, Form};

    /// #3358 review: each operation bounds only the parts it reads; another
    /// operation's part names are drained, never buffered.
    #[test]
    fn parts_are_bounded_per_operation() {
        let (create, batch) = (CreateForm::default(), BatchForm::default());
        for name in ["file", "metadata"] {
            assert!(create.bound(name).is_some(), "{name}");
            assert_eq!(batch.bound(name), None, "{name}");
        }
        for name in ["files", "metadataList"] {
            assert!(batch.bound(name).is_some(), "{name}");
            assert_eq!(create.bound(name), None, "{name}");
        }
        for form in [create.bound("junk"), batch.bound("junk")] {
            assert_eq!(form, None);
        }
    }
}
