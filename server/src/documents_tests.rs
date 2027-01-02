//! Tests for the `/v2/documents` API (issue #2905): the store backends, link
//! signing, configuration, and the endpoints end to end through the generated
//! router behind the strict response-contract guard.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine as _;
use chrono::TimeDelta;
use tower::ServiceExt;

use super::*;

fn mem_store() -> DocumentStore {
    DocumentStore::new(DocumentConfig::in_memory())
}

fn local_store(dir: &Path) -> DocumentStore {
    let store = DocumentStore::new(DocumentConfig {
        backend: Backend::Local(dir.to_path_buf()),
        ..DocumentConfig::in_memory()
    });
    store.create_dir().unwrap();
    store
}

fn doc(id: Option<&str>, content: &[u8]) -> NewDocument {
    NewDocument {
        document_id: id.map(str::to_string),
        content: content.to_vec(),
        ..NewDocument::default()
    }
}

/// Every store behaviour, run against both backends so they cannot drift.
fn each_backend(check: impl Fn(&DocumentStore)) {
    check(&mem_store());
    let dir = tempfile::tempdir().unwrap();
    check(&local_store(dir.path()));
}

fn marks(store: &DocumentStore) -> DirectoryMarks {
    store.directory_marks().unwrap().unwrap()
}

/// Each store of one directory finds the mark of the other. That of a copied
/// directory finds the mark of the first one, but is not found there.
#[test]
fn a_copied_directory_is_not_taken_for_a_shared_one() {
    assert!(mem_store().directory_marks().unwrap().is_none());
    let (shared, copy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (first, second) = (local_store(shared.path()), local_store(shared.path()));
    marks(&first);
    let of_second = marks(&second);
    let of_first = marks(&first);
    assert!(of_first.found.contains(&of_second.own));
    assert!(of_second.found.contains(&of_first.own));

    for entry in std::fs::read_dir(shared.path()).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), copy.path().join(entry.file_name())).unwrap();
    }
    let of_other = marks(&local_store(copy.path()));
    assert!(of_other.found.contains(&of_first.own));
    assert!(!marks(&first).found.contains(&of_other.own));
}

#[test]
fn the_mark_of_an_ended_process_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let (ended, live) = (local_store(dir.path()), local_store(dir.path()));
    let old = marks(&ended).own;
    assert!(marks(&live).found.contains(&old));
    let path = dir.path().join(format!("{MARK_PREFIX}{old}"));
    let file = std::fs::File::options().write(true).open(&path).unwrap();
    let long_ago = std::time::SystemTime::now() - MARK_LIFETIME * 2;
    file.set_modified(long_ago).unwrap();
    drop(file);
    assert!(!marks(&live).found.contains(&old));
    assert!(!path.exists());
    // A process that still runs writes its mark again.
    assert!(marks(&ended).found.contains(&old));
}

#[test]
fn create_get_delete_round_trip() {
    each_backend(|s| {
        let now = Utc::now();
        let (id, meta) = s.create(doc(Some("a.txt"), b"hello"), now).unwrap();
        assert_eq!(id, "a.txt");
        assert_eq!(meta.size, 5);
        assert_eq!(meta.content_hash, content_hash(b"hello"));
        assert_eq!(meta.content_type, "application/octet-stream");
        assert_eq!(meta.file_name, "a.txt");
        let (got, content) = s.get("a.txt", None, now).unwrap();
        assert_eq!((got, content), (meta.clone(), b"hello".to_vec()));
        // A matching hash is accepted, a wrong one rejected.
        assert!(s.get("a.txt", Some(&meta.content_hash), now).is_ok());
        assert_eq!(
            s.get("a.txt", Some("00"), now),
            Err(DocumentError::HashMismatch("a.txt".into()))
        );
        s.delete("a.txt", now).unwrap();
        assert_eq!(
            s.get("a.txt", None, now),
            Err(DocumentError::NotFound("a.txt".into()))
        );
        assert_eq!(
            s.delete("a.txt", now),
            Err(DocumentError::NotFound("a.txt".into()))
        );
    });
}

#[test]
fn duplicate_id_is_rejected_and_generated_ids_are_unique() {
    each_backend(|s| {
        let now = Utc::now();
        s.create(doc(Some("dup"), b"1"), now).unwrap();
        assert_eq!(
            s.create(doc(Some("dup"), b"2"), now),
            Err(DocumentError::AlreadyExists("dup".into()))
        );
        assert_eq!(s.get("dup", None, now).unwrap().1, b"1");
        let (a, _) = s.create(doc(None, b"x"), now).unwrap();
        let (b, _) = s.create(doc(None, b"x"), now).unwrap();
        assert_ne!(a, b);
    });
}

#[test]
fn unsafe_document_ids_are_rejected() {
    each_backend(|s| {
        for id in ["", "../etc", "a/b", ".hidden", "a b", &"x".repeat(256)] {
            assert!(
                matches!(
                    s.create(doc(Some(id), b"x"), Utc::now()),
                    Err(DocumentError::InvalidInput(_))
                ),
                "{id:?}"
            );
            assert!(matches!(
                s.get(id, None, Utc::now()),
                Err(DocumentError::NotFound(_))
            ));
        }
    });
}

#[test]
fn reserved_ids_cannot_be_stored_or_resolved() {
    each_backend(|s| {
        for id in ["batch", "BATCH", "Batch"] {
            assert!(
                matches!(
                    s.create(doc(Some(id), b"x"), Utc::now()),
                    Err(DocumentError::InvalidInput(_))
                ),
                "{id:?}"
            );
            assert!(matches!(
                s.get(id, None, Utc::now()),
                Err(DocumentError::NotFound(_))
            ));
            assert!(matches!(
                s.delete(id, Utc::now()),
                Err(DocumentError::NotFound(_))
            ));
        }
    });
    // A reserved-id document planted on disk (e.g. by an older build) is
    // never served, so it cannot shadow the route.
    let dir = tempfile::tempdir().unwrap();
    let s = local_store(dir.path());
    s.create(doc(Some("plant"), b"x"), Utc::now()).unwrap();
    std::fs::rename(dir.path().join("plant.json"), dir.path().join("batch.json")).unwrap();
    std::fs::rename(dir.path().join("plant.bin"), dir.path().join("batch.bin")).unwrap();
    assert!(matches!(
        s.get("batch", None, Utc::now()),
        Err(DocumentError::NotFound(_))
    ));
}

/// Replaces a local document's content with a non-empty directory, so any
/// attempt to read or remove the content fails with an I/O error.
fn break_content(dir: &Path, id: &str) {
    let bin = dir.join(format!("{id}.bin"));
    std::fs::remove_file(&bin).unwrap();
    std::fs::create_dir(&bin).unwrap();
    std::fs::write(bin.join("blocker"), b"x").unwrap();
}

fn unbreak_content(dir: &Path, id: &str) {
    let bin = dir.join(format!("{id}.bin"));
    std::fs::remove_dir_all(&bin).unwrap();
    std::fs::write(&bin, b"orphan").unwrap();
}

#[test]
fn download_validation_runs_before_the_content_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let s = local_store(dir.path());
    let now = Utc::now();
    let later = now + TimeDelta::seconds(10);
    let mut d = doc(Some("exp"), b"x");
    d.expires_at = Some(now + TimeDelta::seconds(5));
    s.create(d, now).unwrap();
    s.create(doc(Some("live"), b"y"), now).unwrap();
    break_content(dir.path(), "exp");
    break_content(dir.path(), "live");
    // Expired: not found, without touching the (unreadable) content.
    assert!(matches!(
        s.get("exp", None, later),
        Err(DocumentError::NotFound(_))
    ));
    // Hash mismatch: rejected without touching the content.
    assert!(matches!(
        s.get("live", Some("deadbeef"), now),
        Err(DocumentError::HashMismatch(_))
    ));
    // Only a valid request reads the content (and so sees the I/O error).
    assert!(matches!(
        s.get("live", None, now),
        Err(DocumentError::Io(_))
    ));
}

#[test]
fn cleanup_failures_do_not_fail_requests_and_are_retried_by_the_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let s = local_store(dir.path());
    let now = Utc::now();
    let later = now + TimeDelta::seconds(10);
    s.create(doc(Some("del"), b"x"), now).unwrap();
    let mut d = doc(Some("exp"), b"y");
    d.expires_at = Some(now + TimeDelta::seconds(5));
    s.create(d, now).unwrap();
    let mut d = doc(Some("expdel"), b"z");
    d.expires_at = Some(now + TimeDelta::seconds(5));
    s.create(d, now).unwrap();
    for id in ["del", "exp", "expdel"] {
        break_content(dir.path(), id);
    }
    // Deleting a live document succeeds although its content removal failed.
    assert_eq!(s.delete("del", now), Ok(()));
    assert!(matches!(
        s.get("del", None, now),
        Err(DocumentError::NotFound(_))
    ));
    // Deleting an expired document is not found, never an I/O error.
    assert!(matches!(
        s.delete("expdel", later),
        Err(DocumentError::NotFound(_))
    ));
    // The sweep logs the failure instead of propagating it; nothing removed.
    assert_eq!(s.sweep(later), 0);
    assert!(!dir.path().join("exp.json").exists());
    // Once the blocker clears, the next sweep removes every orphan.
    for id in ["del", "exp", "expdel"] {
        unbreak_content(dir.path(), id);
    }
    assert_eq!(s.sweep(later), 3);
    for id in ["del", "exp", "expdel"] {
        assert!(!dir.path().join(format!("{id}.bin")).exists(), "{id}");
    }
    assert_eq!(s.sweep(later), 0);
    // The store is still usable: the ids can be reused.
    s.create(doc(Some("del"), b"again"), later).unwrap();
    assert_eq!(s.get("del", None, later).unwrap().1, b"again");
}

#[test]
fn size_limit_is_enforced() {
    let s = DocumentStore::new(DocumentConfig {
        max_size_bytes: 4,
        ..DocumentConfig::in_memory()
    });
    assert!(s.create(doc(None, b"1234"), Utc::now()).is_ok());
    assert_eq!(
        s.create(doc(None, b"12345"), Utc::now()).map(|_| ()),
        Err(DocumentError::TooLarge { size: 5, max: 4 })
    );
}

#[test]
fn expired_documents_are_invisible_and_swept() {
    each_backend(|s| {
        let now = Utc::now();
        let later = now + TimeDelta::seconds(10);
        let mut d = doc(Some("exp"), b"x");
        d.expires_at = Some(now + TimeDelta::seconds(5));
        s.create(d, now).unwrap();
        s.create(doc(Some("keep"), b"y"), now).unwrap();
        assert!(s.get("exp", None, now).is_ok());
        assert!(matches!(
            s.get("exp", None, later),
            Err(DocumentError::NotFound(_))
        ));
        // An expired id may be reused.
        assert_eq!(s.sweep(now), 0);
        assert_eq!(s.sweep(later), 1);
        assert!(s.get("keep", None, later).is_ok());
        // Expiry in the past is refused at upload.
        let mut past = doc(None, b"z");
        past.expires_at = Some(now - TimeDelta::seconds(1));
        assert!(matches!(
            s.create(past, now),
            Err(DocumentError::InvalidInput(_))
        ));
    });
}

#[test]
fn local_store_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let now = Utc::now();
    local_store(dir.path())
        .create(doc(Some("persist"), b"data"), now)
        .unwrap();
    let reopened = local_store(dir.path());
    assert_eq!(reopened.get("persist", None, now).unwrap().1, b"data");
}

#[test]
fn links_resolve_until_expiry_and_cannot_be_forged() {
    each_backend(|s| {
        let now = Utc::now();
        let (id, meta) = s.create(doc(Some("l"), b"linked"), now).unwrap();
        let (token, expires) = s.create_link(&id, None, Some(1_000), now).unwrap();
        assert_eq!(expires, now + TimeDelta::milliseconds(1_000));
        assert_eq!(s.resolve_link(&token, now).unwrap().1, b"linked");
        // Expired.
        assert!(s.resolve_link(&token, expires).is_err());
        // Tampered payload or signature.
        let (p, sig) = token.split_once('.').unwrap();
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let forged = String::from_utf8(b64.decode(p).unwrap())
            .unwrap()
            .replace("\"l\"", "\"m\"");
        assert!(
            s.resolve_link(&format!("{}.{sig}", b64.encode(forged)), now)
                .is_err()
        );
        assert!(s.resolve_link(&format!("{p}.AAAA"), now).is_err());
        assert!(s.resolve_link("garbage", now).is_err());
        // Another store's secret does not verify it.
        assert!(mem_store().resolve_link(&token, now).is_err());
        // Wrong hash, bad TTL, missing document.
        assert!(matches!(
            s.create_link(&id, Some("bad"), None, now),
            Err(DocumentError::HashMismatch(_))
        ));
        assert!(matches!(
            s.create_link(&id, Some(&meta.content_hash), Some(0), now),
            Err(DocumentError::InvalidInput(_))
        ));
        assert!(matches!(
            s.create_link("nope", None, None, now),
            Err(DocumentError::NotFound(_))
        ));
        // A deleted document's link stops working.
        s.delete(&id, now).unwrap();
        assert!(s.resolve_link(&token, now).is_err());
    });
}

#[test]
fn a_link_never_outlives_its_document() {
    let s = mem_store();
    let now = Utc::now();
    let mut d = doc(Some("short"), b"x");
    let doc_expiry = now + TimeDelta::seconds(2);
    d.expires_at = Some(doc_expiry);
    s.create(d, now).unwrap();
    let (_, expires) = s.create_link("short", None, None, now).unwrap();
    assert_eq!(expires, doc_expiry);
}

#[test]
fn config_from_lookup() {
    let cfg = |pairs: &[(&str, &str)]| {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        DocumentConfig::from_lookup(move |k| {
            pairs.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone())
        })
    };
    let d = cfg(&[]).unwrap();
    assert_eq!(d.backend, Backend::InMemory);
    assert_eq!(d.max_size_bytes, DEFAULT_MAX_SIZE_BYTES);
    let l = cfg(&[
        ("NANOBPM_DOCUMENT_STORE", "local"),
        ("NANOBPM_DOCUMENT_STORE_PATH", "/x"),
        ("NANOBPM_DOCUMENT_MAX_SIZE_BYTES", "7"),
        (
            "NANOBPM_DOCUMENT_LINK_SECRET",
            "0123456789abcdef0123456789abcdef",
        ),
    ])
    .unwrap();
    assert_eq!(l.backend, Backend::Local(PathBuf::from("/x")));
    assert_eq!(l.max_size_bytes, 7);
    assert_eq!(l.link_secret, b"0123456789abcdef0123456789abcdef");
    assert_eq!(d.link_base_url, None);
    assert!(cfg(&[("NANOBPM_DOCUMENT_STORE", "local")]).is_err());
    assert!(cfg(&[("NANOBPM_DOCUMENT_STORE", "s3")]).is_err());
    assert!(cfg(&[("NANOBPM_DOCUMENT_MAX_SIZE_BYTES", "0")]).is_err());
    assert!(cfg(&[("NANOBPM_DOCUMENT_MAX_SIZE_BYTES", "big")]).is_err());
}

#[test]
fn upload_body_limit_covers_only_the_upload_routes() {
    use axum::http::Method;
    let max = store().config.max_size_bytes;
    assert!(upload_body_limit(&Method::POST, "/v2/documents").unwrap() as u64 > max);
    assert!(
        upload_body_limit(&Method::POST, "/v2/documents/batch").unwrap() as u64
            > max * MAX_BATCH_DOCUMENTS
    );
    assert_eq!(upload_body_limit(&Method::GET, "/v2/documents"), None);
    assert_eq!(
        upload_body_limit(&Method::POST, "/v2/documents/x/links"),
        None
    );
    assert_eq!(upload_body_limit(&Method::POST, "/v2/deployments"), None);
}

#[test]
fn link_path_is_exempt_from_the_security_gate() {
    let headers = axum::http::HeaderMap::new();
    let exempt = |path| {
        crate::security_gate::remote_auth_exempt(&nano_server_net::security::RequestParts::new(
            &headers, None, path, None,
        ))
    };
    assert!(exempt("/document-links/abc.def"));
    assert!(!exempt("/v2/documents/abc"));
}

// ---------------------------------------------------------------------------
// End to end through the generated router + strict response-contract guard
// ---------------------------------------------------------------------------

fn app() -> axum::Router {
    nanobpm_gateway_rest::server::new::<ServerImpl, ServerImpl, (), crate::RestCaller>(
        ServerImpl::default(),
    )
    .route(
        &format!("{LINK_PREFIX}{{token}}"),
        axum::routing::get(link_handler),
    )
    // Strict by default (NANOBPM_RESPONSE_VALIDATION unset): every answer is
    // validated against the spec schema for its status.
    .layer(axum::middleware::from_fn(crate::response_contract::guard))
    .layer(axum::middleware::from_fn(body_limit_layer))
}

const BOUNDARY: &str = "XyZdocBoundary";

/// One multipart part: `(name, filename, content type, extra headers, bytes)`.
type Part<'a> = (
    &'a str,
    Option<&'a str>,
    Option<&'a str>,
    &'a [(&'a str, &'a str)],
    &'a [u8],
);

/// A multipart body of the given parts.
fn multipart(parts: &[Part<'_>]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, file, ct, headers, bytes) in parts {
        out.extend_from_slice(format!("--{BOUNDARY}\r\n").as_bytes());
        let mut disp = format!("Content-Disposition: form-data; name=\"{name}\"");
        if let Some(f) = file {
            disp.push_str(&format!("; filename=\"{f}\""));
        }
        out.extend_from_slice(format!("{disp}\r\n").as_bytes());
        if let Some(ct) = ct {
            out.extend_from_slice(format!("Content-Type: {ct}\r\n").as_bytes());
        }
        for (k, v) in *headers {
            out.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
        }
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(bytes);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(format!("--{BOUNDARY}--\r\n").as_bytes());
    out
}

async fn send(
    app: &axum::Router,
    method: &str,
    uri: &str,
    content_type: Option<&str>,
    body: Vec<u8>,
) -> (StatusCode, Vec<u8>, Option<String>) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("host", "localhost:8080");
    if let Some(ct) = content_type {
        req = req.header("content-type", ct);
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let ct = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, bytes, ct)
}

fn json(bytes: &[u8]) -> serde_json::Value {
    serde_json::from_slice(bytes).unwrap()
}

fn mp_type() -> String {
    format!("multipart/form-data; boundary={BOUNDARY}")
}

#[tokio::test]
async fn document_lifecycle_over_rest() {
    let app = app();
    let id = format!("e2e-{}", uuid::Uuid::new_v4());
    let metadata = br#"{"contentType":"text/plain","fileName":"hello.txt",
        "processDefinitionId":"proc","processInstanceKey":"2251799813685249",
        "customProperties":{"k":"v"}}"#;
    let body = multipart(&[
        (
            "file",
            Some("ignored.bin"),
            Some("application/x-bin"),
            &[],
            b"hello documents",
        ),
        ("metadata", None, Some("application/json"), &[], metadata),
    ]);
    let (status, bytes, _) = send(
        &app,
        "POST",
        &format!("/v2/documents?documentId={id}"),
        Some(&mp_type()),
        body.clone(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    let r = json(&bytes);
    assert_eq!(r["camunda.document.type"], "camunda");
    assert_eq!(r["storeId"], IN_MEMORY_STORE_ID);
    assert_eq!(r["documentId"], id.as_str());
    let hash = r["contentHash"].as_str().unwrap().to_string();
    assert_eq!(hash, content_hash(b"hello documents"));
    assert_eq!(r["metadata"]["contentType"], "text/plain");
    assert_eq!(r["metadata"]["fileName"], "hello.txt");
    assert_eq!(r["metadata"]["size"], 15);
    assert_eq!(r["metadata"]["processDefinitionId"], "proc");
    assert_eq!(r["metadata"]["processInstanceKey"], "2251799813685249");
    assert_eq!(r["metadata"]["customProperties"]["k"], "v");

    // The same id again is rejected.
    let (status, _, ct) = send(
        &app,
        "POST",
        &format!("/v2/documents?documentId={id}"),
        Some(&mp_type()),
        body,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(ct.as_deref(), Some("application/problem+json"));

    // Download, with and without the hash; a wrong hash or store is 404.
    let (status, bytes, _) = send(&app, "GET", &format!("/v2/documents/{id}"), None, vec![]).await;
    assert_eq!(
        (status, bytes.as_slice()),
        (StatusCode::OK, &b"hello documents"[..])
    );
    let (status, _, _) = send(
        &app,
        "GET",
        &format!("/v2/documents/{id}?contentHash={hash}&storeId=in-memory"),
        None,
        vec![],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    for q in ["contentHash=deadbeef", "storeId=gcp"] {
        let (status, _, _) = send(
            &app,
            "GET",
            &format!("/v2/documents/{id}?{q}"),
            None,
            vec![],
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{q}");
    }

    // Link: a signed URL served without the REST API.
    let (status, bytes, _) = send(
        &app,
        "POST",
        &format!("/v2/documents/{id}/links?contentHash={hash}"),
        Some("application/json"),
        br#"{"timeToLive":60000}"#.to_vec(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    let link = json(&bytes);
    let url = link["url"].as_str().unwrap();
    let path = url.strip_prefix("http://localhost:8080").unwrap();
    assert!(path.starts_with(LINK_PREFIX));
    assert!(link["expiresAt"].is_string());
    let (status, bytes, ct) = send(&app, "GET", path, None, vec![]).await;
    assert_eq!(
        (status, bytes.as_slice()),
        (StatusCode::OK, &b"hello documents"[..])
    );
    assert_eq!(ct.as_deref(), Some("text/plain"));
    let (status, _, _) = send(&app, "GET", &format!("{path}x"), None, vec![]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Delete, then everything is gone.
    let (status, _, _) = send(&app, "DELETE", &format!("/v2/documents/{id}"), None, vec![]).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _, _) = send(&app, "DELETE", &format!("/v2/documents/{id}"), None, vec![]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, _) = send(&app, "GET", &format!("/v2/documents/{id}"), None, vec![]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, _) = send(&app, "GET", path, None, vec![]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn upload_without_metadata_takes_the_part_headers() {
    let app = app();
    let body = multipart(&[("file", Some("pic.png"), Some("image/png"), &[], b"\x89PNG")]);
    let (status, bytes, _) = send(&app, "POST", "/v2/documents", Some(&mp_type()), body).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    let r = json(&bytes);
    assert_eq!(r["metadata"]["contentType"], "image/png");
    assert_eq!(r["metadata"]["fileName"], "pic.png");
    assert!(uuid::Uuid::parse_str(r["documentId"].as_str().unwrap()).is_ok());
}

#[tokio::test]
async fn invalid_uploads_are_400() {
    let app = app();
    let cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "/v2/documents",
            multipart(&[("metadata", None, None, &[], b"{}")]),
        ),
        (
            "/v2/documents",
            multipart(&[
                ("file", Some("a"), None, &[], b"x"),
                ("metadata", None, None, &[], b"{not json"),
            ]),
        ),
        (
            "/v2/documents",
            multipart(&[
                ("file", Some("a"), None, &[], b"x"),
                (
                    "metadata",
                    None,
                    None,
                    &[],
                    br#"{"processInstanceKey":"abc"}"#,
                ),
            ]),
        ),
        (
            "/v2/documents?storeId=aws",
            multipart(&[("file", Some("a"), None, &[], b"x")]),
        ),
        (
            "/v2/documents?documentId=..%2Fescape",
            multipart(&[("file", Some("a"), None, &[], b"x")]),
        ),
        (
            "/v2/documents/batch",
            multipart(&[("other", None, None, &[], b"x")]),
        ),
    ];
    for (uri, body) in cases {
        let (status, bytes, ct) = send(&app, "POST", uri, Some(&mp_type()), body).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{uri}: {}",
            String::from_utf8_lossy(&bytes)
        );
        assert_eq!(ct.as_deref(), Some("application/problem+json"), "{uri}");
    }
    // A link with a non-positive TTL or for a missing document is 400.
    let (status, _, _) = send(
        &app,
        "POST",
        "/v2/documents/missing-doc/links",
        Some("application/json"),
        b"{}".to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn uploads_above_axums_default_body_limit_are_accepted() {
    let app = app();
    let big = vec![7u8; 3 * 1024 * 1024];
    let body = multipart(&[("file", Some("big.bin"), None, &[], &big)]);
    let (status, bytes, _) = send(&app, "POST", "/v2/documents", Some(&mp_type()), body).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(json(&bytes)["metadata"]["size"], big.len());
}

#[tokio::test]
async fn batch_upload_reports_created_and_failed_documents() {
    let app = app();
    let meta = r#"{"fileName":"named.txt","contentType":"text/plain"}"#;
    let body = multipart(&[
        ("files", Some("one.txt"), Some("text/plain"), &[], b"1"),
        (
            "files",
            Some("two.txt"),
            None,
            &[("X-Document-Metadata", meta)],
            b"2",
        ),
    ]);
    let (status, bytes, _) =
        send(&app, "POST", "/v2/documents/batch", Some(&mp_type()), body).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    let r = json(&bytes);
    assert_eq!(r["createdDocuments"].as_array().unwrap().len(), 2);
    assert_eq!(
        r["createdDocuments"][1]["metadata"]["fileName"],
        "named.txt"
    );
    assert_eq!(r["failedDocuments"].as_array().unwrap().len(), 0);

    // One bad metadata header: 207 with a failure entry.
    let body = multipart(&[
        ("files", Some("ok.txt"), None, &[], b"1"),
        (
            "files",
            Some("bad.txt"),
            None,
            &[("X-Document-Metadata", "{nope")],
            b"2",
        ),
    ]);
    let (status, bytes, _) =
        send(&app, "POST", "/v2/documents/batch", Some(&mp_type()), body).await;
    assert_eq!(
        status,
        StatusCode::MULTI_STATUS,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    let r = json(&bytes);
    assert_eq!(r["createdDocuments"].as_array().unwrap().len(), 1);
    assert_eq!(r["failedDocuments"][0]["fileName"], "bad.txt");
    assert_eq!(r["failedDocuments"][0]["status"], 400);
}

#[tokio::test]
async fn batch_metadata_list_aligns_by_index_and_must_match_the_files() {
    let app = app();
    let list = br#"[{"fileName":"first.txt"},{"fileName":"second.txt","contentType":"text/csv"}]"#;
    let body = multipart(&[
        ("files", Some("a"), None, &[], b"1"),
        (
            "files",
            Some("b"),
            None,
            &[("X-Document-Metadata", r#"{"fileName":"hdr"}"#)],
            b"2",
        ),
        // After the files: parts may come in any order.
        ("metadataList", None, Some("application/json"), &[], list),
    ]);
    let (status, bytes, _) =
        send(&app, "POST", "/v2/documents/batch", Some(&mp_type()), body).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    let r = json(&bytes);
    assert_eq!(
        r["createdDocuments"][0]["metadata"]["fileName"],
        "first.txt"
    );
    // metadataList wins over the deprecated per-part header.
    assert_eq!(
        r["createdDocuments"][1]["metadata"]["fileName"],
        "second.txt"
    );
    assert_eq!(
        r["createdDocuments"][1]["metadata"]["contentType"],
        "text/csv"
    );

    let body = multipart(&[
        ("files", Some("a"), None, &[], b"1"),
        ("metadataList", None, None, &[], br#"[{},{}]"#),
    ]);
    let (status, _, _) = send(&app, "POST", "/v2/documents/batch", Some(&mp_type()), body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_declared_size_must_match_the_content() {
    let app = app();
    for (size, expected) in [("3", StatusCode::CREATED), ("4", StatusCode::BAD_REQUEST)] {
        let meta = format!(r#"{{"size":{size}}}"#);
        let body = multipart(&[
            ("file", Some("a"), None, &[], b"abc"),
            ("metadata", None, None, &[], meta.as_bytes()),
        ]);
        let (status, _, _) = send(&app, "POST", "/v2/documents", Some(&mp_type()), body).await;
        assert_eq!(status, expected, "size {size}");
    }
}

#[test]
fn invalid_content_types_are_rejected_at_create() {
    each_backend(|s| {
        let now = Utc::now();
        for bad in ["text/plain\r\nX: y", "a\nb", "a\0b"] {
            let mut d = doc(Some("ct"), b"x");
            d.content_type = Some(bad.to_string());
            assert!(matches!(
                s.create(d, now),
                Err(DocumentError::InvalidInput(_))
            ));
        }
        let mut d = doc(Some("ct"), b"x");
        d.content_type = Some("text/plain; charset=utf-8".into());
        assert!(s.create(d, now).is_ok());
    });
}

#[test]
fn concurrent_creates_of_one_id_admit_exactly_one() {
    each_backend(|s| {
        let now = Utc::now();
        for round in 0..20 {
            let id = format!("race-{round}");
            let winners: usize = std::thread::scope(|sc| {
                let handles: Vec<_> = (0..8u8)
                    .map(|i| {
                        let id = id.clone();
                        sc.spawn(move || usize::from(s.create(doc(Some(&id), &[i]), now).is_ok()))
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).sum()
            });
            assert_eq!(winners, 1, "exactly one create of {id} may succeed");
        }
    });
}

/// Two independent stores over one directory model two gateway nodes sharing
/// it: the duplicate-id check must hold across them, and each winner's
/// metadata must describe its own bytes (never one upload's hash over
/// another's content).
#[test]
fn independent_stores_sharing_a_directory_coordinate() {
    let dir = tempfile::tempdir().unwrap();
    let a = local_store(dir.path());
    let b = local_store(dir.path());
    let now = Utc::now();
    for round in 0..20 {
        let id = format!("shared-{round}");
        let winners: usize = std::thread::scope(|sc| {
            let handles: Vec<_> = (0..8u8)
                .map(|i| {
                    let id = id.clone();
                    let s = if i % 2 == 0 { &a } else { &b };
                    sc.spawn(move || usize::from(s.create(doc(Some(&id), &[i]), now).is_ok()))
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).sum()
        });
        assert_eq!(winners, 1, "exactly one node may create {id}");
        let (meta, content) = b.get(&id, None, now).unwrap();
        assert_eq!(meta.content_hash, content_hash(&content));
    }
}

/// A reader on one node never pairs metadata with another node's
/// replacement content while that node deletes and re-creates the id.
#[test]
fn reads_never_tear_across_a_concurrent_replace() {
    let dir = tempfile::tempdir().unwrap();
    let writer = local_store(dir.path());
    let reader = local_store(dir.path());
    let now = Utc::now();
    writer.create(doc(Some("flip"), b"v0"), now).unwrap();
    std::thread::scope(|sc| {
        sc.spawn(|| {
            for i in 0..200u32 {
                writer.delete("flip", now).unwrap();
                writer
                    .create(doc(Some("flip"), format!("v{i}").as_bytes()), now)
                    .unwrap();
            }
        });
        sc.spawn(|| {
            for _ in 0..400 {
                if let Ok((meta, content)) = reader.get("flip", None, now) {
                    assert_eq!(meta.content_hash, content_hash(&content), "torn read");
                }
            }
        });
    });
}

#[test]
fn the_longest_accepted_id_is_storable_locally() {
    each_backend(|s| {
        let now = Utc::now();
        let longest = "a".repeat(MAX_DOCUMENT_ID_LEN);
        let (id, _) = s.create(doc(Some(&longest), b"x"), now).unwrap();
        assert_eq!(s.get(&id, None, now).unwrap().1, b"x");
        let too_long = "a".repeat(MAX_DOCUMENT_ID_LEN + 1);
        assert!(matches!(
            s.create(doc(Some(&too_long), b"x"), now),
            Err(DocumentError::InvalidInput(_))
        ));
    });
}

#[tokio::test]
async fn batch_failures_report_the_metadata_file_name() {
    let app = app();
    let list = br#"[{"fileName":"listed.txt","size":99}]"#;
    let body = multipart(&[
        ("files", None, None, &[], b"1"),
        ("metadataList", None, None, &[], list),
    ]);
    let (status, bytes, _) =
        send(&app, "POST", "/v2/documents/batch", Some(&mp_type()), body).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    assert_eq!(json(&bytes)["failedDocuments"][0]["fileName"], "listed.txt");

    let body = multipart(&[(
        "files",
        None,
        None,
        &[("X-Document-Metadata", r#"{"fileName":"hdr.txt","size":99}"#)],
        b"1",
    )]);
    let (status, bytes, _) =
        send(&app, "POST", "/v2/documents/batch", Some(&mp_type()), body).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    assert_eq!(json(&bytes)["failedDocuments"][0]["fileName"], "hdr.txt");
}

/// A store I/O failure on an endpoint whose generated enum only has 400 must
/// still reach the client as a 5xx; a genuine 400 stays a 400.
#[tokio::test]
async fn io_failures_on_400_only_endpoints_are_5xx() {
    async fn answer(status: u16) -> axum::response::Response {
        let mut r = axum::response::Response::new(Body::from(
            serde_json::json!({"status": status, "title": "t"}).to_string(),
        ));
        *r.status_mut() = StatusCode::BAD_REQUEST;
        r
    }
    for path in [
        "/v2/documents",
        "/v2/documents/batch",
        "/v2/documents/x/links",
    ] {
        for (inner, expected) in [
            (500, StatusCode::INTERNAL_SERVER_ERROR),
            (400, StatusCode::BAD_REQUEST),
        ] {
            let app = axum::Router::new()
                .route(path, axum::routing::post(move || answer(inner)))
                .layer(axum::middleware::from_fn(body_limit_layer));
            let (status, bytes, _) = send(&app, "POST", path, None, Vec::new()).await;
            assert_eq!(status, expected, "{path} inner {inner}");
            assert_eq!(json(&bytes)["status"], inner);
        }
    }
    assert!(!has_no_5xx_variant(
        &axum::http::Method::GET,
        "/v2/documents/x"
    ));
    assert!(!has_no_5xx_variant(
        &axum::http::Method::POST,
        "/v2/documents/a/b/links"
    ));
}

#[test]
fn a_failed_staging_write_leaves_no_temporary_file() {
    let dir = tempfile::tempdir().unwrap();
    let tmp = dir.path().join(".tmp-x");
    let target = dir.path().join("t.bin");
    let r = stage_and_publish(&tmp, &target, |t| {
        std::fs::write(t, b"partial")?;
        Err(std::io::Error::other("disk full"))
    });
    assert!(r.is_err());
    assert!(!tmp.exists() && !target.exists());
}

#[test]
fn a_failed_metadata_publish_rolls_back_the_content() {
    let dir = tempfile::tempdir().unwrap();
    let (bin, json) = (dir.path().join("d.bin"), dir.path().join("d.json"));
    let r = publish_local(&bin, &json, b"c", b"{}", |p, b| {
        if p == json.as_path() {
            Err(std::io::Error::other("disk full"))
        } else {
            write_atomic(p, b)
        }
    });
    assert!(r.is_err());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn metadata_lookup_applies_the_get_checks() {
    each_backend(|s| {
        let now = Utc::now();
        let (id, meta) = s.create(doc(Some("m"), b"x"), now).unwrap();
        assert_eq!(
            s.metadata(&id, None, now).unwrap().content_hash,
            meta.content_hash
        );
        assert!(matches!(
            s.metadata(&id, Some("00"), now),
            Err(DocumentError::HashMismatch(_))
        ));
        assert!(matches!(
            s.metadata("nope", None, now),
            Err(DocumentError::NotFound(_))
        ));
    });
    // Local: metadata without its content file is not found, as for `get`.
    let dir = tempfile::tempdir().unwrap();
    let s = local_store(dir.path());
    let now = Utc::now();
    s.create(doc(Some("m"), b"x"), now).unwrap();
    std::fs::remove_file(document_files(dir.path(), "m").0).unwrap();
    assert!(matches!(
        s.metadata("m", None, now),
        Err(DocumentError::NotFound(_))
    ));
}

#[tokio::test]
async fn unnamed_batch_files_reject_the_batch() {
    let app = app();
    for body in [
        multipart(&[
            ("files", Some("a.txt"), None, &[], b"1"),
            ("files", None, None, &[], b"2"),
        ]),
        multipart(&[
            ("files", Some("a.txt"), None, &[], b"1"),
            ("metadataList", None, None, &[], br#"[{"fileName":""}]"#),
        ]),
    ] {
        let (status, bytes, _) =
            send(&app, "POST", "/v2/documents/batch", Some(&mp_type()), body).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
    }
}

#[test]
fn link_scheme_is_http_for_loopback_hosts_even_with_public_tls() {
    for host in [
        "127.0.0.1:8080",
        "127.0.0.2",
        "localhost:8080",
        "LOCALHOST",
        "app.localhost:1",
        "[::1]:8080",
        "::1",
        "[::ffff:127.0.0.1]:9",
    ] {
        assert_eq!(super::link_scheme(host, true), "http", "{host}");
    }
}

#[test]
fn link_scheme_is_https_for_remote_hosts_only_with_public_tls() {
    for host in [
        "nano.example.test",
        "nano.example.test:8443",
        "203.0.113.7:1",
        "[2001:db8::1]:1",
    ] {
        assert_eq!(super::link_scheme(host, true), "https", "{host}");
        assert_eq!(super::link_scheme(host, false), "http", "{host}");
    }
}

#[test]
fn short_link_secrets_are_rejected() {
    let cfg = |v: &str| {
        let v = v.to_string();
        DocumentConfig::from_lookup(move |k| {
            (k == "NANOBPM_DOCUMENT_LINK_SECRET").then(|| v.clone())
        })
    };
    for short in ["x", "s3cret", &"a".repeat(31)] {
        assert!(cfg(short).is_err(), "{short}");
    }
    assert!(cfg(&"a".repeat(32)).is_ok());
}

#[test]
fn link_base_url_is_validated_and_used() {
    let cfg = |v: &str| {
        let v = v.to_string();
        DocumentConfig::from_lookup(move |k| {
            (k == "NANOBPM_DOCUMENT_LINK_BASE_URL").then(|| v.clone())
        })
    };
    assert_eq!(
        cfg("https://docs.example.test/nano/")
            .unwrap()
            .link_base_url
            .as_deref(),
        Some("https://docs.example.test/nano")
    );
    for good in ["http://127.0.0.1:8080", "https://[::1]:8443/x"] {
        assert!(cfg(good).is_ok(), "{good}");
    }
    for bad in [
        "ftp://x",
        "docs.example.test",
        "https://",
        "https://u@h",
        "https://h/?q",
        "https://h/#f",
        "https://docs.example.test:abc",
        "https://docs.example.test:70000",
        "https://[broken",
        "https://[::1",
    ] {
        assert!(cfg(bad).is_err(), "{bad}");
    }
    // Behind a TLS-terminating proxy the plaintext listener still links https.
    assert_eq!(
        super::link_url_for(
            Some("https://docs.example.test"),
            "10.0.0.5:8080",
            false,
            "T"
        ),
        format!("https://docs.example.test{}T", super::LINK_PREFIX)
    );
    assert_eq!(
        super::link_url_for(None, "h:1", false, "T"),
        format!("http://h:1{}T", super::LINK_PREFIX)
    );
}

#[test]
fn the_sweep_removes_staging_files_left_by_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path());
    // A crash between staging and rename leaves the staging file behind.
    let tmp = dir.path().join(format!("{}crashed", super::STAGING_PREFIX));
    std::fs::write(&tmp, b"partial").unwrap();
    store.sweep(Utc::now());
    assert!(!tmp.exists());
}

#[test]
fn backslashes_never_reach_the_content_disposition_filename() {
    for name in [r"report\draft.txt", "trailing\\"] {
        let meta = StoredMetadata {
            content_type: "text/plain".into(),
            file_name: name.into(),
            expires_at: None,
            size: 0,
            process_definition_id: None,
            process_instance_key: None,
            custom_properties: Default::default(),
            content_hash: String::new(),
        };
        let r = super::content_response(&meta, Vec::new());
        let cd = r.headers()[axum::http::header::CONTENT_DISPOSITION]
            .to_str()
            .unwrap();
        assert!(!cd.contains('\\'), "{cd}");
        assert!(cd.ends_with('"'), "{cd}");
    }
}

#[test]
fn process_instance_keys_use_the_signed_java_long_range() {
    let meta = |k: &str| {
        super::parse_metadata(format!(r#"{{"processInstanceKey":"{k}"}}"#).as_bytes()).unwrap()
    };
    for ok in ["-1", "0", "9223372036854775807", "-9223372036854775808"] {
        assert!(
            super::new_document(None, vec![], None, None, meta(ok)).is_ok(),
            "{ok}"
        );
    }
    // 25 characters (the LongKey maxLength) with leading zeros is a key.
    assert!(
        super::new_document(None, vec![], None, None, meta("0000000000000000000000001")).is_ok()
    );
    for bad in [
        "9223372036854775808",
        "-9223372036854775809",
        "abc",
        // Parse as i64, but break the `^-?[0-9]+$` pattern or the length limit.
        "+5",
        "00000000000000000000000001",
        "-0000000000000000000000001",
        "",
        "-",
        " 5",
    ] {
        assert!(
            super::new_document(None, vec![], None, None, meta(bad)).is_err(),
            "{bad}"
        );
    }
}

#[test]
fn process_definition_ids_follow_the_shared_schema() {
    let meta = |id: &str| {
        super::parse_metadata(
            serde_json::json!({"processDefinitionId": id})
                .to_string()
                .as_bytes(),
        )
        .unwrap()
    };
    for ok in ["proc", "_p", "Prozess-1.v2", "Ä_ü"] {
        assert!(
            super::new_document(None, vec![], None, None, meta(ok)).is_ok(),
            "{ok}"
        );
    }
    for bad in ["", "invalid id", "1abc", "-x", "a/b"] {
        assert!(
            super::new_document(None, vec![], None, None, meta(bad)).is_err(),
            "{bad}"
        );
    }
}

#[tokio::test]
async fn invalid_process_metadata_rejects_single_and_batch_uploads() {
    let app = app();
    for m in [
        r#"{"processDefinitionId":"invalid id"}"#,
        r#"{"processInstanceKey":"9223372036854775808"}"#,
        // Integer-parseable, but outside the LongKey format or length (#2930).
        r#"{"processInstanceKey":"+5"}"#,
        r#"{"processInstanceKey":"00000000000000000000000001"}"#,
        r#"{"processInstanceKey":"-"}"#,
    ] {
        let single = multipart(&[
            ("file", Some("a"), None, &[], b"x"),
            ("metadata", None, None, &[], m.as_bytes()),
        ]);
        let (status, _, _) = send(&app, "POST", "/v2/documents", Some(&mp_type()), single).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{m}");
        let batch = multipart(&[(
            "files",
            Some("a"),
            None,
            &[("X-Document-Metadata", m)],
            b"x",
        )]);
        let (status, bytes, _) =
            send(&app, "POST", "/v2/documents/batch", Some(&mp_type()), batch).await;
        let r = json(&bytes);
        assert!(
            status != StatusCode::CREATED
                || r["failedDocuments"]
                    .as_array()
                    .is_some_and(|a| !a.is_empty()),
            "{m}: {status}"
        );
    }
}

/// An empty `contentHash` (`?contentHash=`) means "no hash given": get,
/// metadata and link creation all accept it, on every backend (#2930).
#[test]
fn an_empty_content_hash_is_no_hash() {
    each_backend(|s| {
        let now = Utc::now();
        let (_, meta) = s.create(doc(Some("e.txt"), b"hi"), now).unwrap();
        assert_eq!(s.get("e.txt", Some(""), now).unwrap().1, b"hi");
        assert_eq!(
            s.metadata("e.txt", Some(""), now).unwrap().content_hash,
            meta.content_hash
        );
        assert!(s.create_link("e.txt", Some(""), None, now).is_ok());
        // Still a missing document, never a hash mismatch.
        assert!(matches!(
            s.get("nope", Some(""), now),
            Err(super::DocumentError::NotFound(_))
        ));
    });
}

#[tokio::test]
async fn an_empty_content_hash_query_downloads_over_rest() {
    let app = app();
    let single = multipart(&[("file", Some("a"), None, &[], b"empty-hash")]);
    let (status, bytes, _) = send(&app, "POST", "/v2/documents", Some(&mp_type()), single).await;
    assert_eq!(status, StatusCode::CREATED);
    let id = json(&bytes)["documentId"].as_str().unwrap().to_string();
    let (status, bytes, _) = send(
        &app,
        "GET",
        &format!("/v2/documents/{id}?contentHash="),
        None,
        vec![],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, b"empty-hash");
}

/// Staging files abandoned by an interrupted upload (a crash between staging
/// and rename) are removed by a sweep of a freshly opened store, i.e. at
/// startup, and live documents beside them survive (#2930).
#[test]
fn a_restarted_store_sweeps_staging_files_and_keeps_documents() {
    let dir = tempfile::tempdir().unwrap();
    let now = Utc::now();
    local_store(dir.path())
        .create(doc(Some("keep.txt"), b"kept"), now)
        .unwrap();
    let tmp = dir
        .path()
        .join(format!("{}interrupted", super::STAGING_PREFIX));
    std::fs::write(&tmp, b"partial").unwrap();
    let restarted = local_store(dir.path());
    restarted.sweep(now);
    assert!(!tmp.exists());
    assert_eq!(restarted.get("keep.txt", None, now).unwrap().1, b"kept");
}

// -- the standby's change log (#4454) ----------------------------------------

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The documents of a store directory: every document file, no other.
fn document_dir(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|e| !e.file_name().to_string_lossy().starts_with('.'))
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                std::fs::read(e.path()).unwrap(),
            )
        })
        .collect()
}

/// A journal head the test moves.
fn journal_at(head: &Arc<AtomicU64>) -> document_tail::Position {
    let head = Arc::clone(head);
    Arc::new(move || head.load(Ordering::SeqCst))
}

fn put(store: &DocumentStore, id: &str, content: &[u8]) {
    store.create(doc(Some(id), content), Utc::now()).unwrap();
}

/// Applies the changes after `from` as the standby does.
fn follow_into(tail: &DocumentTail, dir: &Path, from: u64) -> u64 {
    let (_, changes) = tail.changes_after(from, usize::MAX).unwrap();
    let mut last = from;
    for c in &changes {
        assert_eq!(c.seq, last + 1, "no gap, no repeat");
        let content = match &c.put {
            Some(_) => {
                let mut buf = Vec::new();
                std::io::Read::read_to_end(&mut tail.open_content(c.seq).unwrap(), &mut buf)
                    .unwrap();
                buf
            }
            None => Vec::new(),
        };
        // Twice: a follower killed before it recorded the change repeats it.
        document_tail::apply(dir, c, &content).unwrap();
        document_tail::apply(dir, c, &content).unwrap();
        last = c.seq;
    }
    last
}

#[test]
fn a_copy_holds_the_documents_at_its_position_and_the_tail_the_rest() {
    let tmp = tempfile::tempdir().unwrap();
    let store = local_store(tmp.path());
    let head = Arc::new(AtomicU64::new(10));
    put(&store, "kept", b"kept");
    put(&store, "deleted", b"deleted");
    put(&store, "replaced", b"old");
    let pinned = store.pin_for_copy(journal_at(&head)).unwrap().unwrap();
    // While the copy runs, up to its position 12 ...
    store.delete("deleted", Utc::now()).unwrap();
    store.delete("replaced", Utc::now()).unwrap();
    put(&store, "replaced", b"new");
    head.store(12, Ordering::SeqCst);
    put(&store, "added", b"added");
    let at_b = document_dir(tmp.path());
    // ... and after it.
    head.store(13, Ordering::SeqCst);
    store.delete("replaced", Utc::now()).unwrap();
    put(&store, "replaced", b"newest");
    store.delete("added", Utc::now()).unwrap();
    put(&store, "late", b"");

    let files = pinned.held.files();
    let tail = store.tail().unwrap();
    let seq = tail.replay_onto(&files, pinned.from, 12).unwrap();
    assert_eq!(document_dir(&files), at_b, "the documents at B");
    assert_eq!(seq, pinned.from + 4);
    // Settling writes to the links only, never through them.
    assert_eq!(
        store.get("replaced", None, Utc::now()).unwrap().1,
        b"newest"
    );

    assert!(tail.acknowledge(seq));
    assert!(tail.covers(seq) && !tail.covers(seq - 1));
    let last = follow_into(tail, &files, seq);
    assert_eq!(document_dir(&files), document_dir(tmp.path()));
    assert!(tail.acknowledge(last));
    assert!(!tail.acknowledge(seq), "freed since");
    assert_eq!(tail.held_bytes(), 0);
    assert!(tail.covers(last));
    assert_eq!(tail.changes_after(last, 9).unwrap(), (last, vec![]));
}

/// The documents linked for a copy already hold changes the log replays: the
/// replay ends at the same documents whichever of them the links have.
#[test]
fn a_copy_that_links_a_change_and_replays_it_ends_at_the_same_documents() {
    let tmp = tempfile::tempdir().unwrap();
    let store = local_store(tmp.path());
    let head = Arc::new(AtomicU64::new(1));
    let from = store
        .tail()
        .unwrap()
        .start(tmp.path(), journal_at(&head))
        .unwrap();
    put(&store, "a", b"1");
    store.delete("a", Utc::now()).unwrap();
    put(&store, "a", b"2");
    put(&store, "b", b"b");
    store.delete("b", Utc::now()).unwrap();
    // The log is already running, so this links the state after them.
    let pinned = store.pin_for_copy(journal_at(&head)).unwrap().unwrap();
    let files = pinned.held.files();
    store.tail().unwrap().replay_onto(&files, from, 1).unwrap();
    assert_eq!(document_dir(&files), document_dir(tmp.path()));
}

#[test]
fn an_expiry_sweep_reaches_the_change_log() {
    let tmp = tempfile::tempdir().unwrap();
    let store = local_store(tmp.path());
    let now = Utc::now();
    let mut expiring = doc(Some("expiring"), b"x");
    expiring.expires_at = Some(now + TimeDelta::seconds(60));
    store.create(expiring, now).unwrap();
    let pinned = store
        .pin_for_copy(journal_at(&Arc::default()))
        .unwrap()
        .unwrap();
    assert_eq!(store.sweep(now + TimeDelta::seconds(61)), 1);
    let (_, changes) = store.tail().unwrap().changes_after(pinned.from, 9).unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(
        (changes[0].id.as_str(), &changes[0].put),
        ("expiring", &None)
    );
}

#[test]
fn held_documents_are_counted_until_the_hold_ends() {
    let tmp = tempfile::tempdir().unwrap();
    let store = local_store(tmp.path());
    let tail = store.tail().unwrap();
    put(&store, "before", b"not recorded");
    assert_eq!(tail.held_bytes(), 0);
    let from = tail.start(tmp.path(), journal_at(&Arc::default())).unwrap();
    put(&store, "big", &[7; 5000]);
    store.delete("big", Utc::now()).unwrap();
    // The deleted document's content is still held, and counted.
    assert!(tail.held_bytes() > 5000);
    assert_eq!(
        tail.open_content(from + 1)
            .unwrap()
            .metadata()
            .unwrap()
            .len(),
        5000
    );
    tail.end();
    assert_eq!(tail.held_bytes(), 0);
    assert!(!tail.covers(from) && tail.changes_after(from, 1).is_none());
    // A log started again does not take up where the ended one stopped, not
    // even for a standby that had every recorded change: the store changed
    // unrecorded since.
    let last = from + 2;
    put(&store, "unrecorded", b"x");
    let again = tail.start(tmp.path(), journal_at(&Arc::default())).unwrap();
    assert!(!tail.covers(last) && !tail.covers(from) && tail.covers(again));
    assert!(tail.changes_after(last, 9).is_none());
}

/// A change that cannot be held never fails the client's write; the log is
/// given up instead of leaving a gap.
#[test]
fn a_change_that_cannot_be_held_gives_the_log_up() {
    let tmp = tempfile::tempdir().unwrap();
    let store = local_store(tmp.path());
    let tail = store.tail().unwrap();
    let from = tail.start(tmp.path(), journal_at(&Arc::default())).unwrap();
    for e in std::fs::read_dir(tmp.path()).unwrap().flatten() {
        if document_tail::is_held_dir(&e.path()) {
            std::fs::remove_dir_all(e.path()).unwrap();
        }
    }
    put(&store, "a", b"a");
    assert_eq!(store.get("a", None, Utc::now()).unwrap().1, b"a");
    assert_eq!(tail.held_bytes(), u64::MAX, "past every budget");
    assert!(!tail.covers(from));
    assert!(tail.replay_onto(tmp.path(), from, 0).is_err());
    // Nor does the log that replaces it cover the lost change.
    tail.start(tmp.path(), journal_at(&Arc::default())).unwrap();
    assert!(!tail.covers(from + 1));
}

#[test]
fn a_sweep_removes_held_files_only_once_their_process_ended() {
    let tmp = tempfile::tempdir().unwrap();
    let store = local_store(tmp.path());
    let held = HeldDir::create(tmp.path()).unwrap();
    // As a killed process leaves it: no lock on the owner file.
    let stale = tmp.path().join(".standby-tail-stale");
    std::fs::create_dir_all(stale.join("files")).unwrap();
    std::fs::write(stale.join("owner.lock"), b"").unwrap();
    assert_eq!(store.sweep(Utc::now()), 1);
    assert!(!stale.exists());
    assert!(held.files().exists());
}

/// A corrupt or foreign change never reaches the standby's documents.
#[test]
fn a_standby_refuses_a_change_that_does_not_verify() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dst) = (tmp.path().join("src"), tmp.path().join("dst"));
    std::fs::create_dir_all(&dst).unwrap();
    let store = local_store(&src);
    let tail = store.tail().unwrap();
    let from = tail.start(&src, journal_at(&Arc::default())).unwrap();
    put(&store, "a", b"good");
    let (_, changes) = tail.changes_after(from, 1).unwrap();
    assert!(document_tail::apply(&dst, &changes[0], b"evil").is_err());
    let mut outside = changes[0].clone();
    outside.id = "../a".into();
    assert!(document_tail::apply(&dst, &outside, b"good").is_err());
    assert!(document_dir(&dst).is_empty() && !tmp.path().join("a.bin").exists());
}

/// A replay needs neither the log's lock nor the log: the changes it took keep
/// their content while clients write, a standby acknowledges and the log ends.
#[test]
fn a_replay_keeps_its_content_after_the_log_dropped_it() {
    let tmp = tempfile::tempdir().unwrap();
    let store = local_store(tmp.path());
    let tail = store.tail().unwrap();
    let pinned = store.pin_for_copy(journal_at(&Arc::default())).unwrap();
    let pinned = pinned.unwrap();
    put(&store, "a", b"a");
    put(&store, "b", b"b");
    let at_b = document_dir(tmp.path());
    let replay = tail.snapshot(pinned.from, 0).unwrap();
    store.delete("a", Utc::now()).unwrap();
    assert!(tail.acknowledge(pinned.from + 3));
    assert!(tail.open_content(pinned.from + 1).is_err(), "freed");
    tail.end();
    let files = pinned.held.files();
    assert_eq!(replay.onto(&files).unwrap(), pinned.from + 2);
    assert_eq!(document_dir(&files), at_b);
    // The last user removes the held files.
    drop((replay, pinned));
    let held = || {
        std::fs::read_dir(tmp.path())
            .unwrap()
            .flatten()
            .any(|e| document_tail::is_held_dir(&e.path()))
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while held() {
        assert!(std::time::Instant::now() < deadline, "held files remain");
        std::thread::yield_now();
    }
}

/// An acknowledgement that races a read ends it with `None`, never with a
/// silent gap.
#[test]
fn a_concurrent_acknowledgement_never_hides_a_change() {
    let tmp = tempfile::tempdir().unwrap();
    let tail = DocumentTail::default();
    let from = tail.start(tmp.path(), journal_at(&Arc::default())).unwrap();
    let asked = AtomicU64::new(from);
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            for seq in from + 1..from + 100_000 {
                tail.record("a", None);
                asked.store(seq - 1, Ordering::SeqCst);
                assert!(tail.acknowledge(seq));
            }
            done.store(true, Ordering::SeqCst);
        });
        while !done.load(Ordering::SeqCst) {
            let seq = asked.load(Ordering::SeqCst);
            if let Some((head, changes)) = tail.changes_after(seq, 1)
                && head > seq
            {
                assert_eq!(changes.first().map(|c| c.seq), Some(seq + 1));
            }
        }
    });
}

/// #4548: a start that died between creating the store's directory and syncing
/// its parents leaves that to the next start.
#[test]
fn every_start_makes_the_store_directory_durable() {
    use std::cell::RefCell;
    use std::io::{Error, ErrorKind};
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("data/external/documents");
    let above: Vec<&Path> = dir.ancestors().skip(1).collect();
    let external = above[0];

    // The entry of `documents` was created, but could not be synced.
    let failed = document_tail::create_dirs_with(&dir, &|d| {
        if d == external && dir.exists() {
            return Err(Error::other("lost"));
        }
        Ok(())
    });
    assert!(failed.is_err());
    assert!(dir.exists());

    let synced = RefCell::new(Vec::new());
    document_tail::create_dirs_with(&dir, &|d| {
        synced.borrow_mut().push(d.to_path_buf());
        Ok(())
    })
    .unwrap();
    for d in &above {
        assert!(synced.borrow().iter().any(|s| s == d), "{}", d.display());
    }

    // A failure on an existing directory still refuses the start, but not one
    // that this process can never sync: it created nothing there.
    let fails = |kind: ErrorKind, dir: &Path| {
        document_tail::create_dirs_with(dir, &|d| {
            if d == external {
                return Err(Error::from(kind));
            }
            Ok(())
        })
    };
    assert!(fails(ErrorKind::Other, &dir).is_err());
    assert!(fails(ErrorKind::PermissionDenied, &dir).is_ok());
    let other = external.join("other");
    assert!(fails(ErrorKind::PermissionDenied, &other).is_err());
    assert!(!other.exists());

    // And with the real sync.
    document_tail::create_dirs(&other).unwrap();
    assert!(other.is_dir());
}

/// The attach creates the directories the documents are in: each one's entry is
/// synced, up to the data directory.
#[test]
fn applied_documents_are_synced_up_to_the_data_directory() {
    let root = Path::new("data");
    let synced = Mutex::new(Vec::new());
    document_tail::sync_dirs_with(&root.join("external/documents"), root, &|d| {
        synced.lock().unwrap().push(d.to_path_buf());
        Ok(())
    })
    .unwrap();
    assert_eq!(
        *synced.lock().unwrap(),
        [
            root.join("external/documents"),
            root.join("external"),
            root.to_path_buf()
        ]
    );
}

/// Neither the link nor the copy fallback writes to a target that exists: it
/// may be a link to the source, or to an older version the change log holds.
#[test]
fn a_link_or_copy_never_writes_through_an_existing_link() {
    for link in [document_tail::link_or_copy, document_tail::copy_new] {
        let tmp = tempfile::tempdir().unwrap();
        let path = |name: &str| tmp.path().join(name);
        std::fs::write(path("live"), b"live").unwrap();
        std::fs::write(path("old"), b"old").unwrap();
        std::fs::hard_link(path("live"), path("to-live")).unwrap();
        std::fs::hard_link(path("old"), path("to-old")).unwrap();
        for to in ["to-live", "to-old"] {
            let e = link(&path("live"), &path(to)).unwrap_err();
            assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists);
        }
        assert_eq!(std::fs::read(path("live")).unwrap(), b"live");
        assert_eq!(std::fs::read(path("old")).unwrap(), b"old");
        link(&path("live"), &path("new")).unwrap();
        assert_eq!(std::fs::read(path("new")).unwrap(), b"live");
    }
}

/// A listing may name a document twice while others come and go: the second
/// time pins the current version, and leaves the first one's content alone.
#[test]
fn a_document_listed_twice_is_pinned_at_its_current_version() {
    let tmp = tempfile::tempdir().unwrap();
    let store = local_store(tmp.path());
    let tail = store.tail().unwrap();
    let from = tail.start(tmp.path(), journal_at(&Arc::default())).unwrap();
    let held = HeldDir::create(tmp.path()).unwrap();
    let pin = || DocumentStore::pin_document(tmp.path(), &held.files(), "a").unwrap();
    put(&store, "a", b"first");
    pin();
    pin();
    assert_eq!(store.get("a", None, Utc::now()).unwrap().1, b"first");
    store.delete("a", Utc::now()).unwrap();
    put(&store, "a", b"second");
    pin();
    assert_eq!(document_dir(&held.files()), document_dir(tmp.path()));
    let first = tail.open_content(from + 1).unwrap();
    assert_eq!(std::io::read_to_string(first).unwrap(), "first");
}

/// #4548: a paused store refuses every change and serves reads, and the
/// expiry sweep waits too.
#[test]
fn a_paused_store_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path());
    let now = Utc::now();
    put(&store, "kept", b"kept");
    let mut short = doc(Some("short"), b"short");
    short.expires_at = Some(now + TimeDelta::seconds(5));
    store.create(short, now).unwrap();
    store.pause();
    let settled = store.settle().unwrap();
    assert!(settled.is_some());
    let later = now + TimeDelta::seconds(60);
    assert_eq!(
        store.create(doc(Some("new"), b"x"), now).unwrap_err(),
        DocumentError::Paused
    );
    assert_eq!(store.delete("kept", now), Err(DocumentError::Paused));
    assert_eq!(store.sweep(later), 0);
    assert_eq!(store.get("kept", None, now).unwrap().1, b"kept");
    assert_eq!(store.settle().unwrap(), settled);
    store.resume();
    assert_eq!(store.sweep(later), 1);
    put(&store, "new", b"x");
    assert_ne!(store.settle().unwrap(), settled);
    assert_eq!(mem_store().settle().unwrap(), None);
}

/// A change holds the store's lock, so one that began before the pause is in
/// what [`DocumentStore::settle`] returns.
#[test]
fn settling_waits_for_a_change_under_way() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path());
    let lock = store.lock_for_change(dir.path()).unwrap();
    store.pause();
    std::thread::scope(|s| {
        let (tx, rx) = std::sync::mpsc::channel();
        let store = &store;
        s.spawn(move || tx.send(store.settle().unwrap()).unwrap());
        let early = rx.recv_timeout(std::time::Duration::from_millis(100));
        assert!(early.is_err(), "settled during a change");
        drop(lock);
        assert!(rx.recv().unwrap().is_some());
    });
}

/// #4548: a new leader notes its first upload, deletion or expiry before it
/// makes it, and makes none it cannot note.
#[test]
fn a_new_leader_notes_its_first_document_change() {
    use nano_server_storage::handover::{HANDOVER_NAME, Record, Ticket, load, store as save};
    // The change is noted for older releases too, as `activated`.
    let leading = |changed| Record::Leading {
        ticket: Ticket {
            attempt: "a".into(),
            position: 1,
            standby_id: "s".into(),
            documents: Some(1),
        },
        source_unreachable: false,
        activated: changed,
        documents_changed: changed,
    };
    let now = Utc::now();
    let later = now + TimeDelta::seconds(60);
    type Change<'a> = &'a dyn Fn(&DocumentStore) -> bool;
    let changes: [Change; 3] = [
        &|s| s.create(doc(Some("new"), b"x"), now).is_ok(),
        &|s| s.delete("short", now).is_ok(),
        &|s| s.sweep(later) == 1,
    ];
    for change in changes {
        let (data, docs) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let store = local_store(docs.path());
        let mut short = doc(Some("short"), b"short");
        short.expires_at = Some(now + TimeDelta::seconds(5));
        store.create(short, now).unwrap();
        let before = document_dir(docs.path());
        save(data.path(), &leading(false)).unwrap();
        store.note_changes_in(data.path());
        assert!(store.delete("unknown", now).is_err());
        assert_eq!(store.sweep(now), 0);
        assert_eq!(load(data.path()).unwrap(), Some(leading(false)));
        std::fs::write(data.path().join(HANDOVER_NAME), b"torn").unwrap();
        assert!(!change(&store), "not noted, so not made");
        assert!(document_dir(docs.path()) == before);
        save(data.path(), &leading(false)).unwrap();
        assert!(change(&store));
        assert_eq!(load(data.path()).unwrap(), Some(leading(true)));
    }
}

/// The inventory names what a client can tell apart, and no leftovers.
#[test]
fn an_inventory_tells_documents_apart() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path());
    let digest = || document_tail::inventory(dir.path()).unwrap();
    let empty = digest();
    put(&store, "a", b"one");
    let one = digest();
    assert_ne!(one, empty);
    std::fs::write(dir.path().join("orphan.bin"), b"x").unwrap();
    assert_eq!(digest(), one);
    store.delete("a", Utc::now()).unwrap();
    assert_eq!(digest(), empty);
    put(&store, "a", b"two");
    assert_ne!(digest(), one);
    document_tail::check_contents(dir.path()).unwrap();
    std::fs::write(dir.path().join("a.bin"), b"owt").unwrap();
    assert!(document_tail::check_contents(dir.path()).is_err());
    std::fs::remove_file(dir.path().join("a.bin")).unwrap();
    assert!(document_tail::check_contents(dir.path()).is_err());
}

/// #4548: a takeover without the source refuses content left without its
/// metadata by a follower killed mid-change.
#[test]
fn a_takeover_refuses_content_without_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path());
    put(&store, "a", b"one");
    document_tail::check_complete(dir.path()).unwrap();
    std::fs::remove_file(dir.path().join("a.json")).unwrap();
    let err = document_tail::check_complete(dir.path()).unwrap_err();
    assert!(err.to_string().contains("no metadata"), "{err}");
}

/// #4548: a follower that ends anywhere in a batch leaves a document that the
/// batch deletes and stores again either whole or visibly cut off.
#[test]
fn a_replaced_document_is_never_silently_missing() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, dst) = (tmp.path().join("src"), tmp.path().join("dst"));
    std::fs::create_dir_all(&dst).unwrap();
    let store = local_store(&src);
    let tail = store.tail().unwrap();
    let from = tail.start(&src, journal_at(&Arc::default())).unwrap();
    put(&store, "a", b"old");
    put(&store, "gone", b"x");
    let before = follow_into(tail, &dst, from);
    store.delete("a", Utc::now()).unwrap();
    put(&store, "a", b"new");
    store.delete("gone", Utc::now()).unwrap();
    let (_, changes) = tail.changes_after(before, usize::MAX).unwrap();
    let content = |c: &nano_server_storage::standby_tail::DocumentChange| {
        let mut buf = Vec::new();
        if c.put.is_some() {
            std::io::Read::read_to_end(&mut tail.open_content(c.seq)?, &mut buf)?;
        }
        Ok(buf)
    };

    // The source is gone before the new content arrives.
    let old = document_dir(&dst);
    let lost = |_: &_| Err(std::io::Error::other("the source is gone"));
    document_tail::apply_all(&dst, &changes[..2], lost, |e| e).unwrap_err();
    assert!(document_dir(&dst) == old);

    // The new content cannot be staged: the old one is still seen.
    std::fs::create_dir(dst.join(".tmp-standby")).unwrap();
    document_tail::apply_all(&dst, &changes, content, |e| e).unwrap_err();
    assert!(dst.join("a.bin").exists() && !dst.join("a.json").exists());
    document_tail::check_complete(&dst).unwrap_err();
    std::fs::remove_dir(dst.join(".tmp-standby")).unwrap();

    // Applied again, it ends at the source's documents.
    document_tail::apply_all(&dst, &changes, content, |e| e).unwrap();
    assert!(document_dir(&dst) == document_dir(&src));
}

/// #4548: a check that reads a document's metadata, finds its content gone
/// while a replayed change rewrites it, then reads the same metadata again
/// does not call the document damaged.
#[test]
fn a_replayed_change_during_the_check_is_not_damage() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path());
    put(&store, "a", b"one");
    let first = std::cell::Cell::new(true);
    // The first content read lands between the replay's delete and rewrite.
    let read = |p: &std::path::Path| {
        if first.replace(false) {
            Err(std::io::ErrorKind::NotFound.into())
        } else {
            std::fs::read(p)
        }
    };
    document_tail::check_contents_with(dir.path(), &read).unwrap();
    // Content that is still wrong once the metadata is back is damage.
    std::fs::write(dir.path().join("a.bin"), b"owt").unwrap();
    first.set(true);
    assert!(document_tail::check_contents_with(dir.path(), &read).is_err());
}

/// #4548: a check whose first content read lands inside a replayed put, and
/// whose second lands after a delete of the same document, does not call the
/// document damaged: the delete removed it, so nothing is lost.
#[test]
fn a_delete_during_the_check_is_not_damage() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path());
    put(&store, "a", b"one");
    let reads = std::cell::Cell::new(0);
    let read = |p: &std::path::Path| {
        reads.set(reads.get() + 1);
        match reads.get() {
            // Inside the put: the metadata is unchanged, the content not there.
            1 => Err(std::io::ErrorKind::NotFound.into()),
            // The delete removes both before the second read.
            2 => {
                std::fs::remove_file(dir.path().join("a.json")).unwrap();
                std::fs::remove_file(dir.path().join("a.bin")).unwrap();
                std::fs::read(p)
            }
            _ => std::fs::read(p),
        }
    };
    document_tail::check_contents_with(dir.path(), &read).unwrap();
    assert_eq!(reads.get(), 2);
}

/// The generated answers know no 503; the problem's status reaches the client.
#[tokio::test]
async fn a_paused_store_answers_503() {
    let p = bad_request(&DocumentError::Paused);
    assert_eq!(p.status, 503);
    for generated in [StatusCode::BAD_REQUEST, StatusCode::INTERNAL_SERVER_ERROR] {
        let mut resp = Response::new(Body::from(serde_json::to_vec(&p).unwrap()));
        *resp.status_mut() = generated;
        let resp = server_errors_as_5xx(resp).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
