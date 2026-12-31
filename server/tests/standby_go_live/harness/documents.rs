//! A client of the document store, and the settings for a local one.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};

use super::*;

/// Uploads `content` as document `id`; the status and the whole answer.
pub(crate) fn upload(port: u16, id: &str, content: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(BUDGET)).ok()?;
    let body = format!(
        "--XX\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{id}.txt\"\r\n\
         Content-Type: text/plain\r\n\r\n{content}\r\n--XX--\r\n"
    );
    let req = format!(
        "POST /v2/documents?documentId={id} HTTP/1.1\r\nHost: localhost\r\n\
         Content-Type: multipart/form-data; boundary=XX\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).ok()?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).ok()?;
    Some((raw.split_whitespace().nth(1)?.parse().ok()?, raw))
}

pub(crate) fn delete_document(port: u16, id: &str) -> Option<u16> {
    request(port, "DELETE", &format!("/v2/documents/{id}"), "").map(|(status, _)| status)
}

/// The documents a client knows of: `None` is a deleted one.
pub(crate) type Known = std::collections::BTreeMap<String, Option<String>>;

pub(crate) fn put(port: u16, known: &mut Known, id: &str, content: &str) {
    let (status, raw) = upload(port, id, content).unwrap();
    assert_eq!(status, 201, "{raw}");
    known.insert(id.into(), Some(content.into()));
}

pub(crate) fn remove(port: u16, known: &mut Known, id: &str) {
    assert_eq!(delete_document(port, id), Some(204));
    known.insert(id.into(), None);
}

/// The node answers every known document as the client left it.
pub(crate) fn serves_documents(port: u16, known: &Known) {
    for (id, content) in known {
        let (status, raw) = request(port, "GET", &format!("/v2/documents/{id}"), "").unwrap();
        match content {
            Some(content) => assert!(status == 200 && raw.contains(content), "{id}: {raw}"),
            None => assert_eq!(status, 404, "{id}: {raw}"),
        }
    }
}

/// The document files in a store directory.
pub(crate) fn document_files(store: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(store)
        .unwrap()
        .flatten()
        .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
        .filter(|(name, _)| !name.starts_with('.'))
        .map(|(name, path)| (name, std::fs::read(path).unwrap()))
        .collect()
}

/// The settings for a `local` document store in `store`.
pub(crate) fn local(store: &str) -> [(&str, &str); 2] {
    [
        ("NANOBPM_DOCUMENT_STORE", "local"),
        ("NANOBPM_DOCUMENT_STORE_PATH", store),
    ]
}

/// The source's and the standby's document directories.
pub(crate) fn stores(pair: &Pair) -> (String, String) {
    let text = |p: PathBuf| p.to_str().unwrap().to_string();
    (
        text(pair.root.join("documents")),
        text(pair.standby_dir().join("external/documents")),
    )
}
