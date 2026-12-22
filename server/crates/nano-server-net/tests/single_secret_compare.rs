//! Drift guard (issue #2302): `nanobpmn_secret_eq::secret_eq` (re-exported as
//! `nano_server_net::secret_eq`) is the only
//! shared-secret comparison in the gateway (cluster secret, remote bearer,
//! console triggers, exporter `/ingest`). Hand-rolled copies once existed,
//! each returning early on a length mismatch; a fix to one never reached the
//! others. This fails if a local copy reappears.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::{Path, PathBuf};

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n == "target") {
                continue;
            }
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn no_local_secret_comparison_outside_secret_eq() {
    let server = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let canonical = Path::new(env!("CARGO_MANIFEST_DIR")).join("../nano-secret-eq/src/lib.rs");
    let mut files = Vec::new();
    rust_files(&server.join("src"), &mut files);
    rust_files(&server.join("crates"), &mut files);
    let banned = [
        "fn constant_time_eq",
        "fn ct_eq",
        "fn secure_eq",
        "fn timing_safe_eq",
        // A hand-rolled digest compare (the exporter `/ingest` check once
        // carried one): hashing the presented credential outside secret.rs.
        "Sha256::digest(presented)",
        ".ct_eq(",
    ];
    let mut offenders = Vec::new();
    for file in files {
        if file.canonicalize().unwrap() == canonical.canonicalize().unwrap()
            || file.ends_with("tests/single_secret_compare.rs")
        {
            continue;
        }
        let text = std::fs::read_to_string(&file).unwrap();
        for needle in banned {
            if text.contains(needle) {
                offenders.push(format!("{}: {needle}", file.display()));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "use nanobpmn_secret_eq::secret_eq (nano_server_net::secret_eq) instead of a local copy: {offenders:?}"
    );
}
