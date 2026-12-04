//! Provider drift guard (issue #2451): no first-party crate may enable the
//! rustls `ring` provider again, directly or through a TLS crate feature that
//! pulls it in. Every TLS connection must use `nano_tls::provider()`
//! (aws-lc-rs, hybrid ML-KEM).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::{Path, PathBuf};

/// Dependencies whose features select a rustls crypto provider.
const TLS_CRATES: &[&str] = &[
    "rustls",
    "tokio-rustls",
    "hyper-rustls",
    "reqwest",
    "tokio-tungstenite",
    "tungstenite",
];

/// Features of [`TLS_CRATES`] that enable `ring`.
const RING_FEATURES: &[&str] = &[
    "ring",
    "rustls-tls",
    "rustls-tls-webpki-roots",
    "rustls-tls-native-roots",
    "rustls-tls-manual-roots",
    "__rustls-ring",
];

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .unwrap()
        .to_path_buf()
}

fn manifests(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if name.starts_with('.') || matches!(name.as_ref(), "target" | "node_modules") {
                continue;
            }
            manifests(&path, out);
        } else if name == "Cargo.toml" {
            out.push(path);
        }
    }
}

/// The ring-enabling features on one manifest's TLS dependency lines.
fn violations(manifest: &str) -> Vec<String> {
    let mut found = Vec::new();
    for line in manifest.lines() {
        let line = line.trim();
        if line.starts_with('#') {
            continue;
        }
        let Some((name, rest)) = line.split_once('=') else {
            continue;
        };
        let name = name.trim().trim_matches('"');
        if !TLS_CRATES.contains(&name) {
            continue;
        }
        let Some((_, features)) = rest.split_once("features") else {
            continue;
        };
        for feature in RING_FEATURES {
            if features.contains(&format!("\"{feature}\"")) {
                found.push(format!("{name}: \"{feature}\""));
            }
        }
    }
    found
}

#[test]
fn the_guard_detects_ring_features() {
    assert_eq!(
        violations(r#"rustls = { version = "0.23", features = ["ring", "std"] }"#),
        vec!["rustls: \"ring\""]
    );
    assert_eq!(
        violations(r#"reqwest = { version = "0.12", features = ["json", "rustls-tls"] }"#),
        vec!["reqwest: \"rustls-tls\""]
    );
    assert!(violations(r#"rustls = { version = "0.23", features = ["aws_lc_rs"] }"#).is_empty());
    assert!(
        violations(r#"reqwest = { features = ["rustls-tls-webpki-roots-no-provider"] }"#)
            .is_empty()
    );
}

#[test]
fn no_first_party_crate_enables_the_ring_provider() {
    let root = repo_root();
    assert!(
        root.join("server/Cargo.toml").is_file(),
        "repo root {root:?}"
    );
    let mut paths = Vec::new();
    manifests(&root, &mut paths);
    assert!(paths.len() > 5, "found too few manifests: {paths:?}");
    let mut bad = Vec::new();
    for path in paths {
        let text = std::fs::read_to_string(&path).unwrap();
        for v in violations(&text) {
            bad.push(format!("{}: {v}", path.display()));
        }
    }
    assert!(
        bad.is_empty(),
        "first-party crates enable the rustls `ring` provider; use aws-lc-rs via nano_tls (#2451):\n{}",
        bad.join("\n")
    );
}

/// Ways to build a reqwest client that bypass the canonical provider. With the
/// `*-no-provider` reqwest backend they panic ("No provider set") unless the
/// process default happens to be installed, so all must go through
/// `nano_tls::reqwest_client_builder()` / `nano_tls::reqwest_client()`.
const BYPASSES: &[&str] = &[
    "reqwest::Client::new(",
    "reqwest::Client::builder(",
    "reqwest::Client::default(",
    "reqwest::ClientBuilder::",
    "reqwest::get(",
    "reqwest::blocking::",
];

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if name.starts_with('.')
                || matches!(name.as_ref(), "target" | "node_modules" | "nano-tls")
            {
                continue;
            }
            sources(&path, out);
        } else if name.ends_with(".rs") {
            out.push(path);
        }
    }
}

#[test]
fn every_reqwest_client_is_built_through_nano_tls() {
    let root = repo_root();
    let mut paths = Vec::new();
    for dir in [
        "server/src",
        "server/crates",
        "processos/src",
        "processos/tests",
    ] {
        sources(&root.join(dir), &mut paths);
    }
    assert!(paths.len() > 10, "found too few sources: {}", paths.len());
    let mut bad = Vec::new();
    for path in paths {
        let text = std::fs::read_to_string(&path).unwrap();
        for (i, line) in text.lines().enumerate() {
            if line.trim_start().starts_with("//") {
                continue;
            }
            for pat in BYPASSES {
                if line.contains(pat) {
                    bad.push(format!("{}:{}: {pat}", path.display(), i + 1));
                }
            }
        }
    }
    assert!(
        bad.is_empty(),
        "reqwest clients built outside nano_tls (#2451) panic without a provider; use nano_tls::reqwest_client_builder():\n{}",
        bad.join("\n")
    );
}
