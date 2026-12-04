//! Guard (#2422): e2e harnesses must resolve the server binary at runtime.
//!
//! CI's `server (test)` job runs a nextest archive extracted into a fresh
//! target dir, so the compile-time `CARGO_BIN_EXE_*` path is stale there.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

#[allow(dead_code, reason = "only the server-bin resolver is exercised here")]
mod common;

use std::ffi::OsString;
use std::path::PathBuf;

#[test]
fn nextest_remapped_path_wins_over_baked_path() {
    let remapped = OsString::from("/tmp/extracted/debug/nanobpm-gateway-rest-server");
    assert_eq!(
        common::resolve_server_bin(Some(remapped.clone())),
        PathBuf::from(remapped)
    );
}

#[test]
fn falls_back_to_cargo_baked_path() {
    let baked = PathBuf::from(env!("CARGO_BIN_EXE_nanobpm-gateway-rest-server"));
    assert_eq!(common::resolve_server_bin(None), baked);
    assert_eq!(common::resolve_server_bin(Some(OsString::new())), baked);
}

#[test]
fn resolved_server_bin_exists() {
    let bin = common::server_bin();
    assert!(
        bin.is_file(),
        "server binary not found at {}",
        bin.display()
    );
}

#[test]
fn no_harness_uses_the_compile_time_path_directly() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut stack = vec![dir];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|x| x == "rs")
                && !p.ends_with("common/mod.rs")
                && !p.ends_with("server_bin_guard.rs")
            {
                let s = std::fs::read_to_string(&p).unwrap();
                assert!(
                    !s.contains(concat!("CARGO_BIN_", "EXE_")),
                    "{} reads the compile-time binary path; use common::server_bin()",
                    p.display()
                );
            }
        }
    }
}
