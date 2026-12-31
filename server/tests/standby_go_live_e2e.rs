//! Real-process tests of the planned go-live (#4333, ADR 0074 sections 5 to 8).
//!
//! Each test runs the real server as the source and the real `standby`
//! commands. The crash tests `kill -9` one side at a named point of the
//! handover (`NANOBPMN_DEBUG_HANDOVER_CRASH`), check that at most one node can
//! serve at that moment, then run the documented recovery (start the source
//! again, run `standby go-live` again) and check that exactly one node leads
//! and every acknowledged instance is there once, with every document as the
//! client left it.
//!
//! A killed process loses nothing it wrote. What a power loss would leave is
//! tested in [`power_loss`].
//!
//! This file only names the modules. The tests are in [`standby_go_live`], one
//! file per concern, and so are the helpers they share.
//!
//! The `cross_release_*` tests (#4568) run the source on an older build: the
//! published binary of a release (#5033), or a source build while no release
//! qualifies. They are ignored unless `scripts/upgrade-harness.sh go-live-run`
//! provides it (`upgrade-harness.yml`, nightly and on merge batches).

#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

#[path = "support/bounded_command.rs"]
mod bounded_command;
mod common;
#[path = "support/ports.rs"]
mod ports;
#[cfg(target_os = "linux")]
mod power_loss;
mod server_guard;
mod standby_go_live;
mod standby_guide;
mod standby_write_pause;
