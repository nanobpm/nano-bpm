//! Storage layer of the nanobpm gateway server.
//!
//! Extracted from the `server` binary crate under ADR 0064 (server crate
//! decomposition, Phase 1) so the storage stack — and its heavy dependencies
//! (rusqlite, prometheus) — compiles behind a stable crate boundary instead of
//! being re-typechecked on every edit to the ~55k-line binary.
//!
//! The modules were moved verbatim (visibility keywords and `use`-path fixes
//! aside); the gateway binary re-exports each of them at its own crate root
//! (`pub(crate) use nano_server_storage::journal;` etc.) so existing
//! `crate::journal::…` paths there keep resolving. Dependency direction inside
//! the crate is acyclic: `metrics`/`memory` are leaves, `varspill` builds on
//! `sqlite_space`, `seglog` on `readstore`/`varstore`, `journal` on
//! `coldspill`/`memory`/`metrics`/`seglog`/`varspill`/`varstore`, and
//! `remote_sink` on `metrics`/`readstore`.

#[cfg(test)]
#[cfg(unix)]
mod archive_restart_tests;
pub mod basecopy;
pub mod basecopy_transfer;
pub mod caller_scope;
pub mod coldspill;
pub mod digest;
pub mod disk_pressure;
pub mod durable_fs;
pub mod ended_watch;
pub mod handover;
pub mod history_archive;
pub mod history_archive_s3;
pub mod history_cold;
pub mod history_cold_remote;
pub mod history_link;
#[cfg(test)]
#[cfg(unix)]
mod history_power_loss_tests;
pub mod history_seal;
pub mod journal;
mod kept_shells;
pub mod marker_files;
pub mod memory;
pub mod metrics;
pub mod migration_progress;
pub mod offheap_validation;
#[cfg(all(any(test, feature = "test-hooks"), unix))]
pub mod powerloss;
pub mod projection_ledger;
pub mod readstore;
pub mod reclaim_pace;
pub mod remote_sink;
pub mod seglog;
pub mod single_to_multi;
pub mod snapshot_health;
pub mod snapstream;
pub mod split_history;
pub mod sqlite_space;
pub mod standby_attach;
pub mod standby_tail;
pub mod varspill;
pub mod varstore;
pub mod voter_projector;
pub mod voter_tap;
