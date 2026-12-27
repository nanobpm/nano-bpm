//! The switch for separate history files (ADR 0075, slice 1,
//! <https://github.com/nanobpm/nano-bpm/issues/4593>): its settings, and the
//! one place that opens a read-model shard with or without the split.
//!
//! Off by default. Searches do not read the history files yet, so with the
//! switch on a completed instance leaves the search results once it moved.

use std::path::Path;

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::history::HistoryError;
pub use nanobpmn_read_model::history::ReplayEnd;
pub use nanobpmn_read_model::history::split::{LogRange, SplitConfig};
pub use nanobpmn_read_model::history::sqlite::FreeSpace;

/// Turns the split on.
pub const ENV_SPLIT: &str = "NANOBPMN_HISTORY_SPLIT";
/// Seals a history file at this many instances.
pub const ENV_SEGMENT_INSTANCES: &str = "NANOBPMN_HISTORY_SPLIT_FILE_INSTANCES";
/// Seals a history file at this many MiB.
pub const ENV_SEGMENT_MB: &str = "NANOBPMN_HISTORY_SPLIT_FILE_MB";
/// The operator's word that a loss which cannot be ruled out is acceptable.
pub const ENV_ACCEPT_LOSS: &str = "NANOBPMN_HISTORY_SPLIT_ACCEPT_LOSS";

fn is_on(var: &str) -> bool {
    std::env::var(var).is_ok_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "on" | "yes"
        )
    })
}

/// Whether the operator turned the split on.
pub fn enabled() -> bool {
    is_on(ENV_SPLIT)
}

fn number(var: &str) -> Option<u64> {
    std::env::var(var)
        .ok()?
        .trim()
        .parse()
        .ok()
        .filter(|n| *n > 0)
}

/// The settings for `partition`. Retention limits follow later, through
/// [`ReadStore::set_split_limits`].
pub fn config(partition: u64) -> SplitConfig {
    let default = SplitConfig::default();
    SplitConfig {
        partition,
        segment_bytes: number(ENV_SEGMENT_MB)
            .map_or(default.segment_bytes, |mb| mb.saturating_mul(1 << 20)),
        segment_instances: number(ENV_SEGMENT_INSTANCES).unwrap_or(default.segment_instances),
        accept_loss: is_on(ENV_ACCEPT_LOSS),
        ..default
    }
}

/// Opens the read-model shard of `partition`. `log` is the part of its journal
/// that exists. `reserve` bytes of `free_space` stay free of history.
pub fn open_store(
    path: Option<&Path>,
    partition: u64,
    log: Option<LogRange>,
    reserve: u64,
    free_space: FreeSpace,
) -> Result<ReadStore, HistoryError> {
    if !enabled() {
        return Ok(ReadStore::open(path)?);
    }
    let (Some(path), Some(log)) = (path, log) else {
        return Err(HistoryError::Blocked(format!(
            "{ENV_SPLIT} needs a read model on disk and the segmented journal"
        )));
    };
    ReadStore::open_split(path, config(partition), log, reserve, free_space)
}
