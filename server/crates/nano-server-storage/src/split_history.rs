//! The switch for separate history files (ADR 0075, slice 1,
//! <https://github.com/nanobpm/nano-bpm/issues/4593>): its settings, and the
//! one place that opens a read-model shard with or without the split.
//!
//! Off by default. Reads answer from the read model and the history files
//! together, so the switch changes no search result.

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
/// How long completed history is kept
/// (<https://github.com/nanobpm/nano-bpm/issues/4770>).
pub const ENV_MAX_AGE: &str = "NANOBPMN_HISTORY_MAX_AGE";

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

/// The age limit in milliseconds, `None` when it is not set. An error says why
/// the server must not start with the setting: a limit that is not understood or
/// has no effect must not look like one that works.
pub fn max_age_ms() -> Result<Option<u64>, String> {
    match std::env::var(ENV_MAX_AGE) {
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(e) => Err(format!("{ENV_MAX_AGE}: {e}")),
        Ok(v) => check_max_age(&v, enabled()),
    }
}

fn check_max_age(value: &str, split: bool) -> Result<Option<u64>, String> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    let Some(ms) = parse_age(value) else {
        return Err(format!(
            "{ENV_MAX_AGE}={value} is not an age: use a whole number above 0 and a unit, \
             d, h, m or s, for example 30d"
        ));
    };
    if !split {
        return Err(format!(
            "{ENV_MAX_AGE} needs separate history files ({ENV_SPLIT}=1): without them there \
             is no age limit, and no history would be removed because of its age"
        ));
    }
    Ok(Some(ms))
}

fn parse_age(value: &str) -> Option<u64> {
    let unit = value.chars().last()?;
    let ms: u64 = match unit.to_ascii_lowercase() {
        'd' => 86_400_000,
        'h' => 3_600_000,
        'm' => 60_000,
        's' => 1_000,
        _ => return None,
    };
    let n = value.strip_suffix(unit)?.trim_end();
    if !n.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let age = n.parse::<u64>().ok()?.checked_mul(ms)?;
    (age > 0 && i64::try_from(age).is_ok()).then_some(age)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_age_limit_is_understood_or_refused() {
        let hour = 3_600_000;
        for (value, ms) in [
            ("30d", 30 * 24 * hour),
            (" 12 H ", 12 * hour),
            ("90m", hour + hour / 2),
            ("5s", 5_000),
        ] {
            assert_eq!(check_max_age(value, true), Ok(Some(ms)), "{value}");
            let why = check_max_age(value, false).unwrap_err();
            assert!(why.contains(ENV_SPLIT), "{why}");
        }
        for value in ["", "  "] {
            assert_eq!(check_max_age(value, false), Ok(None));
        }
        for value in [
            "30",
            "0d",
            "d",
            "-1d",
            "+1d",
            "1.5d",
            "30 days",
            "P30D",
            "30€",
            "off",
            "999999999999999d",
            "99999999999999999999d",
        ] {
            for split in [false, true] {
                let why = check_max_age(value, split).unwrap_err();
                assert!(why.contains("for example 30d"), "{value}: {why}");
            }
        }
    }
}
