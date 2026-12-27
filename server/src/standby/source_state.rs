//! The standby source's durable state (ADR 0074 section 5, issue #4543):
//! the journal identity a standby is attached to, and the segment hold's
//! acknowledged position. Both live in the source's data directory, so a
//! source that crashed and restarted on the same directory keeps serving
//! the standby's tail instead of forcing a new base copy, while a source
//! started on another directory has another identity and refuses it.
//!
//! The file is written atomically after every hold change. A stale file
//! is safe: an older acknowledged position only holds more, and a hold
//! whose records were compacted meanwhile is released on the first tail.

use std::io;
use std::io::Write;
use std::path::Path;

use nano_server_storage::standby_tail::{SOURCE_STATE_NAME, SOURCE_STATE_STAGING_NAME};

/// The hold as kept on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct DurableHold {
    pub(crate) acked: u64,
    pub(crate) released: bool,
}

/// The whole file.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct SourceState {
    /// The journal identity standbys present on every tail request.
    pub(crate) journal: String,
    /// The hold to install again at boot, before the first compaction.
    #[serde(default)]
    pub(crate) hold: Option<DurableHold>,
}

impl SourceState {
    /// A fresh identity with no hold, for a directory without state.
    pub(crate) fn fresh() -> Self {
        Self {
            journal: uuid::Uuid::new_v4().simple().to_string(),
            hold: None,
        }
    }
}

/// Reads the state of `dir`: `Ok(None)` when there is none yet. An
/// unreadable file is an error: the caller starts a new identity, so no
/// standby follows a journal it cannot prove is its own.
pub(crate) fn load(dir: &Path) -> io::Result<Option<SourceState>> {
    let raw = match std::fs::read(dir.join(SOURCE_STATE_NAME)) {
        Ok(raw) => raw,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let state: SourceState = serde_json::from_slice(&raw).map_err(io::Error::other)?;
    if state.journal.trim().is_empty() {
        return Err(io::Error::other("empty journal identity"));
    }
    Ok(Some(state))
}

/// Writes the state of `dir` atomically and durably.
pub(crate) fn store(dir: &Path, state: &SourceState) -> io::Result<()> {
    let raw = serde_json::to_vec(state).map_err(io::Error::other)?;
    let tmp = dir.join(SOURCE_STATE_STAGING_NAME);
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&raw)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, dir.join(SOURCE_STATE_NAME))?;
    std::fs::File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_state_round_trips_and_a_missing_file_is_none() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(load(dir.path()).unwrap(), None);
        let mut state = SourceState::fresh();
        state.hold = Some(DurableHold {
            acked: 42,
            released: false,
        });
        store(dir.path(), &state).unwrap();
        assert_eq!(load(dir.path()).unwrap(), Some(state));
    }

    #[test]
    fn a_corrupt_file_is_an_error_not_a_fresh_state() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(SOURCE_STATE_NAME), b"{not json").unwrap();
        assert!(load(dir.path()).is_err());
        std::fs::write(dir.path().join(SOURCE_STATE_NAME), br#"{"journal":" "}"#).unwrap();
        assert!(load(dir.path()).is_err());
    }

    #[test]
    fn fresh_identities_differ() {
        assert_ne!(SourceState::fresh().journal, SourceState::fresh().journal);
    }
}
