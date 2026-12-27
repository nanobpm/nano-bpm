//! The standby source's durable state (ADR 0074 section 5, issue #4543):
//! the journal identity a standby is attached to, and the segment hold's
//! acknowledged position. Both live in the source's data directory, so a
//! source that crashed and restarted on the same directory keeps serving
//! the standby's tail instead of forcing a new base copy, while a source
//! started on another directory has another identity and refuses it.
//!
//! The file is written atomically after every hold change. A stale hold
//! is safe: an older acknowledged position only holds more, and a hold
//! whose records were compacted meanwhile is released on the first tail.
//!
//! The served position is different: it must never be stale, so it is on
//! disk **before** the records (or the base copy) it covers leave the
//! source. A power loss can take back records and projection times that
//! were already served: journal records are sent before their fsync in
//! `async` durability, and the read model's last commits are not synced.
//! What replaces them differs. So every boot compares the served position
//! with what survived, before anything is written over it
//! ([`check_continuity`]), and gives the journal a new identity when a
//! served position is gone.

use std::io;
use std::path::Path;

use nano_server_storage::basecopy_transfer::write_atomic;
use nano_server_storage::standby_attach::AttachInfo;
use nano_server_storage::standby_tail::SOURCE_STATE_NAME;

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
    /// The highest position any standby of this journal may hold, from a
    /// base copy or the tail. Required: a file without it proves nothing.
    pub(crate) served: u64,
    /// The hold to install again at boot, before the first compaction.
    #[serde(default)]
    pub(crate) hold: Option<DurableHold>,
    /// The release and configuration that served this journal. A source
    /// restarted with another one starts a new identity: following sends
    /// only tail requests, which never run the attach compatibility checks.
    #[serde(default)]
    pub(crate) attach: Option<AttachInfo>,
}

impl SourceState {
    /// A fresh identity with no hold, for a directory without state.
    pub(crate) fn fresh() -> Self {
        Self {
            journal: uuid::Uuid::new_v4().simple().to_string(),
            served: 0,
            hold: None,
            attach: None,
        }
    }

    /// Whether this identity may be kept by a source running as `local`:
    /// only when it was served by exactly the same release and
    /// configuration. Pure and total.
    pub(crate) fn served_by(&self, local: &AttachInfo) -> bool {
        self.attach.as_ref() == Some(local)
    }

    /// The state a source running as `local` boots with: this one when
    /// [`served_by`](Self::served_by) holds, else a fresh identity. Checked
    /// at every served position, 0 included: an empty source serves a valid
    /// base copy at position 0, so a standby may hold this identity although
    /// nothing was served (#4543 review).
    pub(crate) fn kept_at_boot(self, local: &AttachInfo) -> Self {
        if !self.served_by(local) {
            Self::fresh()
        } else {
            self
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
    write_atomic(dir, SOURCE_STATE_NAME, &raw)
}

/// Whether everything served up to `served` survived: the recovered journal
/// ends at `journal_head`, and the read model, before it catches up, at
/// `projected`. Pure and total.
/// A read model ahead of the journal is also a loss: recovery rebuilds it
/// from the surviving journal with new history timestamps, so a standby may
/// hold timestamps the source no longer has.
pub(crate) fn served_survived(served: u64, journal_head: u64, projected: u64) -> bool {
    served <= journal_head && served <= projected && projected <= journal_head
}

/// Checks the state of `dir` against what recovery found, and durably gives
/// the journal a new identity, with no hold, when a served position did not
/// survive or the state is unreadable. Must run at every boot before the
/// read model catches up and before any new write, also on a node that is no
/// standby source this time: both would hide the loss from the next boot. An
/// error means the old identity may still be on disk: do not serve.
pub(crate) fn check_continuity(dir: &Path, journal_head: u64, projected: u64) -> io::Result<()> {
    match load(dir) {
        Ok(None) => return Ok(()),
        Ok(Some(s)) if served_survived(s.served, journal_head, projected) => return Ok(()),
        Ok(Some(s)) => tracing::warn!(
            served = s.served,
            journal_head,
            projected,
            "records or projection times already served to a standby were lost; a new journal \
             identity is used and any standby must take a new base copy"
        ),
        Err(e) => tracing::warn!(
            "unreadable standby source state in {}: {e}; a new journal identity is used and \
             any standby must take a new base copy",
            dir.display()
        ),
    }
    store(dir, &SourceState::fresh())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_state_round_trips_and_a_missing_file_is_none() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(load(dir.path()).unwrap(), None);
        let mut state = SourceState::fresh();
        state.served = 50;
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
        std::fs::write(
            dir.path().join(SOURCE_STATE_NAME),
            br#"{"journal":" ","served":0}"#,
        )
        .unwrap();
        assert!(load(dir.path()).is_err());
        // No served position: nothing proves what a standby holds.
        std::fs::write(dir.path().join(SOURCE_STATE_NAME), br#"{"journal":"a"}"#).unwrap();
        assert!(load(dir.path()).is_err());
    }

    /// A served position the journal or the read model lost ends the
    /// identity durably, so writes that overtake it later cannot hide the
    /// loss; one that survived keeps the identity and the hold.
    #[test]
    fn a_lost_served_position_ends_the_identity() {
        for (journal_head, projected, kept) in [
            (100, 100, true),
            (120, 110, true),
            (99, 100, false),
            (100, 99, false),
            // Only the unserved journal suffix rolled back: the read model
            // is rebuilt with new timestamps, so the identity still ends.
            (100, 120, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = SourceState {
                journal: "old".into(),
                served: 100,
                hold: Some(DurableHold {
                    acked: 90,
                    released: false,
                }),
                attach: None,
            };
            store(dir.path(), &state).unwrap();
            check_continuity(dir.path(), journal_head, projected).unwrap();
            // The next boot, after new writes passed the served position.
            check_continuity(dir.path(), 500, 500).unwrap();
            let after = load(dir.path()).unwrap().unwrap();
            assert_eq!(after == state, kept, "{journal_head} {projected}");
            if !kept {
                assert_ne!(after.journal, "old");
                assert_eq!((after.served, after.hold), (0, None));
            }
        }
    }

    #[test]
    fn continuity_leaves_no_state_alone_and_replaces_an_unreadable_one() {
        let dir = tempfile::tempdir().unwrap();
        check_continuity(dir.path(), 0, 0).unwrap();
        assert_eq!(load(dir.path()).unwrap(), None);
        std::fs::write(dir.path().join(SOURCE_STATE_NAME), b"{not json").unwrap();
        check_continuity(dir.path(), 5, 5).unwrap();
        assert!(load(dir.path()).unwrap().is_some());
    }

    /// An identity is kept only by the release and configuration that
    /// served it: a newer release or another durability starts afresh.
    #[test]
    fn an_identity_is_kept_only_by_the_same_release_and_configuration() {
        let local = crate::standby::local_info();
        let mut state = SourceState::fresh();
        assert!(!state.served_by(&local), "no recorded configuration");
        state.attach = Some(local.clone());
        assert!(state.served_by(&local));
        let mut newer = local.clone();
        newer.release = "999.0.0".into();
        assert!(!state.served_by(&newer));
        let mut durability = local.clone();
        durability.durability = format!("{}-other", local.durability);
        assert!(!state.served_by(&durability));
    }

    /// #4543 review: a standby attached to an empty source holds a base copy
    /// at position 0. A source restarted with another configuration must
    /// start a new identity, so the standby is refused.
    #[test]
    fn a_position_zero_identity_is_not_kept_by_another_configuration() {
        let local = crate::standby::local_info();
        let mut state = SourceState::fresh();
        state.attach = Some(local.clone());
        assert_eq!(state.served, 0, "an empty source's base copy");
        let journal = state.journal.clone();
        assert_eq!(state.clone().kept_at_boot(&local).journal, journal);
        let mut other = local.clone();
        other.release = "999.0.0".into();
        assert_ne!(state.kept_at_boot(&other).journal, journal);
    }

    #[test]
    fn fresh_identities_differ() {
        assert_ne!(SourceState::fresh().journal, SourceState::fresh().journal);
    }
}
