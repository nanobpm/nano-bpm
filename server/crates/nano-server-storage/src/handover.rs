//! The durable `handover.json` of a planned go-live (ADR 0074 section 5,
//! #4333), and the rules on which node may serve a data directory.
//!
//! Each side keeps one record in its own data directory. The source's
//! [`Record::Fenced`] is the commit point of the handover: once it is durable
//! the source never leads again without an operator's rollback. The standby
//! leads only after it recorded the source's proof of that fence. The phases
//! and their transitions are the kernel in `nano-server-runtime`'s
//! `takeover` module; this file is what survives a crash.

use std::fmt;
use std::fs;
use std::io;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use crate::basecopy_transfer::{write_atomic, write_atomic_with};

/// The record's file name in the data directory.
pub const HANDOVER_NAME: &str = "handover.json";

/// The source's list of every drain attempt it ended unfenced ([`note_abort`]).
pub const ABORTS_NAME: &str = "handover-aborts.json";

/// Enables the test hooks of the base copy, the handover, an observer's
/// promotion marker and a voter's adoption record (`1` or `true`).
pub const DEBUG_ENV: &str = "NANOBPMN_DEBUG_BASE_COPY";
/// Test hook, honoured only with [`DEBUG_ENV`]: the named point is where the
/// process is killed, or where the named fault happens.
pub const CRASH_ENV: &str = "NANOBPMN_DEBUG_HANDOVER_CRASH";

/// Whether [`DEBUG_ENV`] enables the test hooks.
pub fn debug_enabled() -> bool {
    std::env::var(DEBUG_ENV).is_ok_and(|v| matches!(v.trim(), "1" | "true"))
}

/// Whether the test hook names the point `at`.
pub fn hooked(at: &str) -> bool {
    debug_enabled() && std::env::var(CRASH_ENV).is_ok_and(|v| v == at)
}

/// Kills this process, as a crash would, when the test hook names `at`
/// ([`hooked`]): the real-process tests stop the node or `standby attach` at a
/// deterministic point, then run it again. Does nothing otherwise.
pub fn crash_point(at: &str) {
    if hooked(at) {
        eprintln!("nanobpm: {CRASH_ENV}={at}");
        #[cfg(unix)]
        // SAFETY: signals this process only; no memory is involved.
        if unsafe { libc::kill(libc::getpid(), libc::SIGKILL) } == 0 {
            // `kill` can return before the signal stops this thread. Wait for
            // it: running on would let the `abort` below win, and the process
            // would die of SIGABRT instead (#4231).
            loop {
                std::thread::park();
            }
        }
        #[cfg(windows)]
        // SAFETY: ends this process only; no memory is involved. This is what
        // `Child::kill` does to it, with the same exit code. An `abort` would
        // look like a real crash to the tests, which fail on one (#4891).
        unsafe {
            use windows_sys::Win32::System::Threading::{GetCurrentProcess, TerminateProcess};
            TerminateProcess(GetCurrentProcess(), 1);
        }
        // The kill failed: a defect, so end as a crash.
        std::process::abort();
    }
}

/// What both sides name when they speak of one drain: a random id that no
/// other drain reuses, the fence position `F`, and the standby it is for.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Ticket {
    /// The source's drain attempt. A later drain gets another one, so an
    /// acknowledgement of an aborted attempt never fences.
    pub attempt: String,
    /// The number of journal events at the fence, `F`.
    pub position: u64,
    /// The standby the fence is for; no other node may lead on it.
    pub standby_id: String,
    /// The source's last document change at the fence, when it keeps a local
    /// document store (#4548); the standby holds every change up to it. After
    /// a takeover without the source, the last one the standby recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub documents: Option<u64>,
}

/// A data directory's place in a handover.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Record {
    /// Source: fenced at `ticket.position` for `ticket.standby_id`.
    Fenced {
        ticket: Ticket,
        /// Where clients find the new leader.
        new_leader: String,
        /// See [`Record::took_over`].
        #[serde(default)]
        took_over: bool,
        /// See [`Record::took_documents`]: kept from the record before, since
        /// `ticket` is of a later handover in which this was the source.
        #[serde(default)]
        took_documents: bool,
    },
    /// Standby: applied and synced through `F`; does not know of a fence.
    Applied { ticket: Ticket, new_leader: String },
    /// Standby: holds the source's reply that it is fenced for this ticket.
    FenceProof { ticket: Ticket },
    /// Standby: leads from `F` on.
    Leading {
        ticket: Ticket,
        /// The operator confirmed the source is stopped; no fence was proved.
        source_unreachable: bool,
        /// It handed out a job under a soft lock, which the journal does not
        /// show: a rollback would let the source hand it out again. A document
        /// change sets it too, see `documents_changed`.
        #[serde(default)]
        activated: bool,
        /// It stored, deleted or expired a document (#4548), which the journal
        /// does not show either: a rollback would undo that. A release from
        /// before this field ignores and drops it, so `activated`, which that
        /// release honours, is always set with it ([`note_document_change`]).
        #[serde(default)]
        documents_changed: bool,
    },
    /// Former standby: gave the lead back before it wrote anything.
    RolledBack { ticket: Ticket },
    /// Source: leads again after the rollback of this ticket.
    Resumed {
        ticket: Ticket,
        /// See [`Record::took_over`].
        #[serde(default)]
        took_over: bool,
        /// See [`Record::took_documents`]: kept from the record before, since
        /// `ticket` is of a later handover in which this was the source.
        #[serde(default)]
        took_documents: bool,
    },
}

impl Record {
    /// The ticket of the handover this record is about.
    pub fn ticket(&self) -> &Ticket {
        match self {
            Self::Fenced { ticket, .. }
            | Self::Applied { ticket, .. }
            | Self::FenceProof { ticket }
            | Self::Leading { ticket, .. }
            | Self::RolledBack { ticket }
            | Self::Resumed { ticket, .. } => ticket,
        }
    }

    /// Whether this directory took a local document store over, or is about to
    /// (#4548): it must then serve exactly that store, also when its directory
    /// is gone.
    pub fn took_documents(&self) -> bool {
        match self {
            Self::Fenced { took_documents, .. } | Self::Resumed { took_documents, .. } => {
                *took_documents
            }
            Self::Applied { ticket, .. }
            | Self::FenceProof { ticket }
            | Self::Leading { ticket, .. }
            | Self::RolledBack { ticket } => ticket.documents.is_some(),
        }
    }

    /// Whether this directory once took over from a source. It then holds a
    /// base copy's stores for good, also after it handed over in turn or got
    /// the lead back, and opens only as those
    /// ([`crate::basecopy::check_layout`]). A directory that was only ever a
    /// source may keep its stores elsewhere.
    pub fn took_over(&self) -> bool {
        match self {
            Self::Leading { .. } | Self::RolledBack { .. } => true,
            Self::Fenced { took_over, .. } | Self::Resumed { took_over, .. } => *took_over,
            Self::Applied { .. } | Self::FenceProof { .. } => false,
        }
    }
}

impl fmt::Display for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fenced { new_leader, .. } => {
                write!(f, "it handed over to {new_leader} and is fenced")
            }
            Self::Applied { .. } => write!(f, "it waits for its source's fence"),
            Self::FenceProof { .. } => write!(f, "its go-live is not finished"),
            Self::Leading { .. } => write!(f, "it leads after a go-live"),
            Self::RolledBack { .. } => write!(f, "it gave the lead back to its source"),
            Self::Resumed { .. } => write!(f, "it leads again after a rollback"),
        }
    }
}

/// Whether a node may serve a directory with this record; `attached` is
/// whether it holds a standby's attach record. The reason otherwise.
pub fn may_serve(record: Option<&Record>, attached: bool) -> Result<(), String> {
    match record {
        Some(Record::Leading { .. }) => Ok(()),
        // Neither is ever a standby's directory.
        Some(Record::Resumed { .. }) | None if !attached => Ok(()),
        Some(Record::Resumed { .. }) | None => Err(
            "this is an attached standby whose source may still lead; run `standby go-live` first"
                .into(),
        ),
        Some(r @ (Record::Applied { .. } | Record::FenceProof { .. })) => {
            Err(format!("{r}; run `standby go-live` again"))
        }
        Some(r @ (Record::Fenced { .. } | Record::RolledBack { .. })) => {
            Err(format!("{r}; it must not serve"))
        }
    }
}

/// The record in `dir`, `None` when there is none. A record that cannot be
/// read is an error, never "no handover": it may be a fence.
pub fn load(dir: &Path) -> io::Result<Option<Record>> {
    match fs::read(dir.join(HANDOVER_NAME)) {
        Ok(raw) => serde_json::from_slice(&raw).map(Some).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{}: {e}", dir.join(HANDOVER_NAME).display()),
            )
        }),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// [`load`] for a caller that acts on the record: a record that is read may
/// still be in the page cache only (its writer died, or failed, between the
/// rename and the directory sync), and a power loss would take it back. It is
/// made durable first; an error means it must not be acted on. The caller
/// holds the data-directory lock.
pub fn load_settled(dir: &Path) -> io::Result<Option<Record>> {
    let record = load(dir)?;
    if let Some(record) = &record {
        store(dir, record)?;
    }
    Ok(record)
}

/// Whether this platform can hand over at all. A record is a proof only if a
/// power loss cannot take its rename back, and only Unix has a directory sync
/// for that. Every command that writes a record for the other side asks here
/// first, before it pauses or changes anything.
pub fn check_platform() -> io::Result<()> {
    if cfg!(unix) && !hooked("handover-platform") {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "a go-live or its rollback is not supported on this platform: it cannot make the \
         handover record durable, so a power loss could give two leaders",
    ))
}

/// Durably replaces the record in `dir` (see [`check_platform`]). After an
/// error the old or the new record may be the one on disk: the caller must
/// allow for both.
pub fn store(dir: &Path, record: &Record) -> io::Result<()> {
    let raw = serde_json::to_vec_pretty(record).map_err(io::Error::other)?;
    write_atomic_with(dir, HANDOVER_NAME, &raw, || {
        crash_point("handover-renamed");
        if hooked("handover-unsynced") {
            return Err(io::Error::other("test hook: the directory sync failed"));
        }
        Ok(())
    })
}

/// Held while a serving node replaces its record: a job activation, a document
/// change and a fence come from different threads, and none may undo another.
static REPLACING: Mutex<()> = Mutex::new(());

fn replacing() -> MutexGuard<'static, ()> {
    REPLACING.lock().unwrap_or_else(|e| e.into_inner())
}

/// Durably fences the source in `dir` for `ticket`, and returns the record.
/// After an error the fence may be on disk (see [`store`]).
pub fn fence(dir: &Path, ticket: Ticket, new_leader: String) -> io::Result<Record> {
    let _one = replacing();
    let previous = load(dir)?;
    let record = Record::Fenced {
        ticket,
        new_leader,
        took_over: previous.as_ref().is_some_and(Record::took_over),
        took_documents: previous.as_ref().is_some_and(Record::took_documents),
    };
    store(dir, &record)?;
    Ok(record)
}

/// Durably notes on a leader after a go-live that it hands out jobs under
/// soft locks, which are not journaled. A no-op on any other directory.
pub fn note_activation(dir: &Path) -> io::Result<()> {
    note_on_leader(dir, |record| match record {
        Record::Leading { activated, .. } => !std::mem::replace(activated, true),
        _ => false,
    })
}

/// Durably notes on a leader after a go-live that it changes a document, which
/// is not journaled (#4548). A no-op on any other directory. `activated` is
/// set too: it makes the rollback of an older release refuse as well.
pub fn note_document_change(dir: &Path) -> io::Result<()> {
    note_on_leader(dir, |record| match record {
        Record::Leading {
            activated,
            documents_changed,
            ..
        } => {
            let noted = *activated && *documents_changed;
            (*activated, *documents_changed) = (true, true);
            !noted
        }
        _ => false,
    })
}

/// Stores the record in `dir` again when `mark` changed it.
fn note_on_leader(dir: &Path, mark: impl FnOnce(&mut Record) -> bool) -> io::Result<()> {
    let _one = replacing();
    if let Some(mut record) = load_settled(dir)?
        && mark(&mut record)
    {
        store(dir, &record)?;
    }
    Ok(())
}

/// Every drain attempt this data directory ended unfenced as a source.
fn aborts(dir: &Path) -> io::Result<Vec<String>> {
    match fs::read(dir.join(ABORTS_NAME)) {
        Ok(raw) => serde_json::from_slice(&raw)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{ABORTS_NAME}: {e}"))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}

/// Durably lists a drain attempt that ended and can never be fenced. Only the
/// process that ran the drain knows that, and calls this one at a time.
pub fn note_abort(dir: &Path, attempt: &str) -> io::Result<()> {
    let mut all = aborts(dir)?;
    all.push(attempt.to_owned());
    let raw = serde_json::to_vec(&all).map_err(io::Error::other)?;
    write_atomic(dir, ABORTS_NAME, &raw)
}

/// Whether the drain `attempt` is known to have ended unfenced. An abort is
/// final, so this holds in every copy of the directory too. The absence of a
/// fence proves nothing: a backup taken before the fence has none either.
pub fn aborted(dir: &Path, attempt: &str) -> io::Result<bool> {
    Ok(aborts(dir)?.iter().any(|a| a == attempt))
}

/// The writer lock's file name in a history archive directory.
pub const ARCHIVE_LOCK_NAME: &str = ".nano-writer.lock";

/// Takes a history archive directory for the returned file's lifetime. A
/// single node excludes every other; the members of one cluster share it with
/// each other only. `WouldBlock` when another node holds it.
pub fn lock_archive(dir: &Path, exclusive: bool) -> io::Result<fs::File> {
    fs::create_dir_all(dir)?;
    let path = dir.join(ARCHIVE_LOCK_NAME);
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    let locked = if exclusive {
        file.try_lock()
    } else {
        file.try_lock_shared()
    };
    match locked {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!(
                "another node writes to {} (lock {}); two nodes never share one archive",
                dir.display(),
                path.display()
            ),
        )),
        Err(fs::TryLockError::Error(e)) => Err(e),
    }
}

/// Durably removes an [`Record::Applied`] whose attempt the source aborted, so
/// the standby follows the tail again. Any other record stays.
pub fn forget_applied(dir: &Path) -> io::Result<()> {
    if matches!(load(dir)?, Some(Record::Applied { .. })) {
        fs::remove_file(dir.join(HANDOVER_NAME))?;
        crate::durable_fs::sync_dir(dir)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::basecopy::tests::temp_dir;

    #[test]
    fn an_archive_has_one_single_node_writer() {
        let dir = temp_dir("archive-lock");
        let one = lock_archive(&dir, true).unwrap();
        for exclusive in [true, false] {
            let e = lock_archive(&dir, exclusive).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::WouldBlock);
        }
        drop(one);
        let _member = lock_archive(&dir, false).unwrap();
        let _other = lock_archive(&dir, false).unwrap();
        assert!(lock_archive(&dir, true).is_err());
    }

    fn records() -> Vec<(Record, bool)> {
        let ticket = Ticket {
            attempt: "a".into(),
            position: 7,
            standby_id: "s".into(),
            documents: None,
        };
        let t = || ticket.clone();
        let new_leader = String::from("http://new.example.com");
        vec![
            (
                Record::Fenced {
                    ticket: t(),
                    new_leader: new_leader.clone(),
                    took_over: false,
                    took_documents: false,
                },
                false,
            ),
            (
                Record::Applied {
                    ticket: t(),
                    new_leader,
                },
                false,
            ),
            (Record::FenceProof { ticket: t() }, false),
            (
                Record::Leading {
                    ticket: t(),
                    source_unreachable: false,
                    activated: false,
                    documents_changed: false,
                },
                true,
            ),
            (Record::RolledBack { ticket: t() }, false),
            (
                Record::Resumed {
                    ticket: t(),
                    took_over: true,
                    took_documents: false,
                },
                true,
            ),
        ]
    }

    #[test]
    fn only_a_leader_serves_and_records_survive() {
        let dir = temp_dir("handover");
        fs::create_dir_all(&dir).unwrap();
        assert_eq!(load(&dir).unwrap(), None);
        assert!(may_serve(None, false).is_ok());
        assert!(may_serve(None, true).is_err(), "an attached standby");
        for (record, serves) in records() {
            store(&dir, &record).unwrap();
            let back = load(&dir).unwrap();
            assert_eq!(back.as_ref(), Some(&record));
            assert_eq!(may_serve(back.as_ref(), false).is_ok(), serves, "{record}");
            forget_applied(&dir).unwrap();
            assert_eq!(
                load(&dir).unwrap().is_none(),
                matches!(record, Record::Applied { .. })
            );
        }
    }

    /// A fence keeps what the record before it said about the stores, however
    /// often the lead moves on and comes back.
    #[test]
    fn a_fence_keeps_that_the_directory_took_over() {
        let dir = temp_dir("took-over");
        fs::create_dir_all(&dir).unwrap();
        let ticket = Ticket {
            attempt: "a".into(),
            position: 7,
            standby_id: "s".into(),
            documents: None,
        };
        let fenced = || fence(&dir, ticket.clone(), "http://new.example.com".into()).unwrap();
        let resumed = |took_over| Record::Resumed {
            ticket: ticket.clone(),
            took_over,
            took_documents: false,
        };
        assert!(!fenced().took_over(), "never a standby");
        store(&dir, &resumed(false)).unwrap();
        assert!(!fenced().took_over());
        let leading = Record::Leading {
            ticket: ticket.clone(),
            source_unreachable: false,
            activated: false,
            documents_changed: false,
        };
        store(&dir, &leading).unwrap();
        assert!(fenced().took_over());
        assert!(fenced().took_over(), "written again");
        store(&dir, &resumed(true)).unwrap();
        assert!(fenced().took_over());
        assert_eq!(load(&dir).unwrap(), Some(fenced()));
    }

    /// Neither note undoes the other, and only a leader takes one.
    #[test]
    fn a_leader_notes_what_its_journal_does_not_show() {
        let dir = temp_dir("notes");
        fs::create_dir_all(&dir).unwrap();
        note_document_change(&dir).unwrap();
        assert_eq!(load(&dir).unwrap(), None);
        for (record, _) in records() {
            store(&dir, &record).unwrap();
            std::thread::scope(|s| {
                s.spawn(|| note_document_change(&dir).unwrap());
                s.spawn(|| note_activation(&dir).unwrap());
            });
            let back = load(&dir).unwrap().unwrap();
            if let Record::Leading {
                activated,
                documents_changed,
                ..
            } = back
            {
                assert!(activated && documents_changed);
            } else {
                assert_eq!(back, record);
            }
        }
    }

    /// The rollback of a release that knows no document changes refuses after
    /// one, also once it wrote the record again without the field (#4548).
    #[test]
    fn an_older_release_honours_a_document_change() {
        /// `Record::Leading` as of https://github.com/nanobpm/nano-bpm/pull/4544.
        /// Frozen: never update it with the current one.
        #[derive(serde::Serialize, serde::Deserialize)]
        #[serde(tag = "state", rename_all = "snake_case")]
        enum Older {
            Leading {
                ticket: OlderTicket,
                source_unreachable: bool,
                #[serde(default)]
                activated: bool,
            },
        }
        #[derive(serde::Serialize, serde::Deserialize)]
        struct OlderTicket {
            attempt: String,
            position: u64,
            standby_id: String,
        }
        let dir = temp_dir("older-reader");
        fs::create_dir_all(&dir).unwrap();
        let leading = Record::Leading {
            ticket: Ticket {
                attempt: "a".into(),
                position: 7,
                standby_id: "s".into(),
                documents: Some(3),
            },
            source_unreachable: false,
            activated: false,
            documents_changed: false,
        };
        store(&dir, &leading).unwrap();
        note_document_change(&dir).unwrap();
        for read in ["as written", "rewritten by the older release"] {
            let raw = fs::read(dir.join(HANDOVER_NAME)).unwrap();
            let older: Older = serde_json::from_slice(&raw).unwrap();
            let Older::Leading { activated, .. } = &older;
            assert!(*activated, "{read}");
            fs::write(dir.join(HANDOVER_NAME), serde_json::to_vec(&older).unwrap()).unwrap();
        }
    }

    /// Records of a release that did not hand documents over still load.
    #[test]
    fn a_record_without_documents_loads() {
        let raw = r#"{"state":"leading","ticket":{"attempt":"a","position":7,"standby_id":"s"},
            "source_unreachable":false,"activated":true}"#;
        let Record::Leading {
            ticket,
            documents_changed,
            ..
        } = serde_json::from_str(raw).unwrap()
        else {
            panic!("a leader");
        };
        assert_eq!((ticket.documents, documents_changed), (None, false));
        assert!(
            !serde_json::to_string(&ticket)
                .unwrap()
                .contains("documents")
        );
    }

    #[test]
    fn only_a_recorded_abort_is_an_abort() {
        let (dir, other) = (temp_dir("aborts"), temp_dir("aborts-other"));
        for d in [&dir, &other] {
            fs::create_dir_all(d).unwrap();
        }
        note_abort(&dir, "a").unwrap();
        note_abort(&dir, "b").unwrap();
        assert!(aborted(&dir, "a").unwrap() && aborted(&dir, "b").unwrap());
        assert!(!aborted(&dir, "c").unwrap());
        assert!(!aborted(&other, "a").unwrap());
        fs::write(dir.join(ABORTS_NAME), b"[\"a").unwrap();
        assert!(aborted(&dir, "a").is_err(), "unreadable is not unknown");
        assert!(note_abort(&dir, "c").is_err());
    }

    #[test]
    fn an_unreadable_record_is_not_an_absent_one() {
        let dir = temp_dir("handover");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(HANDOVER_NAME), b"{\"state\":\"fen").unwrap();
        assert!(load(&dir).is_err());
        assert!(crate::basecopy_transfer::lock_data_dir_for_serving(&dir, || Ok(())).is_err());
    }
}
