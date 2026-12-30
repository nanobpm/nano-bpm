//! What a power loss leaves of `standby attach` and of the source's outbox
//! (#4438).
//!
//! The standby loses power after each sync of the attach in turn, from the
//! first of the pull to the last of the recovery. Only a sync changes what
//! is durable, so these are all the states that a power loss can leave here.
//! The source loses power as it replaces the copy in its outbox.

use nano_server_storage::basecopy::{self, BaseCopyError, IN_PROGRESS_NAME, RECOVERING_NAME};
use nano_server_storage::basecopy_transfer::check_attached;

use super::*;

const ARCHIVE: &str = "NANOBPMN_HISTORY_ARCHIVE_DIR";

/// A finished attach.
#[derive(Debug, PartialEq)]
struct Attached {
    /// The end of the journal.
    events: u64,
    /// The position and the number of instances of the read model.
    history: (u64, usize),
    engine: serde_json::Value,
}

/// Runs `check` on a plain copy of `dir`. The shim's pins are second hard
/// links, which it hides only from the server; and what this process wrote to
/// `dir` itself would not be recorded.
fn inspect<T>(dir: &Path, check: impl FnOnce(&Path) -> T) -> T {
    let copy = dir.with_extension("inspected");
    copy_dir(dir, &copy);
    let out = check(&copy);
    fs::remove_dir_all(&copy).unwrap();
    out
}

impl Hosts {
    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.internal)
    }

    /// Runs `standby attach` with the copied history archive in its place, so
    /// that the pull creates nested directories.
    fn try_attach(&self, env: &[(&str, &str)]) -> (i32, String, String) {
        let archive = self
            .standby_dir()
            .join("external")
            .join(basecopy::HISTORY_ARCHIVE_LABEL);
        let mut all = vec![(ARCHIVE, archive.to_str().unwrap())];
        all.extend_from_slice(env);
        run(self.command("attach", &[], &all))
    }

    /// The finished attach in the standby's directory.
    fn finished(&self, at: &str) -> Attached {
        inspect(&self.standby_dir(), |dir| self.finished_in(dir, at))
    }

    fn finished_in(&self, dir: &Path, at: &str) -> Attached {
        check_attached(dir, &self.url()).unwrap_or_else(|e| panic!("{at}: {e}"));
        let db = dir.join("read-model.sqlite");
        let instances: i64 = rusqlite::Connection::open(&db)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))
            .unwrap();
        let position = basecopy::exported_position(&db).unwrap();
        let (engine, recovery) = seglog::recover(dir).unwrap();
        Attached {
            events: recovery.total_events,
            history: (position, usize::try_from(instances).unwrap()),
            engine: serde_json::to_value(engine.snapshot()).unwrap(),
        }
    }

    /// The record of the root's durable entries.
    fn root_listing(&self) -> PathBuf {
        self.shadow.join("dirs").join(inode(&self.root))
    }

    /// Whether the name of the standby's directory itself is durable.
    fn standby_is_named(&self) -> bool {
        let entry = format!("d {} standby", inode(&self.standby_dir()));
        fs::read_to_string(self.root_listing()).is_ok_and(|all| all.lines().any(|l| l == entry))
    }

    /// Removes the standby's directory and its durable name, which the next
    /// one, that may get the same inode number, must not inherit.
    fn drop_standby(&self) {
        fs::remove_dir_all(self.standby_dir()).unwrap();
        let all = fs::read_to_string(self.root_listing()).unwrap();
        let others = all.lines().filter(|l| !l.ends_with(" standby"));
        let others: String = others.map(|l| format!("{l}\n")).collect();
        fs::write(self.root_listing(), others).unwrap();
    }
}

/// The most cuts that one test makes. Each runs up to two attaches, which
/// takes seconds on a busy machine, and a test has 180 s.
const MAX_CUTS: usize = 10;

/// Cuts the power after every `step`-th sync of `kind` of an attach, from the
/// `first` one until an attach ends without reaching the cut. After each cut
/// nothing half done is adoptable, the attach run again ends as an
/// uninterrupted one, and a finished attach survives one more power loss.
fn cut_syncs(kind: &str, first: usize, step: usize) {
    let hosts = Hosts::new(&format!("{kind}-{first}"));
    let archive = hosts.root.join("source-archive");
    let source = hosts.source(&[(ARCHIVE, archive.to_str().unwrap()), SEAL]);
    let mut acked = create_n(source.port, 5);
    acked.insert(create_large(source.port));
    acked.extend(create_n(source.port, 5));
    holds_all(source.port, &acked);
    let (code, _, err) = hosts.try_attach(&[]);
    assert_eq!(code, 0, "{err}");
    let whole = hosts.finished("uninterrupted");
    assert_eq!(whole.history, (whole.events, acked.len()));
    assert_eq!(lost_writes(&hosts.standby_dir(), &acked), BTreeSet::new());
    let dir = hosts.standby_dir();
    let external = dir.join("external").join(basecopy::HISTORY_ARCHIVE_LABEL);
    assert!(external.is_dir(), "the pull creates nested directories");
    hosts.drop_standby();

    let (mut in_pull, mut in_recovery) = (0, 0);
    for (made, n) in (first..).step_by(step).enumerate() {
        let cut = format!("{kind} * {n}");
        let (code, _, err) = hosts.try_attach(&[(CUT, &cut)]);
        if code == 0 {
            break;
        }
        assert_eq!(code, -1, "{cut}: {err}");
        hosts.was_cut(&cut);
        assert!(
            made < MAX_CUTS,
            "{cut}: more than {MAX_CUTS} cuts in one test (of {step}): \
             add a test to `cut_every_sync!`"
        );
        let named = hosts.standby_is_named();
        hosts.standby_loses_power();

        let pulled = !dir.join(IN_PROGRESS_NAME).exists() && dir.join(RECOVERING_NAME).exists();
        if dir.join(IN_PROGRESS_NAME).exists() {
            in_pull += 1;
            let check = inspect(&dir, |d| basecopy::startup_check(d, None));
            assert!(
                matches!(check, Err(BaseCopyError::Incomplete)),
                "{cut}: {check:?}"
            );
        } else if pulled {
            in_recovery += 1;
            assert!(
                named,
                "{cut}: the pull ended before its directory was durable"
            );
        }
        // The last cuts leave a finished attach, which is not run again.
        if check_attached(&dir, &hosts.url()).is_err() {
            let (code, _, err) = hosts.try_attach(&[]);
            assert_eq!(code, 0, "{cut}: the attach again: {err}");
            let moved_nothing = err.contains("pulled (0 bytes this run");
            assert!(moved_nothing || !pulled, "{cut}: bytes moved again: {err}");
        }
        assert_eq!(hosts.finished(&cut), whole, "{cut}");
        hosts.standby_loses_power();
        assert_eq!(hosts.finished(&cut), whole, "{cut}: after it finished");
        hosts.drop_standby();
    }
    assert!(in_pull > 1 && in_recovery > 1, "{in_pull}, {in_recovery}");
}

/// Deals the syncs of one kind out to the tests listed, in turn, so that they
/// cut every sync between them and each has the whole time limit of a test.
macro_rules! cut_every_sync {
    ($name:ident: $kind:literal, $($test:ident),+) => {
        mod $name {
            const TESTS: &[&str] = &[$(stringify!($test)),+];
            $(
                #[test]
                fn $test() {
                    let at = TESTS.iter().position(|t| *t == stringify!($test));
                    super::cut_syncs($kind, at.unwrap() + 1, TESTS.len());
                }
            )+
        }
    };
}

cut_every_sync!(power_lost_after_each_file_sync_of_an_attach: "file-after", first, second, third);

cut_every_sync!(
    power_lost_after_each_directory_sync_of_an_attach: "name-after",
    first, second, third, fourth
);

/// The control: a finished attach whose directory syncs lied does not survive.
#[test]
fn an_attach_whose_directory_syncs_lie_is_lost() {
    let hosts = Hosts::new("attach-lie");
    let source = hosts.source(&[]);
    create_n(source.port, 5);
    let (code, _, err) = hosts.try_attach(&[("PL_LIE", "journal.jsonl")]);
    assert_eq!(code, 0, "{err}");
    hosts.finished("before the power loss");
    hosts.standby_loses_power();
    assert!(check_attached(&hosts.standby_dir(), &hosts.url()).is_err());
}

/// A restarted source, with a finished copy in its outbox that it will not
/// hand out again, and no standby.
fn stale_outbox(tag: &str, env: &[(&str, &str)]) -> (Hosts, Node, BTreeSet<String>) {
    let (hosts, mut source, acked) = Hosts::attached(tag, &[]);
    holds_all(source.port, &acked);
    source.kill();
    hosts.drop_standby();
    hosts.forget_changes();
    let source = hosts.source(env);
    (hosts, source, acked)
}

/// Cuts the power of the source at `cut`, as it removes the stale copy or
/// writes the new one. A manifest without the marker is then a whole copy,
/// and the source started again takes a new copy that attaches.
fn cut_outbox(cut: &str) {
    let (hosts, mut source, acked) = stale_outbox("outbox", &[(CUT, cut)]);
    let (code, _, err) = hosts.try_attach(&[]);
    assert_ne!(code, 0, "{cut}: attached to a dead source: {err}");
    source.died();
    hosts.was_cut(cut);
    hosts.both_lose_power();
    let outbox = hosts.root.join("outbox");
    if outbox.join(MANIFEST_NAME).exists() && !outbox.join(IN_PROGRESS_NAME).exists() {
        inspect(&outbox, basecopy::verify_base_copy).unwrap_or_else(|e| panic!("{cut}: {e}"));
    }
    let _source = hosts.source(&[]);
    let (code, _, err) = hosts.try_attach(&[]);
    assert_eq!(code, 0, "{cut}: {err}");
    let done = hosts.finished(cut);
    assert_eq!(done.history, (done.events, acked.len()), "{cut}");
    assert_eq!(lost_writes(&hosts.standby_dir(), &acked), BTreeSet::new());
}

/// One test for each cut of the outbox.
macro_rules! cut_outbox_at {
    ($($name:ident: $step:literal $file:expr, $n:literal;)+) => {
        $(#[test]
        fn $name() {
            cut_outbox(&format!("{} {} {}", $step, $file, $n));
        })+
    };
}

// The marker is written, removed, written for the new copy, and removed again;
// the manifest is removed and written.
cut_outbox_at! {
    before_the_stale_outbox_is_marked: "name-before" IN_PROGRESS_NAME, 1;
    after_the_stale_outbox_is_marked: "name-after" IN_PROGRESS_NAME, 1;
    before_the_stale_outbox_is_emptied: "name-before" MANIFEST_NAME, 1;
    after_the_stale_outbox_is_emptied: "name-after" MANIFEST_NAME, 1;
    before_the_stale_outbox_is_unmarked: "name-before" IN_PROGRESS_NAME, 2;
    after_the_stale_outbox_is_unmarked: "name-after" IN_PROGRESS_NAME, 2;
    before_the_new_copy_is_marked: "name-before" IN_PROGRESS_NAME, 3;
    after_the_new_copy_is_marked: "name-after" IN_PROGRESS_NAME, 3;
    before_the_new_manifest_is_named: "name-before" MANIFEST_NAME, 2;
    after_the_new_manifest_is_named: "name-after" MANIFEST_NAME, 2;
    before_the_new_copy_is_unmarked: "name-before" IN_PROGRESS_NAME, 4;
    after_the_new_copy_is_unmarked: "name-after" IN_PROGRESS_NAME, 4;
}

/// The cuts above count the writes of the source. A new one changes these
/// numbers, and needs its own cut.
#[test]
fn every_outbox_write_is_cut() {
    let (hosts, source, _) = stale_outbox("outbox-census", &[]);
    let (code, _, err) = hosts.try_attach(&[("LD_PRELOAD", "")]);
    assert_eq!(code, 0, "{err}");
    drop(source);
    assert_eq!(hosts.durable_changes(IN_PROGRESS_NAME), 4);
    assert_eq!(hosts.durable_changes(MANIFEST_NAME), 2);
}
