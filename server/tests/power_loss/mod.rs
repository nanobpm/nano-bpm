//! What a power loss leaves of a go-live or its rollback (#4553).
//!
//! The real server and the real `standby` commands run with `shim.c`
//! preloaded. It records every file and directory sync below the pair's root
//! and kills the process at a chosen one. The test then replaces the data
//! directory by what was synced: file contents as of their last sync, names as
//! of their directory's last sync, and nothing else. This is stricter than the
//! usual file systems, which may also keep more. The kill tests of
//! `standby_go_live/crash.rs` cover the other extreme, where everything written is
//! kept.
//!
//! Each write of `handover.json` and `handover-aborts.json` is cut before the
//! file sync, between the rename and the directory sync, and after the
//! directory sync. [`every_handover_write_is_cut`] and
//! [`every_write_of_an_aborted_go_live_is_cut`] fail when a new write has no
//! cut here. [`attach`] does the same for the base copy (#4438).

mod attach;
mod compaction;

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use nano_server_storage::basecopy::MANIFEST_NAME;
use nano_server_storage::handover::{ABORTS_NAME, HANDOVER_NAME, Record};
use nano_server_storage::seglog;

use crate::server_guard::ServerGuard;
use crate::standby_go_live::crash::finish_go_live;
use crate::standby_go_live::harness::*;

/// The three moments of one durable write, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Moment {
    /// Before the file sync.
    Written,
    /// Between the rename (or removal) and the directory sync.
    Renamed,
    /// After the directory sync.
    Durable,
}
use Moment::{Durable, Renamed, Written};

/// One test for each moment of a write (or of a removal, which syncs no file),
/// so that each has the whole time limit of a test.
macro_rules! cut_at_each_moment {
    ($(#[$doc:meta])* $name:ident: $run:expr) => {
        cut_at_each_moment!($(#[$doc])* $name: $run, written Written, renamed Renamed, durable Durable);
    };
    ($(#[$doc:meta])* $name:ident: $run:expr, $($test:ident $moment:ident),+) => {
        $(#[$doc])*
        mod $name {
            use super::*;
            $(
                #[test]
                fn $test() {
                    ($run)($moment);
                }
            )+
        }
    };
}

impl Moment {
    /// The cut in the `n`-th write of `name` by one process.
    fn cut(self, name: &str, n: usize) -> String {
        match self {
            Written => format!("file-before {name}.tmp {n}"),
            Renamed => format!("name-before {name} {n}"),
            Durable => format!("name-after {name} {n}"),
        }
    }

    fn durable(self) -> bool {
        self == Durable
    }
}

const CUT: &str = "PL_CUT";
/// The smallest segment size; one [`create_large`] fills it.
const SEAL: (&str, &str) = ("NANOBPMN_JOURNAL_SEGMENT_BYTES", "1048576");
const DRAIN: (&str, &str) = (DRAIN_TIMEOUT, "3000");

/// A [`Pair`] on two hosts that can lose power.
struct Hosts {
    pair: Pair,
    shadow: PathBuf,
}

impl std::ops::Deref for Hosts {
    type Target = Pair;
    fn deref(&self) -> &Pair {
        &self.pair
    }
}

/// Creates one instance that fills a journal segment under [`SEAL`].
fn create_large(port: u16) -> String {
    let body = serde_json::json!({
        "processDefinitionId": "demo",
        "variables": { "large": "x".repeat(1_200_000) },
    });
    let (status, raw) = request(port, "POST", "/v2/process-instances", &body.to_string()).unwrap();
    assert_eq!(status, 200, "{raw}");
    json(&raw)["processInstanceKey"].as_str().unwrap().into()
}

/// Whether the journal in `dir` has a sealed segment.
fn has_sealed(dir: &Path) -> bool {
    has_file(dir, "journal.seg.")
}

/// Whether the journal in `dir` has a compacted segment in its cold archive.
fn has_archived(dir: &Path) -> bool {
    has_file(dir, "journal.cold.")
}

fn has_file(dir: &Path, prefix: &str) -> bool {
    tree(dir).keys().any(|p| {
        let name = p.file_name().unwrap().to_string_lossy();
        name.starts_with(prefix)
    })
}

/// Those of `acked` that the journal in `dir` does not recover.
fn lost_writes(dir: &Path, acked: &BTreeSet<String>) -> BTreeSet<String> {
    let (engine, _) = recover_copy(dir);
    let lost = |k: &&String| engine.instance(k.parse().unwrap()).is_none();
    acked.iter().filter(lost).cloned().collect()
}

fn inode(path: &Path) -> String {
    fs::symlink_metadata(path).unwrap().ino().to_string()
}

impl Hosts {
    fn new(tag: &str) -> Self {
        let mut pair = Pair::new(&format!("power-{tag}"));
        // The shim compares the paths the kernel reports.
        pair.root = pair.root.canonicalize().unwrap();
        let shadow = pair.root.join("shadow");
        for dir in ["data", "dirs", "pins"] {
            fs::create_dir_all(shadow.join(dir)).unwrap();
        }
        let (source, lib) = (shadow.join("shim.c"), shadow.join("shim.so"));
        fs::write(&source, include_str!("shim.c")).unwrap();
        let built = Command::new("cc")
            .args(["-shared", "-fPIC", "-Wall", "-Wextra", "-Werror", "-O1"])
            .arg("-o")
            .args([&lib, &source])
            .args(["-ldl", "-pthread"])
            .output()
            .expect("run cc");
        assert!(
            built.status.success(),
            "{}",
            String::from_utf8_lossy(&built.stderr)
        );
        let text = |p: &Path| p.to_str().unwrap().to_string();
        pair.env = vec![
            ("LD_PRELOAD".into(), text(&lib)),
            ("PL_ROOT".into(), text(&pair.root)),
            ("PL_SHADOW".into(), text(&shadow)),
        ];
        Self { pair, shadow }
    }

    /// A source with acknowledged writes before and after the attach.
    fn attached(tag: &str, source_env: &[(&str, &str)]) -> (Self, Node, BTreeSet<String>) {
        let hosts = Self::new(tag);
        let source = hosts.source(source_env);
        let mut acked = create_n(source.port, 5);
        hosts.attach();
        acked.extend(create_n(source.port, 5));
        (hosts, source, acked)
    }

    /// After a go-live, with both nodes stopped.
    fn gone_live(tag: &str) -> (Self, BTreeSet<String>) {
        let (hosts, mut source, acked) = Self::attached(tag, &[]);
        let (code, _, err) = hosts.go_live(&[]);
        assert_eq!(code, 0, "{err}");
        source.restarted();
        (hosts, acked)
    }

    /// The power of this process was cut, at the step asked for.
    fn was_cut(&self, at: &str) {
        assert!(self.shadow.join("cut").exists(), "{at}: never reached");
    }

    fn standby_loses_power(&self) {
        self.lose_power(&self.standby_dir());
    }

    /// Both hosts lose power. No process of the pair may still run.
    fn both_lose_power(&self) {
        self.lose_power(&self.source_dir());
        self.lose_power(&self.root.join("outbox"));
        self.lose_power(&self.root.join("documents"));
        self.lose_power(&self.standby_dir());
        // The operator's copy of the release is never synced.
        let _ = fs::remove_file(self.proof());
    }

    /// Replaces `dir` by what of it was durable.
    fn lose_power(&self, dir: &Path) {
        if !dir.exists() {
            return;
        }
        let after = dir.with_extension("after");
        self.survivors(&inode(dir), &after);
        fs::remove_dir_all(dir).unwrap();
        fs::rename(&after, dir).unwrap();
        let _ = fs::remove_file(self.shadow.join("cut"));
    }

    /// Writes the durable entries of the directory `was` to `to`, and records
    /// the new files as durable.
    fn survivors(&self, was: &str, to: &Path) {
        let dirs = self.shadow.join("dirs");
        let listing = fs::read_to_string(dirs.join(was)).unwrap_or_default();
        fs::create_dir(to).unwrap();
        fs::set_permissions(to, fs::Permissions::from_mode(0o700)).unwrap();
        let mut entries = String::new();
        for line in listing.lines() {
            let mut parts = line.splitn(3, ' ');
            let mut next = || parts.next().expect("a listing entry");
            let (kind, was, name) = (next(), next(), next());
            let to = to.join(name);
            if kind == "d" {
                self.survivors(was, &to);
            } else {
                // Without a file sync only the name survived.
                let synced = self.shadow.join("data").join(was);
                let raw = match fs::read(&synced) {
                    Ok(raw) => raw,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                    Err(e) => panic!("{}: {e}", synced.display()),
                };
                fs::write(&to, &raw).unwrap();
                fs::write(self.shadow.join("data").join(inode(&to)), raw).unwrap();
                fs::hard_link(&to, self.shadow.join("pins").join(inode(&to))).unwrap();
            }
            entries += &format!("{kind} {} {name}\n", inode(&to));
        }
        fs::write(dirs.join(inode(to)), entries).unwrap();
    }

    /// Both nodes start again; then the documented recovery of a go-live.
    fn recover_go_live(&self, mut acked: BTreeSet<String>, at: &str) {
        let (on_a, on_b) = self.leaders();
        assert!(!(on_a && on_b), "{at}: two nodes may lead");
        // Before a node runs, whose new writes could hide a loss.
        let lost = lost_writes(&self.source_dir(), &acked);
        assert!(lost.is_empty(), "{at}: the source lost {lost:?}");
        let mut source = self.source(&[]);
        let mut others = Others::None;
        if on_a {
            others = holds_all_and_serves(source.port, &mut acked);
        } else {
            is_fenced(source.port);
        }
        if !on_b {
            self.standby_refuses_to_serve();
        }
        finish_go_live(
            self,
            &mut source,
            &[],
            (acked, others),
            &Known::new(),
            at,
            on_a,
        );
    }

    fn standby_refuses_to_serve(&self) {
        let env: Vec<_> = self.shared_env().collect();
        refuses_to_serve(&self.standby_dir(), &env);
    }

    /// Runs `go-live` against a source that will die, and stops it then.
    fn go_live_until_source_dies(&self, source: &mut Node) {
        let args = ["--new-leader", LEADER, "--ready-ms", "50"];
        let _go_live = ServerGuard::new(
            self.command("go-live", &args, &[])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        source.died();
    }

    /// Starts a node that dies before it listens.
    fn dies_at_start(&self, dir: &Path, env: &[(&str, &str)]) {
        let child = self.with_source_env(env, |all| Node::spawn(None, dir, all));
        until("the power is cut", || child.exited().is_some());
    }

    /// How often a write or removal of `name` became durable since last asked.
    fn durable_changes(&self, name: &str) -> usize {
        let steps = self.shadow.join("steps");
        let all = fs::read_to_string(&steps).unwrap_or_default();
        let wanted = format!("name {name}");
        all.lines().filter(|l| *l == wanted).count()
    }

    fn forget_changes(&self) {
        let _ = fs::remove_file(self.shadow.join("steps"));
    }
}

fn is_state(record: Option<&Record>, state: &str) -> bool {
    let name = match record {
        None => "none",
        Some(Record::Fenced { .. }) => "fenced",
        Some(Record::Applied { .. }) => "applied",
        Some(Record::FenceProof { .. }) => "fence-proof",
        Some(Record::Leading { .. }) => "leading",
        Some(Record::RolledBack { .. }) => "rolled-back",
        Some(Record::Resumed { .. }) => "resumed",
    };
    name == state
}

/// Cuts the power at one moment of the `n`-th write of `handover.json` by the
/// standby's `go-live`, which replaces the state `old` by `new`.
fn cut_go_live(moment: Moment, n: usize, old: &str, new: &str) {
    let at = format!("{new} {moment:?}");
    let (hosts, source, mut acked) = Hosts::attached(new, &[]);
    // From the fence on, a sealed journal must survive with the record.
    let fenced = new != "applied";
    if fenced {
        acked.insert(create_large(source.port));
    }
    let cut = moment.cut(HANDOVER_NAME, n);
    let (code, _, err) = hosts.go_live(&[(CUT, cut.as_str()), SEAL]);
    assert_eq!(code, -1, "{at}: {err}");
    hosts.was_cut(&at);
    drop(source);
    hosts.both_lose_power();
    let left = hosts.record(&hosts.standby_dir());
    let expected = if moment.durable() { new } else { old };
    assert!(is_state(left.as_ref(), expected), "{at}: {left:?}");
    // The checkpoint before the drain archives what it sealed (#4537).
    if fenced {
        assert!(has_archived(&hosts.standby_dir()), "{at}");
    }
    // The source's fence is durable before the standby hears of it.
    assert_eq!(hosts.leaders().0, !fenced, "{at}");
    hosts.recover_go_live(acked, &at);
}

cut_at_each_moment!(
    power_lost_while_the_standby_records_that_it_applied: |m| cut_go_live(m, 1, "none", "applied")
);

cut_at_each_moment!(
    power_lost_while_the_standby_records_the_fence_proof: |m| cut_go_live(m, 2, "applied", "fence-proof")
);

cut_at_each_moment!(
    power_lost_while_the_standby_records_the_lead: |m| cut_go_live(m, 3, "fence-proof", "leading")
);

cut_at_each_moment!(power_lost_while_the_source_fences_itself: cut_fence);

fn cut_fence(moment: Moment) {
    let at = format!("fence {moment:?}");
    let cut = moment.cut(HANDOVER_NAME, 1);
    let (hosts, mut source, acked) = Hosts::attached("fence", &[(CUT, &cut)]);
    hosts.go_live_until_source_dies(&mut source);
    hosts.was_cut(&at);
    hosts.both_lose_power();
    assert_eq!(hosts.leaders(), (!moment.durable(), false), "{at}");
    hosts.recover_go_live(acked, &at);
}

cut_at_each_moment!(power_lost_while_a_restarted_source_settles_its_fence: cut_settle);

/// The source died between the rename and the directory sync. Started again it
/// finds a fence that is not on disk yet, and loses power as it settles it.
fn cut_settle(moment: Moment) {
    let at = format!("settle {moment:?}");
    let (hosts, mut source, acked) = Hosts::attached("settle", &[(CRASH, "handover-renamed")]);
    hosts.go_live_until_source_dies(&mut source);
    let cut = moment.cut(HANDOVER_NAME, 1);
    hosts.dies_at_start(&hosts.source_dir(), &[(CUT, &cut)]);
    hosts.was_cut(&at);
    hosts.both_lose_power();
    assert_eq!(hosts.leaders(), (!moment.durable(), false), "{at}");
    hosts.recover_go_live(acked, &at);
}

cut_at_each_moment!(power_lost_while_the_source_records_an_abort: cut_abort);

fn cut_abort(moment: Moment) {
    let at = format!("abort {moment:?}");
    let cut = moment.cut(ABORTS_NAME, 1);
    let (hosts, mut source, acked) = Hosts::attached("abort", &[(CUT, &cut), DRAIN]);
    let (code, _, err) = hosts.go_live(&[(CRASH, "standby-applied")]);
    assert_eq!(code, -1, "{err}");
    source.died();
    hosts.was_cut(&at);
    hosts.both_lose_power();
    let aborts = hosts.source_dir().join(ABORTS_NAME);
    assert_eq!(aborts.exists(), moment.durable(), "{at}");
    assert_eq!(hosts.leaders(), (true, false), "{at}");
    hosts.recover_go_live(acked, &at);
}

cut_at_each_moment!(
    power_lost_while_a_repeated_go_live_settles_an_aborted_ticket: |m| cut_forget(m, 1)
);

cut_at_each_moment!(
    power_lost_while_the_standby_forgets_an_aborted_go_live: |m| cut_forget(m, 2),
    renamed Renamed, durable Durable
);

/// The source aborted; the standby settles its ticket, then drops it.
fn cut_forget(moment: Moment, n: usize) {
    let at = format!("forget write {n} {moment:?}");
    let (hosts, source, acked) = Hosts::attached("forget", &[DRAIN]);
    let (code, _, err) = hosts.go_live(&[(CRASH, "standby-applied")]);
    assert_eq!(code, -1, "{err}");
    until("the abort is on disk", || {
        hosts.durable_changes(ABORTS_NAME) == 1
    });
    let cut = moment.cut(HANDOVER_NAME, n);
    let (code, _, err) = hosts.go_live(&[(CUT, &cut)]);
    assert_eq!(code, -1, "{at}: {err}");
    hosts.was_cut(&at);
    drop(source);
    hosts.both_lose_power();
    let left = hosts.record(&hosts.standby_dir());
    let forgotten = n == 2 && moment.durable();
    let expected = if forgotten { "none" } else { "applied" };
    assert!(is_state(left.as_ref(), expected), "{at}: {left:?}");
    hosts.recover_go_live(acked, &at);
}

cut_at_each_moment!(
    /// The record that the new leader settles at its start.
    power_lost_while_the_new_leader_starts: |m| cut_leader(m, 1)
);

cut_at_each_moment!(
    /// The record that the new leader settles again before it notes the jobs.
    power_lost_while_the_new_leader_settles_the_lead_for_a_job: |m| cut_leader(m, 2)
);

cut_at_each_moment!(
    /// The note that the new leader handed out jobs, before the first one leaves.
    power_lost_while_the_new_leader_hands_out_a_job: |m| cut_leader(m, 3)
);

fn cut_leader(moment: Moment, n: usize) {
    let at = format!("leader write {n} {moment:?}");
    let (hosts, acked) = Hosts::gone_live("leader");
    let cut = moment.cut(HANDOVER_NAME, n);
    let mut env: Vec<_> = hosts.shared_env().collect();
    env.push((CUT, &cut));
    if n == 1 {
        hosts.dies_at_start(&hosts.standby_dir(), &env);
    } else {
        let mut leader = Node::boot(&hosts.standby_dir(), &env);
        let body =
            r#"{"type":"demo-work","maxJobsToActivate":1,"timeout":600000,"requestTimeout":-1}"#;
        let answer = request(leader.port, "POST", "/v2/jobs/activation", body);
        assert!(answer.is_none(), "{at}: {answer:?}");
        leader.died();
    }
    hosts.was_cut(&at);
    hosts.both_lose_power();
    match hosts.record(&hosts.standby_dir()) {
        Some(Record::Leading { activated, .. }) => {
            assert_eq!(activated, n == 3 && moment.durable(), "{at}");
        }
        other => panic!("{at}: {other:?}"),
    }
    hosts.recover_go_live(acked, &at);
}

// Each half of the rollback first settles the record it finds, then writes its
// own.

cut_at_each_moment!(
    power_lost_while_a_release_settles_the_lead: |m| cut_rollback(m, "rollback-release", 1, "leading", "rolled-back")
);

cut_at_each_moment!(
    power_lost_while_the_new_leader_releases_the_lead: |m| cut_rollback(m, "rollback-release", 2, "leading", "rolled-back")
);

cut_at_each_moment!(
    power_lost_while_a_resume_settles_the_fence: |m| cut_rollback(m, "rollback-resume", 1, "fenced", "resumed")
);

cut_at_each_moment!(
    power_lost_while_the_old_source_resumes: |m| cut_rollback(m, "rollback-resume", 2, "fenced", "resumed")
);

fn cut_rollback(moment: Moment, half: &str, n: usize, old: &str, new: &str) {
    let at = format!("{half} write {n} {moment:?}");
    let (hosts, mut acked) = Hosts::gone_live(half);
    let run = |sub: &str, env: &[(&str, &str)]| {
        let dir = match sub {
            "rollback-release" => hosts.standby_dir(),
            _ => hosts.source_dir(),
        };
        hosts.rollback(sub, &dir, env)
    };
    let resuming = half == "rollback-resume";
    if resuming {
        let (code, _, err) = run("rollback-release", &[]);
        assert_eq!(code, 0, "{at}: {err}");
    }
    let (code, _, err) = run(half, &[(CUT, &moment.cut(HANDOVER_NAME, n))]);
    assert_eq!(code, -1, "{at}: {err}");
    hosts.was_cut(&at);
    hosts.both_lose_power();
    let done = n == 2 && moment.durable();
    let dir = if resuming {
        hosts.source_dir()
    } else {
        hosts.standby_dir()
    };
    let left = hosts.record(&dir);
    assert!(
        is_state(left.as_ref(), if done { new } else { old }),
        "{at}: {left:?}"
    );
    assert_eq!(
        hosts.leaders(),
        (resuming && done, !resuming && !done),
        "{at}"
    );

    // Both commands can be repeated after a crash.
    for sub in ["rollback-release", "rollback-resume"] {
        let (code, _, err) = run(sub, &[]);
        assert_eq!(code, 0, "{at}: {sub}: {err}");
    }
    assert_eq!(hosts.leaders(), (true, false), "{at}");
    hosts.standby_refuses_to_serve();
    let source = hosts.source(&[]);
    holds_all_and_serves(source.port, &mut acked);
}

/// The hosts that lose power in a cut of the standby's journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lost {
    Standby,
    Both,
}

/// Cuts the power at `step` of the standby's journal. `appended` is whether
/// the first tail is durable by then, and `sealed` whether its segment is;
/// `None` when the tail is too small to seal one. With `inherited` an earlier
/// go-live wrote that tail and was killed before it synced it.
fn cut_journal(lost: Lost, inherited: bool, step: &str, appended: bool, sealed: Option<bool>) {
    let at = format!("{step}, {lost:?}, inherited tail: {inherited}");
    let (hosts, mut source, mut acked) = Hosts::attached("journal", &[]);
    if sealed.is_some() {
        acked.insert(create_large(source.port));
    }
    let end = |dir: &Path| recover_copy(dir).1.total_events;
    let copied = end(&hosts.standby_dir());
    if inherited {
        // Only the process dies here, so its unsynced records stay readable.
        let (code, _, err) = hosts.go_live(&[(CUT, "file-before journal.jsonl 2"), SEAL]);
        assert_eq!(code, -1, "{at}: {err}");
        hosts.was_cut(&at);
        fs::remove_file(hosts.shadow.join("cut")).unwrap();
        assert!(
            end(&hosts.standby_dir()) > copied,
            "{at}: no tail to inherit"
        );
    }
    let (code, _, err) = hosts.go_live(&[(CUT, step), SEAL]);
    assert_eq!(code, -1, "{at}: {err}");
    hosts.was_cut(&at);
    if lost == Lost::Both {
        source.kill();
        hosts.both_lose_power();
    } else {
        hosts.standby_loses_power();
    }
    let dir = hosts.standby_dir();
    assert_eq!(has_sealed(&dir), sealed == Some(true), "{at}");
    let left = end(&dir);
    assert_eq!(left > copied, appended, "{at}: {copied} to {left}");
    assert_eq!(hosts.leaders(), (true, false), "{at}");
    if lost == Lost::Both {
        hosts.recover_go_live(acked, &at);
    } else {
        // The source still knows the standby, which goes on from its journal.
        hosts.standby_refuses_to_serve();
        let acked = (acked, Others::None);
        finish_go_live(&hosts, &mut source, &[], acked, &Known::new(), &at, false);
    }
}

/// One test for each cut of the standby's journal and each loss.
macro_rules! cut_journal_at {
    ($($name:ident: $inherited:literal, $step:literal, $appended:literal, $sealed:expr;)+) => {
        $(mod $name {
            use super::*;
            #[test]
            fn standby_loses_power() {
                cut_journal(Lost::Standby, $inherited, $step, $appended, $sealed);
            }
            #[test]
            fn both_lose_power() {
                cut_journal(Lost::Both, $inherited, $step, $appended, $sealed);
            }
        })+
    };
}

// The sync of the recovered journal, the first append, and the seal after it:
// its file sync, then its rename.
cut_journal_at! {
    before_the_recovered_journal_is_synced: false, "file-before journal.jsonl 1", false, None;
    after_the_recovered_journal_is_synced: false, "file-after journal.jsonl 1", false, None;
    before_an_inherited_tail_is_synced: true, "file-before journal.jsonl 1", false, None;
    after_an_inherited_tail_is_synced: true, "file-after journal.jsonl 1", true, None;
    before_an_append_is_synced: false, "file-before journal.jsonl 2", false, None;
    after_an_append_is_synced: false, "file-after journal.jsonl 2", true, None;
    before_the_seal_syncs_the_file: false, "file-before journal.jsonl 3", true, Some(false);
    before_the_seal_syncs_the_directory: false, "name-before journal.seg.* 1", true, Some(false);
    after_the_seal_synced_the_directory: false, "name-after journal.seg.* 1", true, Some(true);
}

/// The cuts above count the writes of each process. A write that is added to a
/// go-live, an abort or a rollback changes these numbers, and needs its own cut.
#[test]
fn every_handover_write_is_cut() {
    let (hosts, mut source, _) = Hosts::attached("census", &[]);
    let writes = |what: &str, expected: usize| {
        assert_eq!(hosts.durable_changes(HANDOVER_NAME), expected, "{what}");
        assert_eq!(hosts.durable_changes(ABORTS_NAME), 0, "{what}");
        hosts.forget_changes();
    };
    writes("before the go-live", 0);
    let (code, _, err) = hosts.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    writes("applied, fence, proof, lead, and the fence settled", 5);
    source.kill();
    let env: Vec<_> = hosts.shared_env().collect();
    let mut leader = Node::boot(&hosts.standby_dir(), &env);
    writes("the lead settled at the start", 1);
    leader.kill();
    for sub in ["rollback-release", "rollback-resume"] {
        let dir = match sub {
            "rollback-release" => hosts.standby_dir(),
            _ => hosts.source_dir(),
        };
        let (code, _, err) = hosts.rollback(sub, &dir, &[]);
        assert_eq!(code, 0, "{err}");
        writes(sub, 2);
    }

    let (hosts, _) = Hosts::gone_live("census-job");
    let env: Vec<_> = hosts.shared_env().collect();
    let leader = Node::boot(&hosts.standby_dir(), &env);
    hosts.forget_changes();
    assert_eq!(activate(leader.port, 1, 600_000).len(), 1);
    assert_eq!(hosts.durable_changes(HANDOVER_NAME), 2, "settled and noted");
}

/// [`every_handover_write_is_cut`] for a go-live that the source aborts.
#[test]
fn every_write_of_an_aborted_go_live_is_cut() {
    let (hosts, source, _) = Hosts::attached("census-abort", &[DRAIN]);
    let (code, _, err) = hosts.go_live(&[(CRASH, "standby-applied")]);
    assert_eq!(code, -1, "{err}");
    until("the abort is on disk", || {
        hosts.durable_changes(ABORTS_NAME) > 0
    });
    assert_eq!(hosts.durable_changes(HANDOVER_NAME), 1, "applied");
    let (code, _, err) = hosts.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    assert_eq!(hosts.record(&hosts.standby_dir()), None);
    // The source is stopped first, so that no later write is missed.
    drop(source);
    assert_eq!(hosts.durable_changes(HANDOVER_NAME), 3, "settled, removed");
    assert_eq!(hosts.durable_changes(ABORTS_NAME), 1, "one abort");
}

/// A rollback returns to the source's own documents. Those it acknowledged
/// right before the go-live are still as the clients left them after a power
/// loss, and so are those from before the attach (#4548).
#[test]
fn a_rollback_after_a_power_loss_keeps_the_documents() {
    let hosts = Hosts::new("documents");
    let (ours, theirs) = stores(&hosts);
    let mut source = hosts.source(&local(&ours));
    let mut known = Known::new();
    for id in ["kept", "deleted", "replaced"] {
        put(source.port, &mut known, id, "before the attach");
    }
    hosts.attach();
    remove(source.port, &mut known, "deleted");
    remove(source.port, &mut known, "replaced");
    put(source.port, &mut known, "replaced", "after the attach");
    put(source.port, &mut known, "new", "after the attach");
    let (code, _, err) = hosts.go_live(&local(&theirs));
    assert_eq!(code, 0, "{err}");
    source.restarted();
    source.kill();
    hosts.both_lose_power();
    for (sub, dir) in [
        ("rollback-release", hosts.standby_dir()),
        ("rollback-resume", hosts.source_dir()),
    ] {
        let (code, _, err) = hosts.rollback(sub, &dir, &[]);
        assert_eq!(code, 0, "{sub}: {err}");
    }
    let source = hosts.source(&local(&ours));
    serves_documents(source.port, &known);
}

/// The shim's own link to each file is hidden from the server, and no other: a
/// base copy that shares a file with another directory is refused here too.
#[test]
fn a_real_second_hard_link_is_still_refused() {
    let hosts = Hosts::new("linked");
    let mut source = hosts.source(&[]);
    let acked = create_n(source.port, 5);
    hosts.attach();
    source.kill();
    // The finished copy that the standby pulled.
    let copy = hosts.root.join("outbox");
    let env: Vec<_> = hosts.shared_env().collect();
    let other = hosts.root.join("other");
    for name in [MANIFEST_NAME, "journal.jsonl"] {
        let file = copy.join(name);
        let links = || fs::metadata(&file).unwrap().nlink();
        assert_eq!(links(), 2, "{name}: itself and its pin");
        fs::hard_link(&file, &other).unwrap();
        assert_eq!(links(), 3, "{name}");
        let (code, _, err) = run(Node::command(None, &copy, &env));
        assert_eq!(code, 2, "{name}: {err}");
        let expected = format!("{name} has more than one hard link");
        assert!(err.contains(&expected), "{name}: {err}");
        fs::remove_file(&other).unwrap();
    }
    // With only the pins left, the same copy is adopted and served.
    let node = Node::boot(&copy, &env);
    holds_all(node.port, &acked);
}

/// The control for lost writes: a source whose journal never becomes durable
/// loses all of them, and gives their keys out again. Only a check before its
/// first new write sees that.
#[test]
fn a_lost_write_is_seen_before_its_key_is_used_again() {
    let hosts = Hosts::new("lost");
    let mut source = hosts.source(&[("PL_LIE", "journal.jsonl")]);
    let acked = create_n(source.port, 5);
    source.kill();
    assert_eq!(lost_writes(&hosts.source_dir(), &acked), BTreeSet::new());
    hosts.both_lose_power();
    assert_eq!(lost_writes(&hosts.source_dir(), &acked), acked);
    let source = hosts.source(&[]);
    assert_eq!(create_n(source.port, 5), acked, "the same keys");
    holds_all(source.port, &acked);
}

/// The control: these tests would notice a fence that is not durable. On a
/// source whose directory syncs lie, a power loss gives two leaders.
#[test]
fn a_directory_sync_that_lies_gives_two_leaders() {
    let (hosts, source, _) = Hosts::attached("lie", &[("PL_LIE", HANDOVER_NAME)]);
    let cut = Durable.cut(HANDOVER_NAME, 3);
    let (code, _, err) = hosts.go_live(&[(CUT, &cut)]);
    assert_eq!(code, -1, "{err}");
    hosts.was_cut("leading");
    drop(source);
    hosts.both_lose_power();
    assert_eq!(hosts.leaders(), (true, true));
}
