//! Runs the commands of the operator guide (#4336).
//!
//! The commands come from `docs/upgrading/standby-go-live.md` itself, so the
//! guide cannot drift from what works. Each `bash` block starts with a comment
//! that names its host, and says `server stopped` when that host's server must
//! be down. A `text` block after it is the expected output: `<name>` stands for
//! one word and `...` for anything, and each line must appear in the output.
//!
//! Only what a reader adapts is replaced: paths, ports and host names. The two
//! hosts are two directories.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use crate::server_guard::ServerGuard;
use crate::standby_go_live::harness::*;
use crate::{common, ports};

const GUIDE: &str = include_str!("../../../docs/upgrading/standby-go-live.md");
const SERVER: &str = "nanobpm-gateway-rest-server";

const DISK: &str = "1. Check the disk space";
const SET_UP: &str = "2. Set up the old node";
const COPY: &str = "3. Copy the old node";
const CHECK: &str = "4. Check before the go-live";
const GO_LIVE: &str = "5. Go live";
const ADDRESS: &str = "6. Move the client address";
const CLEAN_UP: &str = "7. Clean up";
const RELEASE: &str = "Upgrade step 1: check the release";
const BACK_UP: &str = "Upgrade step 2: set up the old node and back it up";
const BEFORE_WRITE: &str = "Before the first write";
const AFTER_WRITE: &str = "After the first write";
const LOST: &str = "The old host is lost";

/// The headings whose commands the tests below run.
const RUN: [&str; 12] = [
    DISK,
    SET_UP,
    COPY,
    CHECK,
    GO_LIVE,
    ADDRESS,
    CLEAN_UP,
    RELEASE,
    BACK_UP,
    BEFORE_WRITE,
    AFTER_WRITE,
    LOST,
];

struct Block {
    heading: String,
    script: String,
    expected: Vec<String>,
}

/// The command blocks of the guide, in order.
fn blocks() -> Vec<Block> {
    let mut blocks: Vec<Block> = Vec::new();
    let (mut heading, mut fence) = (String::new(), None::<(String, Vec<String>)>);
    for line in GUIDE.lines() {
        match (&mut fence, line.strip_prefix("```")) {
            (None, Some(lang)) => {
                assert!(["bash", "text"].contains(&lang), "a {lang:?} block");
                fence = Some((lang.to_string(), Vec::new()));
            }
            (Some(_), Some(_)) => {
                let (lang, lines) = fence.take().unwrap();
                if lang == "bash" {
                    blocks.push(Block {
                        heading: heading.clone(),
                        script: lines.join("\n"),
                        expected: Vec::new(),
                    });
                } else {
                    let of = blocks.last_mut().expect("output follows its command");
                    assert!(of.heading == heading && of.expected.is_empty());
                    of.expected = lines;
                }
            }
            (Some((_, lines)), None) => lines.push(line.to_string()),
            (None, None) if line.starts_with('#') => {
                heading = line.trim_start_matches('#').trim().to_string();
            }
            (None, None) => {}
        }
    }
    assert!(fence.is_none(), "an open block");
    blocks
}

/// Whether `line` holds what `pattern` describes, blanks counting as one.
fn shows(line: &str, pattern: &str) -> bool {
    let one_blank = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    let (line, pattern) = (one_blank(line), one_blank(pattern));
    (0..=line.len()).any(|at| line.get(at..).is_some_and(|rest| starts(rest, &pattern)))
}

/// Whether `text` starts with what `pattern` describes.
fn starts(text: &str, pattern: &str) -> bool {
    let cut = |at: usize| text.get(at..);
    if let Some(rest) = pattern.strip_prefix("...") {
        return (0..=text.len()).any(|at| cut(at).is_some_and(|t| starts(t, rest)));
    }
    if let Some((_, rest)) = pattern.strip_prefix('<').and_then(|p| p.split_once('>')) {
        let word = text.find([' ', ',', '"']).unwrap_or(text.len());
        return (1..=word).any(|at| cut(at).is_some_and(|t| starts(t, rest)));
    }
    match pattern.chars().next() {
        None => true,
        Some(c) => text
            .strip_prefix(c)
            .is_some_and(|t| starts(t, &pattern[c.len_utf8()..])),
    }
}

struct Host {
    root: PathBuf,
    port: u16,
    /// The guide's `export` lines for this host so far.
    settings: String,
    server: Option<Node>,
}

impl Host {
    fn data(&self) -> PathBuf {
        self.root.join("data")
    }

    /// Stops the server as a service manager does.
    fn stop(&mut self) {
        let Some(mut node) = self.server.take() else {
            return;
        };
        let pid = node.child.as_ref().unwrap().id();
        // SAFETY: the child is not reaped before `node` is dropped, so the pid
        // is still its own.
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
        until("the server stops", || node.has_exited());
    }
}

/// The two hosts of the guide.
struct Hosts {
    root: PathBuf,
    internal: u16,
    old: Host,
    new: Host,
}

impl Hosts {
    fn new(tag: &str) -> Self {
        let root =
            std::env::temp_dir().join(format!("nanobpmn-guide-{tag}-{}", std::process::id()));
        let [old, new, internal] = ports::reserve_ports::<3>();
        for dir in ["bin", "etc", "old/data", "old/backups", "new/backups"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
        }
        std::os::unix::fs::symlink(common::server_bin(), root.join("bin").join(SERVER)).unwrap();
        let host = |name: &str, port| Host {
            root: root.join(name),
            port,
            settings: String::new(),
            server: None,
        };
        Self {
            old: host("old", old),
            new: host("new", new),
            root,
            internal,
        }
    }

    /// `text` of the guide with this pair's paths, ports and host names.
    fn adapt(&self, text: &str, host: &Host) -> String {
        let dir = |p: PathBuf| p.to_str().unwrap().to_string();
        [
            ("/var/lib/nanobpm", dir(host.root.clone())),
            ("/var/backups", dir(host.root.join("backups"))),
            ("/etc/nanobpm", dir(self.root.join("etc"))),
            ("0.0.0.0:9080", format!("127.0.0.1:{}", self.internal)),
            (
                "old.internal.example.com:9080",
                format!("127.0.0.1:{}", self.internal),
            ),
            ("localhost:8080", format!("127.0.0.1:{}", host.port)),
            (
                "LISTENING_PORT=8080",
                format!("LISTENING_PORT={}", host.port),
            ),
            // The client address, which now reaches the new node.
            (
                "https://nano.example.com",
                format!("http://127.0.0.1:{}", self.new.port),
            ),
        ]
        .iter()
        .fold(text.to_string(), |text, (from, to)| text.replace(from, to))
    }

    /// Runs one block, which must exit with `code`, and returns its output.
    fn run_block(&mut self, block: &Block, code: i32) -> String {
        let marker = block.script.lines().next().unwrap();
        let is_old = marker.starts_with("# old host");
        assert!(is_old || marker.starts_with("# new host"), "{marker}");
        let host = if is_old { &self.old } else { &self.new };
        let script = self.adapt(&block.script, host);
        let expected: Vec<String> = block
            .expected
            .iter()
            .map(|line| self.adapt(line, host))
            .collect();
        let path = format!(
            "{}:{}",
            self.root.join("bin").display(),
            std::env::var("PATH").unwrap()
        );
        let host = if is_old { &mut self.old } else { &mut self.new };
        if marker.ends_with(", server stopped") {
            host.stop();
        }
        if script.contains("\nexport ") {
            host.settings.push_str(&script);
            host.settings.push('\n');
            return String::new();
        }
        let serves = block.script.ends_with(&format!("\n{SERVER}")) || script.contains("--serve");
        let exec = if serves {
            script.replace(&format!("\n{SERVER}"), &format!("\nexec {SERVER}"))
        } else {
            script
        };
        let mut command = common::server_command_for(Path::new("bash"));
        command
            .arg("-c")
            .arg(format!("set -euo pipefail\n{}\n{exec}", host.settings))
            .env("PATH", path)
            .env("PORT", host.port.to_string())
            .env("NANOBPMN_HISTORY_RESERVE_MB", "0")
            .env("NO_COLOR", "1")
            .current_dir(&host.root);
        let output = if serves {
            let mut node = Node::start(command, BUDGET);
            node.port = node
                .next_port("the server listens")
                .unwrap_or_else(|why| panic!("{}\n{why}", block.script));
            let port = node.port;
            until("the server answers", || {
                request(port, "GET", "/v2/topology", "").is_some_and(|(status, _)| status != 404)
            });
            let lines = node.log.lock().unwrap().clone();
            host.server = Some(node);
            let lines: Vec<String> = lines.into_iter().map(|(_, line)| line).collect();
            lines.join("\n")
        } else {
            command.stderr(Stdio::piped());
            let (got, out, err) = run(command);
            assert_eq!(got, code, "{}\n{out}\n{err}", block.script);
            if code != 0 {
                return err;
            }
            out
        };
        for line in &expected {
            assert!(
                output.lines().any(|got| shows(got, line)),
                "{}\nexpected {line:?} in:\n{output}",
                block.script
            );
        }
        output
    }

    /// Runs every block under `heading`.
    fn step(&mut self, heading: &str) {
        for block in &under(heading) {
            self.run_block(block, 0);
        }
    }

    /// Starts the old node with the settings it has.
    fn start_old(&mut self) {
        let start = under(SET_UP)
            .into_iter()
            .find(|b| b.script.ends_with(&format!("\n{SERVER}")));
        self.run_block(&start.expect("the guide starts the old node"), 0);
    }

    /// An old node in use before the guide: what it holds.
    fn in_use(&mut self) -> (BTreeSet<String>, Known) {
        let documents = self.old.root.join("documents");
        self.old.settings = format!("export NANOBPMN_DATA_DIR={}\n", self.old.data().display());
        for (name, value) in local(documents.to_str().unwrap()) {
            self.old
                .settings
                .push_str(&format!("export {name}={value}\n"));
        }
        self.start_old();
        let mut known = Known::new();
        put(self.old.port, &mut known, "contract", "signed");
        (create_n(self.old.port, 5), known)
    }

    /// Gives the new node the archive directory the guide names.
    fn archive_on_new(&mut self) {
        let archive = self.new.data().join("external/history-archive");
        self.new.settings = archive_in(&archive);
    }

    /// Steps 3 to 6 of the move.
    fn switch(&mut self) {
        for heading in [COPY, CHECK, GO_LIVE] {
            self.step(heading);
        }
        // The fenced node restarts itself and reports its port again.
        let old = self.old.server.as_mut().unwrap();
        old.next_port("the fenced node listens")
            .unwrap_or_else(|why| panic!("{why}"));
        self.step(ADDRESS);
    }
}

/// The settings that keep old history in the directory `archive`.
fn archive_in(archive: &Path) -> String {
    format!(
        "export NANOBPMN_HISTORY_RETENTION=archive\nexport NANOBPMN_HISTORY_ARCHIVE_DIR={}\n",
        archive.display()
    )
}

/// The blocks under `heading`.
fn under(heading: &str) -> Vec<Block> {
    let found: Vec<Block> = blocks()
        .into_iter()
        .filter(|b| b.heading == heading)
        .collect();
    assert!(!found.is_empty(), "no commands under {heading:?}");
    found
}

impl Drop for Hosts {
    fn drop(&mut self) {
        self.old.server = None;
        self.new.server = None;
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// No command of the guide goes untested.
#[test]
fn every_command_of_the_guide_is_run() {
    let headings: BTreeSet<String> = blocks().into_iter().map(|b| b.heading).collect();
    assert_eq!(headings, RUN.iter().map(ToString::to_string).collect());
    assert!(shows("a  12 b", "a <n> b") && shows("x: a, y, z.", "a, ... z"));
    assert!(!shows("a b", "a <n> b") && !shows("events=10", "events=0"));
}

/// No request of the guide fails unnoticed: `curl` exits 0 on an HTTP error
/// unless it is told to fail, and the output of two requests in one block could
/// be that of either one.
#[test]
fn every_request_of_the_guide_is_checked() {
    for block in blocks() {
        let requests: Vec<&str> = block
            .script
            .lines()
            .filter_map(|line| line.trim().strip_prefix("curl "))
            .collect();
        assert!(requests.len() <= 1, "split:\n{}", block.script);
        for request in requests {
            let shows_status = block.expected.iter().any(|l| l.starts_with("HTTP/"));
            assert!(
                request.starts_with("-fsS ") || shows_status,
                "an HTTP error passes: curl {request}"
            );
            assert!(!block.expected.is_empty(), "no output: curl {request}");
        }
    }
}

/// Who waits for a port finds the line that reported it, and all before it, in
/// the log.
#[test]
fn a_reported_port_is_in_the_log() {
    let mut command = common::server_command_for(Path::new("sh"));
    command
        .args(["-c", "read -r go; echo LISTENING_PORT=1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut child = ServerGuard::new(command.spawn().unwrap());
    let (log, ports) = watch(&mut child);
    let held = log.lock().unwrap();
    let mut stdin = child.child_mut().stdin.take().unwrap();
    stdin.write_all(b"go\n").unwrap();
    let early = ports.recv_timeout(Duration::from_millis(500));
    assert!(early.is_err(), "reported before it was logged");
    drop(held);
    assert_eq!(ports.recv_timeout(BUDGET), Ok(1));
    assert_eq!(log.lock().unwrap().last().unwrap().1, "LISTENING_PORT=1");
}

/// The move, then the way back on the same release: a second move, which loses
/// nothing written in between.
#[test]
fn the_guide_moves_a_node_and_back() {
    let mut hosts = Hosts::new("move");
    let (mut instances, mut known) = hosts.in_use();
    let archive = hosts.old.root.join("archive");
    hosts.old.settings.push_str(&archive_in(&archive));
    for heading in [DISK, SET_UP] {
        hosts.step(heading);
    }
    assert!(archive.exists(), "the old node keeps an archive");
    hosts.archive_on_new();
    hosts.switch();
    holds_all(hosts.new.port, &instances);
    serves_documents(hosts.new.port, &known);
    hosts.step(CLEAN_UP);
    assert!(!hosts.old.root.join("outbox").exists());

    instances.extend(create_n(hosts.new.port, 3));
    put(hosts.new.port, &mut known, "invoice", "paid");
    std::mem::swap(&mut hosts.old, &mut hosts.new);
    std::fs::remove_dir_all(hosts.new.data()).unwrap();
    hosts.archive_on_new();
    hosts.step(SET_UP);
    hosts.switch();
    holds_all(hosts.new.port, &instances);
    serves_documents(hosts.new.port, &known);
}

/// The upgrade, and the restore after the new node took writes: the old node
/// has what the backup held, and no more. The new node starts from all settings
/// of the old one, as on the same host, where the fenced node keeps its internal
/// listener.
#[test]
fn the_guide_upgrades_a_node_and_restores_the_backup() {
    let mut hosts = Hosts::new("upgrade");
    let (instances, _) = hosts.in_use();
    for heading in [RELEASE, DISK, BACK_UP, SET_UP] {
        hosts.step(heading);
    }
    hosts.new.settings = hosts.old.settings.clone();
    hosts.switch();
    let later = create_n(hosts.new.port, 2);

    // The new node has writes, so it cannot give the lead back.
    let release = under(BEFORE_WRITE).remove(0);
    hosts.run_block(&release, 1);
    hosts.step(AFTER_WRITE);
    hosts.start_old();
    holds_all(hosts.old.port, &instances);
    let restored = searched(hosts.old.port);
    assert!(restored.iter().all(|key| !later.contains(key)));
}

/// The rollback before the new node's first write.
#[test]
fn the_guide_returns_the_lead_before_the_first_write() {
    let mut hosts = Hosts::new("rollback");
    let (instances, known) = hosts.in_use();
    hosts.step(SET_UP);
    hosts.switch();
    let commands = under(BEFORE_WRITE);
    assert_eq!(commands.len(), 2);
    hosts.run_block(&commands[0], 0);
    let proof = "release.json";
    std::fs::copy(hosts.new.root.join(proof), hosts.old.root.join(proof)).unwrap();
    hosts.run_block(&commands[1], 0);
    hosts.start_old();
    holds_all(hosts.old.port, &instances);
    serves_documents(hosts.old.port, &known);
}

/// The new node leads after the old host is lost.
#[test]
fn the_guide_replaces_a_lost_host() {
    let mut hosts = Hosts::new("lost");
    let (instances, known) = hosts.in_use();
    for heading in [SET_UP, COPY, CHECK] {
        hosts.step(heading);
    }
    hosts.old.server = None;
    hosts.step(LOST);
    holds_all(hosts.new.port, &instances);
    serves_documents(hosts.new.port, &known);
}

/// A restart of the old node after the attach: the copy goes on as it is,
/// unless a local document store makes the guide's exit code 3 ask for another.
#[test]
fn the_guide_goes_on_after_the_old_node_restarts() {
    for documents in [false, true] {
        let mut hosts = Hosts::new(&format!("restart-{documents}"));
        let mut instances = if documents {
            hosts.in_use().0
        } else {
            hosts.old.settings =
                format!("export NANOBPMN_DATA_DIR={}\n", hosts.old.data().display());
            hosts.start_old();
            create_n(hosts.old.port, 5)
        };
        hosts.step(SET_UP);
        let copy = under(COPY);
        let (attach, settings) = copy.split_last().unwrap();
        for block in settings {
            hosts.run_block(block, 0);
        }
        if !documents {
            // The guide leaves these out without a local document store.
            hosts
                .new
                .settings
                .push_str("unset NANOBPM_DOCUMENT_STORE NANOBPM_DOCUMENT_STORE_PATH\n");
        }
        hosts.run_block(attach, 0);

        hosts.start_old();
        instances.extend(create_n(hosts.old.port, 3));
        if documents {
            let check = under(CHECK).remove(0);
            let why = hosts.run_block(&check, 3);
            assert!(why.contains("standby must take a new base copy"), "{why}");
            std::fs::remove_dir_all(hosts.new.data()).unwrap();
            hosts.run_block(attach, 0);
        }
        hosts.step(CHECK);
        hosts.step(GO_LIVE);
        holds_all(hosts.new.port, &instances);
    }
}
